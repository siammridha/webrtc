//! Safari reuses a track id when it puts a new track on a new slot after stopping the old one.
//! The new track must fire `on_track` again.

use anyhow::Result;
use bytes::BytesMut;
use futures::FutureExt;
use rtc::interceptor::Registry;
use rtc::media_stream::MediaStreamTrack;
use rtc::peer_connection::configuration::RTCConfigurationBuilder;
use rtc::peer_connection::configuration::interceptor_registry::register_default_interceptors;
use rtc::peer_connection::configuration::media_engine::{MIME_TYPE_VP8, MediaEngine};
use rtc::peer_connection::configuration::setting_engine::SettingEngineBuilder;
use rtc::peer_connection::event::RTCPeerConnectionEvent;
use rtc::peer_connection::sdp::RTCSessionDescription;
use rtc::peer_connection::state::RTCPeerConnectionState;
use rtc::peer_connection::transport::RTCDtlsRole;
use rtc::peer_connection::transport::{CandidateConfig, CandidateHostConfig, RTCIceCandidate};
use rtc::peer_connection::{RTCPeerConnection, RTCPeerConnectionBuilder};
use rtc::rtp;
use rtc::rtp_transceiver::RTCRtpSenderId;
use rtc::rtp_transceiver::rtp_sender::{
    RTCRtpCodec, RTCRtpCodecParameters, RTCRtpCodingParameters, RTCRtpEncodingParameters,
    RtpCodecKind,
};
use rtc::sansio::Protocol;
use rtc::shared::{TaggedBytesMut, TransportContext, TransportProtocol};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use webrtc::media_stream::track_remote::TrackRemote;
use webrtc::peer_connection::RTCIceGatheringState;
use webrtc::peer_connection::{PeerConnection, PeerConnectionBuilder, PeerConnectionEventHandler};
use webrtc::runtime::{AsyncUdpSocket, Receiver, Sender, channel};

mod common;
use common::{block_on, runtime, sleep, timeout};

const TRACK_ID: &str = "camera";

struct Handler {
    gather_complete_tx: Sender<()>,
    state_tx: Sender<RTCPeerConnectionState>,
    track_tx: Sender<Vec<u32>>,
}

#[async_trait::async_trait]
impl PeerConnectionEventHandler for Handler {
    async fn on_ice_gathering_state_change(&self, state: RTCIceGatheringState) {
        if state == RTCIceGatheringState::Complete {
            let _ = self.gather_complete_tx.try_send(());
        }
    }

    async fn on_connection_state_change(&self, state: RTCPeerConnectionState) {
        let _ = self.state_tx.try_send(state);
    }

    async fn on_track(&self, track: Arc<dyn TrackRemote>) {
        let _ = self.track_tx.try_send(track.ssrcs().await);
    }
}

fn vp8() -> RTCRtpCodecParameters {
    RTCRtpCodecParameters {
        rtp_codec: RTCRtpCodec {
            mime_type: MIME_TYPE_VP8.to_owned(),
            clock_rate: 90000,
            ..Default::default()
        },
        payload_type: 96,
    }
}

fn camera(ssrc: u32) -> MediaStreamTrack {
    MediaStreamTrack::new(
        "stream".to_owned(),
        TRACK_ID.to_owned(),
        TRACK_ID.to_owned(),
        RtpCodecKind::Video,
        vec![RTCRtpEncodingParameters {
            rtp_coding_parameters: RTCRtpCodingParameters {
                ssrc: Some(ssrc),
                ..Default::default()
            },
            codec: vp8().rtp_codec,
            ..Default::default()
        }],
    )
}

/// The sans-IO peer and its socket, driven by hand.
struct Rtc {
    pc: RTCPeerConnection,
    socket: Arc<dyn AsyncUdpSocket>,
    local_addr: SocketAddr,
    rtc_connected: bool,
    webrtc_connected: bool,
}

impl Rtc {
    /// Drives both peers until `on_track` reports a track, sending RTP from `sender` once
    /// both are connected.
    async fn until_track(
        &mut self,
        sender: RTCRtpSenderId,
        ssrc: u32,
        state_rx: &mut Receiver<RTCPeerConnectionState>,
        track_rx: &mut Receiver<Vec<u32>>,
    ) -> Result<Vec<u32>> {
        let mut buf = vec![0u8; 2000];
        let mut sequence_number: u16 = 0;
        let start = Instant::now();
        loop {
            if start.elapsed() > Duration::from_secs(15) {
                anyhow::bail!("timeout waiting for on_track");
            }
            while let Some(msg) = self.pc.poll_write() {
                self.socket
                    .send_to(&msg.message, msg.transport.peer_addr)
                    .await?;
            }
            while let Some(event) = self.pc.poll_event() {
                if let RTCPeerConnectionEvent::OnConnectionStateChangeEvent(state) = event {
                    self.rtc_connected = state == RTCPeerConnectionState::Connected;
                }
            }
            while let Ok(state) = state_rx.try_recv() {
                self.webrtc_connected = state == RTCPeerConnectionState::Connected;
            }
            if let Ok(ssrcs) = track_rx.try_recv() {
                return Ok(ssrcs);
            }
            if self.rtc_connected && self.webrtc_connected {
                let packet = rtp::packet::Packet {
                    header: rtp::header::Header {
                        version: 2,
                        payload_type: 96,
                        sequence_number,
                        ssrc,
                        ..Default::default()
                    },
                    payload: bytes::Bytes::from_static(&[0x90, 0x90, 0x90, 0x90]),
                };
                if let Some(mut rtp_sender) = self.pc.rtp_sender(sender) {
                    let _ = rtp_sender.write_rtp(Instant::now(), packet);
                }
                sequence_number = sequence_number.wrapping_add(1);
            }

            let timer = sleep(Duration::from_millis(20));
            futures::select! {
                _ = timer.fuse() => self.pc.handle_timeout(Instant::now())?,
                res = self.socket.recv_from(&mut buf).fuse() => {
                    let (n, peer_addr) = res?;
                    self.pc.handle_read(TaggedBytesMut {
                        now: Instant::now(),
                        transport: TransportContext {
                            local_addr: self.local_addr,
                            peer_addr,
                            ecn: None,
                            transport_protocol: TransportProtocol::UDP,
                        },
                        message: BytesMut::from(&buf[..n]),
                    })?;
                }
            }
        }
    }

    /// The sans-IO peer offers and the async peer answers.
    async fn negotiate(&mut self, webrtc_pc: &Arc<dyn PeerConnection>) -> Result<()> {
        let offer = self.pc.create_offer(None)?;
        self.pc
            .set_local_description(Instant::now(), offer.clone())?;
        webrtc_pc
            .set_remote_description(RTCSessionDescription::offer(offer.sdp)?)
            .await?;
        let answer = webrtc_pc.create_answer(None).await?;
        webrtc_pc.set_local_description(answer).await?;
        let answer = webrtc_pc
            .local_description()
            .await
            .expect("local description should be set");
        self.pc
            .set_remote_description(Instant::now(), RTCSessionDescription::answer(answer.sdp)?)?;
        Ok(())
    }
}

#[test]
fn a_reused_track_id_on_a_new_slot_fires_on_track_again() {
    block_on(run_test()).unwrap();
}

async fn run_test() -> Result<()> {
    let runtime = runtime();
    let (gather_complete_tx, mut gather_complete_rx) = channel::<()>(1);
    let (state_tx, mut state_rx) = channel::<RTCPeerConnectionState>(8);
    let (track_tx, mut track_rx) = channel::<Vec<u32>>(4);
    let config = RTCConfigurationBuilder::new().build();

    let mut webrtc_media_engine = MediaEngine::default();
    webrtc_media_engine.register_codec(vp8(), RtpCodecKind::Video)?;
    let webrtc_pc: Arc<dyn PeerConnection> = Arc::new(
        PeerConnectionBuilder::new()
            .with_configuration(config.clone())
            .with_media_engine(webrtc_media_engine)
            .with_handler(Arc::new(Handler {
                gather_complete_tx,
                state_tx,
                track_tx,
            }))
            .with_runtime(runtime.clone())
            .with_udp_addrs(vec!["127.0.0.1:0".to_string()])
            .build()
            .await?,
    );

    let std_socket = std::net::UdpSocket::bind("127.0.0.1:0")?;
    let local_addr = std_socket.local_addr()?;
    let socket = runtime.wrap_udp_socket(std_socket)?;

    let mut rtc_media_engine = MediaEngine::default();
    rtc_media_engine.register_codec(vp8(), RtpCodecKind::Video)?;
    let registry = register_default_interceptors(Registry::new(), &mut rtc_media_engine)?;
    let pc = RTCPeerConnectionBuilder::new()
        .with_configuration(config)
        .with_setting_engine(
            SettingEngineBuilder::new()
                .with_answering_dtls_role(RTCDtlsRole::Server)
                .build(),
        )
        .with_media_engine(rtc_media_engine)
        .with_interceptor_registry(registry)
        .build(Instant::now())?;
    let mut rtc = Rtc {
        pc,
        socket,
        local_addr,
        rtc_connected: false,
        webrtc_connected: false,
    };

    let candidate = CandidateHostConfig {
        base_config: CandidateConfig {
            network: "udp".to_owned(),
            address: local_addr.ip().to_string(),
            port: local_addr.port(),
            component: 1,
            ..Default::default()
        },
        ..Default::default()
    }
    .new_candidate_host()?;
    rtc.pc
        .add_local_candidate(RTCIceCandidate::from(&candidate).to_json()?)?;

    // Keeps a live section, and so the ICE details, while the only media line is rejected.
    rtc.pc.create_data_channel("app", None)?;
    let first = rtc.pc.add_track(camera(0x1111))?;
    rtc.negotiate(&webrtc_pc).await?;
    let _ = timeout(Duration::from_secs(5), gather_complete_rx.recv()).await;
    let ssrcs = rtc
        .until_track(first, 0x1111, &mut state_rx, &mut track_rx)
        .await?;
    assert_eq!(ssrcs, [0x1111]);

    let slot = rtc.pc.get_transceivers().next().expect("one slot");
    rtc.pc.rtp_transceiver(slot).expect("the slot").stop()?;
    rtc.negotiate(&webrtc_pc).await?;

    let second = rtc.pc.add_track(camera(0x2222))?;
    rtc.negotiate(&webrtc_pc).await?;
    let ssrcs = rtc
        .until_track(second, 0x2222, &mut state_rx, &mut track_rx)
        .await?;
    assert_eq!(
        ssrcs,
        [0x2222],
        "the same track id on a new slot is a new track"
    );

    webrtc_pc.close().await?;
    rtc.pc.close()?;
    Ok(())
}
