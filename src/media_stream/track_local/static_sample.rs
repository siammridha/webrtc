//! Local track that accepts raw media samples and packetizes them.
//!
//! [`TrackLocalStaticSample`](crate::media_stream::track_local::static_sample::TrackLocalStaticSample) takes encoded frames — VP8/VP9/H.264 video, Opus audio — as
//! [`Sample`](rtc::media::Sample)s and does the RTP work for you: it packetizes each sample
//! into one or more RTP packets at the codec's MTU, assigns sequence numbers, and sets
//! timestamps from the sample duration.
//!
//! Reach for this when your application holds *media*. If it already holds RTP packets (an
//! RTP forwarder, an SFU, a media server feed), use
//! [`TrackLocalStaticRTP`](crate::media_stream::track_local::static_rtp::TrackLocalStaticRTP) instead and skip the
//! packetizer.
//!
//! # Examples
//!
//! A track is built from a [`MediaStreamTrack`] describing the stream ids, kind, and the codec
//! of each encoding. The peer connection picks each encoding's SSRC when the track is added, as a
//! browser does. Construction fails if a codec has no packetizer (see
//! [`TrackLocalStaticSample::new`](crate::media_stream::track_local::static_sample::TrackLocalStaticSample::new)):
//!
//! ```no_run
//! use rtc::media_stream::MediaStreamTrack;
//! use rtc::rtp_transceiver::rtp_sender::{RTCRtpCodec, RTCRtpEncodingParameters, RtpCodecKind};
//! use webrtc::media_stream::track_local::static_sample::TrackLocalStaticSample;
//! use std::time::Instant;
//!
//! # fn example(video_codec: RTCRtpCodec) -> Result<(), Box<dyn std::error::Error>> {
//! let track = TrackLocalStaticSample::new(Instant::now(), MediaStreamTrack::new( // Exemption: usage in #doctest code
//!     "stream-id".to_owned(),
//!     "track-id".to_owned(),
//!     "track-label".to_owned(),
//!     RtpCodecKind::Video,
//!     vec![RTCRtpEncodingParameters {
//!         codec: video_codec,
//!         ..Default::default()
//!     }],
//! ))?;
//! # let _ = track;
//! # Ok(())
//! # }
//! ```
//!
//! Once the track is added to a peer connection, write samples either directly with
//! [`write_sample`](crate::media_stream::track_local::static_sample::TrackLocalStaticSample::write_sample), or through
//! [`sample_writer`](crate::media_stream::track_local::static_sample::TrackLocalStaticSample::sample_writer), which returns a
//! [`SampleWriter`](crate::media_stream::track_local::static_sample::SampleWriter) builder for attaching per-packet RTP header extensions such as audio
//! level or video orientation. Each sample goes out on every SSRC the track sends on, with the
//! payload type agreed for its codec:
//!
//! ```no_run
//! use rtc::media::Sample;
//! use webrtc::media_stream::track_local::static_sample::TrackLocalStaticSample;
//!
//! # async fn example(
//! #     track: &TrackLocalStaticSample,
//! #     sample: &Sample,
//! # ) -> Result<(), Box<dyn std::error::Error>> {
//! track.sample_writer().write_sample(sample).await?;
//! # Ok(())
//! # }
//! ```

use crate::error::{Error, Result};
use crate::media_stream::track_local::static_rtp::TrackLocalStaticRTP;
use crate::media_stream::track_local::{TrackLocal, TrackLocalContext, TrackLocalEvent};
use crate::peer_connection::driver::PeerConnectionDriverEvent;
use crate::runtime::Receiver;
use rtc::media::Sample;
use rtc::media_stream::{
    MediaStreamId, MediaStreamTrack, MediaStreamTrackId, MediaStreamTrackState,
    MediaTrackCapabilities, MediaTrackConstraints, MediaTrackSettings,
};
use rtc::rtp::packetizer::Packetizer;
use rtc::rtp::sequence::Sequencer;
use rtc::rtp_transceiver::rtp_sender::{RTCRtpCodec, RTCRtpEncodingParameters, RtpCodecKind};
use rtc::rtp_transceiver::{RtpStreamId, SSRC};
use rtc::shared::error::flatten_errs;
use rtc::{rtcp, rtp};
use std::collections::HashMap;
use std::time::Instant;

const RTP_OUTBOUND_MTU: usize = 1200;

/// A [`TrackLocal`] that has a pre-set codec and accepts media samples. If you wish to send
/// RTP packets use [`TrackLocalStaticRTP`].
#[derive(Clone)]
pub struct TrackLocalStaticSample {
    rtp_track: TrackLocalStaticRTP,
    now: Instant,
    streams: Mutex<HashMap<SSRC, Stream>>,
}

struct Stream {
    packetizer: Box<dyn Packetizer>,
    sequencer: Box<dyn Sequencer>,
    clock_rate: f64,
}

impl TrackLocalStaticSample {
    /// Creates a new `TrackLocalStaticSample` with the given [`MediaStreamTrack`].
    ///
    /// # Errors
    ///
    /// Returns an error if an encoding's codec has no packetizer.
    pub fn new(now: Instant, track: MediaStreamTrack) -> Result<Self> {
        for coding in track.codings() {
            coding.codec.payloader()?;
        }

        Ok(Self {
            rtp_track: TrackLocalStaticRTP::new(track),
            now,
            streams: Mutex::new(HashMap::new()),
        })
    }

    /// Creates a new [`SampleWriter`] for writing media samples with RTP header extensions.
    pub fn sample_writer(&self) -> SampleWriter<'_> {
        SampleWriter::new(self)
    }

    /// Packetizes and writes a media [`Sample`] on every SSRC the track sends on.
    ///
    /// # Errors
    ///
    /// Returns an error if the track is not bound to a peer connection.
    pub async fn write_sample(&self, sample: &Sample) -> Result<()> {
        self.write_sample_with_extensions(sample, &[]).await
    }

    async fn write_sample_with_extensions(
        &self,
        sample: &Sample,
        extensions: &[rtp::extension::HeaderExtension],
    ) -> Result<()> {
        let packets = {
            let mut streams = self.streams.lock().await;
            if streams.is_empty() {
                return Err(Error::ErrBindFailed);
            }
            let mut packets = vec![];
            for stream in streams.values_mut() {
                for _ in 0..sample.prev_dropped_packets {
                    stream.sequencer.next_sequence_number();
                }
                let samples = (sample.duration.as_secs_f64() * stream.clock_rate) as u32;
                if sample.prev_dropped_packets > 0 {
                    stream
                        .packetizer
                        .skip_samples(samples * sample.prev_dropped_packets as u32);
                }
                // The sample's own instant: when the frame was generated, which is what the
                // absolute-send-time extension should carry — not when this task got round to it.
                packets.extend(stream.packetizer.packetize(
                    sample.timestamp,
                    &sample.data,
                    samples,
                )?);
            }
            packets
        };

        let mut write_errs = vec![];
        for pkt in packets {
            if let Err(err) = self
                .rtp_track
                .send_with_extensions(pkt, extensions, PeerConnectionDriverEvent::SenderSample)
                .await
            {
                write_errs.push(err);
            }
        }

        flatten_errs(write_errs)
    }
}

#[async_trait::async_trait]
impl Track for TrackLocalStaticSample {
    async fn stream_id(&self) -> MediaStreamId {
        self.rtp_track.stream_id().await
    }

    async fn track_id(&self) -> MediaStreamTrackId {
        self.rtp_track.track_id().await
    }

    async fn label(&self) -> String {
        self.rtp_track.label().await
    }

    async fn kind(&self) -> RtpCodecKind {
        self.rtp_track.kind().await
    }

    async fn rid(&self, ssrc: SSRC) -> Option<RtpStreamId> {
        self.rtp_track.rid(ssrc).await
    }

    async fn codec(&self, ssrc: SSRC) -> Option<RTCRtpCodec> {
        self.rtp_track.codec(ssrc).await
    }

    async fn ssrcs(&self) -> Vec<SSRC> {
        self.rtp_track.ssrcs().await
    }

    async fn enabled(&self) -> bool {
        self.rtp_track.enabled().await
    }

    async fn set_enabled(&self, enabled: bool) {
        self.rtp_track.set_enabled(enabled).await;
    }

    async fn muted(&self) -> bool {
        self.rtp_track.muted().await
    }

    async fn set_muted(&self, muted: bool) {
        self.rtp_track.set_muted(muted).await;
    }

    async fn ready_state(&self) -> MediaStreamTrackState {
        self.rtp_track.ready_state().await
    }

    async fn stop(&self) {
        self.rtp_track.stop().await;
    }

    async fn get_capabilities(&self) -> MediaTrackCapabilities {
        self.rtp_track.get_capabilities().await
    }

    async fn get_constraints(&self) -> MediaTrackConstraints {
        self.rtp_track.get_constraints().await
    }

    async fn get_settings(&self) -> MediaTrackSettings {
        self.rtp_track.get_settings().await
    }

    async fn apply_constraints(&self, constraints: Option<MediaTrackConstraints>) {
        self.rtp_track.apply_constraints(constraints).await;
    }

    async fn codings(&self) -> Vec<RTCRtpEncodingParameters> {
        self.rtp_track.codings().await
    }

    async fn add_coding(&self, coding: RTCRtpEncodingParameters) {
        self.rtp_track.add_coding(coding).await;
    }
}

#[async_trait::async_trait]
impl TrackLocal for TrackLocalStaticSample {
    async fn track(&self) -> MediaStreamTrack {
        self.rtp_track.track().await
    }

    async fn bind(&self, ctx: TrackLocalContext, evt_rx: Receiver<TrackLocalEvent>) {
        let mut streams = HashMap::new();
        for encoding in &ctx.encodings {
            let (Some(ssrc), Ok(payloader)) = (
                encoding.rtp_coding_parameters.ssrc,
                encoding.codec.payloader(),
            ) else {
                continue;
            };
            let sequencer: Box<dyn Sequencer> = Box::new(rtp::sequence::new_random_sequencer());
            let packetizer = Box::new(rtp::packetizer::new_packetizer(
                self.now,
                RTP_OUTBOUND_MTU,
                0, // Value is handled when writing
                ssrc,
                payloader,
                sequencer.clone(),
                encoding.codec.clock_rate,
            ));
            streams.insert(
                ssrc,
                Stream {
                    packetizer,
                    sequencer,
                    clock_rate: encoding.codec.clock_rate as f64,
                },
            );
        }
        *self.streams.lock().await = streams;
        self.rtp_track.bind(ctx, evt_rx).await;
    }

    async fn unbind(&self) {
        self.streams.lock().await.clear();
        self.rtp_track.unbind().await;
    }

    async fn write_rtp(&self, packet: rtp::Packet) -> Result<()> {
        self.rtp_track.write_rtp(packet).await
    }

    async fn write_rtcp(&self, packets: Vec<Box<dyn rtcp::Packet>>) -> Result<()> {
        self.rtp_track.write_rtcp(packets).await
    }

    async fn poll(&self) -> Option<TrackLocalEvent> {
        self.rtp_track.poll().await
    }
}

mod sample_writer {
    use super::TrackLocalStaticSample;
    use crate::error::Result;
    use rtc::media::Sample;
    use rtc::rtp::extension::HeaderExtension;
    use rtc::rtp::extension::audio_level_extension::AudioLevelExtension;
    use rtc::rtp::extension::video_orientation_extension::VideoOrientationExtension;

    /// Helper for writing Samples via [`TrackLocalStaticSample`] that carry extra RTP data.
    ///
    /// Created via [`TrackLocalStaticSample::sample_writer`].
    pub struct SampleWriter<'track> {
        track: &'track TrackLocalStaticSample,
        extensions: Vec<HeaderExtension>,
    }

    impl<'track> SampleWriter<'track> {
        pub(super) fn new(track: &'track TrackLocalStaticSample) -> Self {
            Self {
                track,
                extensions: vec![],
            }
        }

        /// Add a RTP audio level extension to all packets written for the sample.
        ///
        /// This overwrites any previously configured audio level extension.
        pub fn with_audio_level(self, ext: AudioLevelExtension) -> Self {
            self.with_extension(HeaderExtension::AudioLevel(ext))
        }

        /// Add a RTP video orientation extension to all packets written for the sample.
        ///
        /// This overwrites any previously configured video orientation extension.
        pub fn with_video_orientation(self, ext: VideoOrientationExtension) -> Self {
            self.with_extension(HeaderExtension::VideoOrientation(ext))
        }

        /// Add any RTP extension to all packets written for the sample.
        pub fn with_extension(mut self, ext: HeaderExtension) -> Self {
            self.extensions.retain(|e| !e.is_same(&ext));

            self.extensions.push(ext);

            self
        }

        /// Write the sample to the track.
        ///
        /// Creates one or more RTP packets with any extensions specified for each packet and sends
        /// them.
        pub async fn write_sample(self, sample: &Sample) -> Result<()> {
            self.track
                .write_sample_with_extensions(sample, &self.extensions)
                .await
        }
    }
}

use crate::media_stream::Track;
use crate::runtime::Mutex;
pub use sample_writer::SampleWriter;
