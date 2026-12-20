//! Narrow RTMP H.264/AAC to MPEG-TS remuxing for broadcast ingest.

use rtmp_rs::media::aac::{generate_adts_header, AudioSpecificConfig};
use rtmp_rs::media::h264::{AvcConfig, NaluIterator};
use rtmp_rs::media::{AacData, H264Data};

const PAT_PID: u16 = 0x0000;
const PMT_PID: u16 = 0x1000;
const VIDEO_PID: u16 = 0x0100;
const AUDIO_PID: u16 = 0x0101;
/// The PMT names the video PID as the PCR PID; audio-driven clock packets ride on it too.
const PCR_PID: u16 = VIDEO_PID;
const VIDEO_STREAM_ID: u8 = 0xe0;
const AUDIO_STREAM_ID: u8 = 0xc0;
const TIMESTAMP_MODULUS: i64 = 1 << 33;
const MAX_ADTS_PAYLOAD: usize = (1 << 13) - 1 - 7;
const TS_PAYLOAD: usize = 184;
/// PTS/DTS run this far (90 kHz) ahead of the PCR, as ffmpeg's default `muxdelay` does, so
/// the clock never passes a frame's decode time, not even at timestamp zero.
const PCR_DELAY_90K: u64 = 63_000;
/// PAT/PMT go before every keyframe; this caps the gap (in RTMP timestamp ms) when keyframes
/// are sparse or video is absent, so a joiner always finds tables soon.
const PSI_INTERVAL_MS: u32 = 500;
/// Audio frames add a PCR-only packet once this long (ms) has passed without a PCR. Video at
/// 25 fps or more never trips it; slower, stalled or absent video still gets a PCR at least
/// every 40 ms plus one audio frame (about 61 ms), inside ISO 13818-1's 100 ms.
const PCR_PERIOD_MS: u32 = 40;

/// Remuxes RTMP H.264/AAC into MPEG-TS that a viewer can join at any keyframe: PAT/PMT
/// precede every keyframe, the PCR rides on video PES starts and, between frames, on
/// PCR-only packets, and keyframes set `random_access_indicator`. Each muxer is one RTMP
/// publish: its first packet flags a discontinuity, because timestamps restart.
pub struct RtmpTsMuxer {
    video_config: Option<AvcConfig>,
    audio_config: Option<AudioSpecificConfig>,
    pat_cc: u8,
    pmt_cc: u8,
    video_cc: u8,
    audio_cc: u8,
    /// RTMP timestamp of the last PAT/PMT, `None` before the first.
    last_tables_ms: Option<u32>,
    /// RTMP timestamp of the last PCR, `None` before the first (the restart marker).
    last_pcr_ms: Option<u32>,
}

impl Default for RtmpTsMuxer {
    fn default() -> Self {
        Self::new()
    }
}

/// Adaptation-field content for a TS packet.
#[derive(Clone, Copy, Default)]
struct AdaptationFlags {
    discontinuity: bool,
    random_access: bool,
    pcr: Option<u64>,
}

impl AdaptationFlags {
    fn byte(self) -> u8 {
        (u8::from(self.discontinuity) << 7)
            | (u8::from(self.random_access) << 6)
            | (u8::from(self.pcr.is_some()) << 4)
    }
}

/// `a` is at or after `b` on the wrapping RTMP millisecond clock.
fn at_or_after(a: u32, b: u32) -> bool {
    a.wrapping_sub(b) < 1 << 31
}

impl RtmpTsMuxer {
    pub fn new() -> Self {
        Self {
            video_config: None,
            audio_config: None,
            pat_cc: 0,
            pmt_cc: 0,
            video_cc: 0,
            audio_cc: 0,
            last_tables_ms: None,
            last_pcr_ms: None,
        }
    }

    pub fn push_video(&mut self, frame: &H264Data, timestamp_ms: u32) -> Vec<u8> {
        match frame {
            H264Data::SequenceHeader(config) => {
                self.video_config = Some(config.clone());
                Vec::new()
            }
            H264Data::Frame {
                keyframe,
                composition_time,
                nalus,
            } => {
                let Some(config) = self.video_config.as_ref() else {
                    return Vec::new();
                };
                let mut access_unit = Vec::new();
                access_unit.extend_from_slice(&[0x00, 0x00, 0x00, 0x01, 0x09, 0xf0]);
                if *keyframe {
                    for sps in &config.sps {
                        push_annex_b_nalu(&mut access_unit, sps);
                    }
                    for pps in &config.pps {
                        push_annex_b_nalu(&mut access_unit, pps);
                    }
                }
                for nalu in NaluIterator::new(nalus.as_ref(), config.nalu_length_size) {
                    push_annex_b_nalu(&mut access_unit, nalu);
                }
                let mut out = Vec::new();
                self.start_unit(&mut out, timestamp_ms, *keyframe);
                // A frame interleaved behind an audio-driven PCR keeps the clock monotonic by
                // carrying none; the next frame or audio packet resumes it.
                let pcr = self
                    .last_pcr_ms
                    .is_none_or(|last| at_or_after(timestamp_ms, last))
                    .then(|| {
                        self.last_pcr_ms = Some(timestamp_ms);
                        pts90(timestamp_ms)
                    });
                let pts = ((i64::from(timestamp_ms) + i64::from(*composition_time)) * 90)
                    .rem_euclid(TIMESTAMP_MODULUS) as u64;
                let pes = pes_packet(
                    VIDEO_STREAM_ID,
                    pts90(timestamp_ms) + PCR_DELAY_90K,
                    Some(pts + PCR_DELAY_90K),
                    &access_unit,
                );
                let flags = AdaptationFlags {
                    random_access: *keyframe,
                    pcr,
                    ..Default::default()
                };
                write_ts_payload(&mut out, VIDEO_PID, &mut self.video_cc, Some(flags), &pes);
                out
            }
            H264Data::EndOfSequence => Vec::new(),
        }
    }

    pub fn push_audio(&mut self, frame: &AacData, timestamp_ms: u32) -> Vec<u8> {
        match frame {
            AacData::SequenceHeader(config) => {
                self.audio_config = Some(config.clone());
                Vec::new()
            }
            AacData::Frame { data } => {
                // ADTS has a 13-bit frame length, including its seven-byte header. Do not
                // silently truncate this field for an invalid oversized RTMP audio frame.
                if data.len() > MAX_ADTS_PAYLOAD {
                    return Vec::new();
                }
                let Some(config) = self.audio_config.as_ref() else {
                    return Vec::new();
                };
                let mut aac = Vec::with_capacity(7 + data.len());
                aac.extend_from_slice(&generate_adts_header(config, data.len()));
                aac.extend_from_slice(data);
                let mut out = Vec::new();
                self.start_unit(&mut out, timestamp_ms, false);
                if self.last_pcr_ms.is_some_and(|last| {
                    at_or_after(timestamp_ms, last)
                        && timestamp_ms.wrapping_sub(last) >= PCR_PERIOD_MS
                }) {
                    self.last_pcr_ms = Some(timestamp_ms);
                    let flags = AdaptationFlags {
                        pcr: Some(pts90(timestamp_ms)),
                        ..Default::default()
                    };
                    write_adaptation_only(&mut out, PCR_PID, self.video_cc, flags);
                }
                let pes = pes_packet(
                    AUDIO_STREAM_ID,
                    pts90(timestamp_ms) + PCR_DELAY_90K,
                    None,
                    &aac,
                );
                let start = Some(AdaptationFlags::default());
                write_ts_payload(&mut out, AUDIO_PID, &mut self.audio_cc, start, &pes);
                out
            }
        }
    }

    /// Everything that precedes a frame's PES: on the publish's first frame, the restart
    /// marker (a payload-free PCR packet flagging the time-base discontinuity, so receivers
    /// reset on it rather than on the first keyframe); then PAT/PMT when due.
    fn start_unit(&mut self, out: &mut Vec<u8>, timestamp_ms: u32, keyframe: bool) {
        if self.last_pcr_ms.is_none() {
            self.last_pcr_ms = Some(timestamp_ms);
            let flags = AdaptationFlags {
                discontinuity: true,
                pcr: Some(pts90(timestamp_ms)),
                ..Default::default()
            };
            write_adaptation_only(out, PCR_PID, self.video_cc, flags);
        }
        let tables_due = self
            .last_tables_ms
            .is_none_or(|last| keyframe || timestamp_ms.wrapping_sub(last) >= PSI_INTERVAL_MS);
        if tables_due {
            let start = Some(AdaptationFlags::default());
            write_ts_payload(out, PAT_PID, &mut self.pat_cc, start, &pat_section());
            write_ts_payload(out, PMT_PID, &mut self.pmt_cc, start, &pmt_section());
            self.last_tables_ms = Some(timestamp_ms);
        }
    }
}

fn push_annex_b_nalu(out: &mut Vec<u8>, nalu: &[u8]) {
    out.extend_from_slice(&[0x00, 0x00, 0x00, 0x01]);
    out.extend_from_slice(nalu);
}

fn pts90(ms: u32) -> u64 {
    u64::from(ms) * 90
}

fn pes_packet(stream_id: u8, dts: u64, pts: Option<u64>, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(19 + payload.len());
    out.extend_from_slice(&[0x00, 0x00, 0x01, stream_id]);
    out.extend_from_slice(&[0x00, 0x00]);
    out.push(0x80);
    match pts {
        Some(pts) if pts != dts => {
            out.push(0xc0);
            out.push(10);
            write_ts_timestamp(&mut out, 0x03, pts);
            write_ts_timestamp(&mut out, 0x01, dts);
        }
        Some(pts) => {
            out.push(0x80);
            out.push(5);
            write_ts_timestamp(&mut out, 0x02, pts);
        }
        None => {
            out.push(0x80);
            out.push(5);
            write_ts_timestamp(&mut out, 0x02, dts);
        }
    }
    out.extend_from_slice(payload);
    // PES_packet_length 0 ("unbounded") is only allowed for video; audio must carry its
    // actual length, which the ADTS bound above keeps within u16.
    if stream_id != VIDEO_STREAM_ID {
        let length = u16::try_from(out.len() - 6).expect("ADTS frame length was bounded");
        out[4..6].copy_from_slice(&length.to_be_bytes());
    }
    out
}

fn write_ts_timestamp(out: &mut Vec<u8>, prefix: u8, ts: u64) {
    let ts = ts & 0x1ffffffff;
    out.push((prefix << 4) | (((ts >> 30) as u8 & 0x07) << 1) | 1);
    out.push((ts >> 22) as u8);
    out.push((((ts >> 15) as u8 & 0x7f) << 1) | 1);
    out.push((ts >> 7) as u8);
    out.push(((ts as u8 & 0x7f) << 1) | 1);
}

/// Split `payload` into TS packets on `pid`. `start` marks a unit start (PUSI on the first
/// packet) and carries that packet's adaptation-field flags; the last packet is padded with
/// adaptation-field stuffing.
fn write_ts_payload(
    out: &mut Vec<u8>,
    pid: u16,
    cc: &mut u8,
    start: Option<AdaptationFlags>,
    payload: &[u8],
) {
    let mut rest = payload;
    let mut first = true;
    while !rest.is_empty() {
        let flags = if first { start } else { None };
        let payload_start = flags.is_some();
        let flags = flags.unwrap_or_default();
        // Adaptation bytes (length byte included) this packet needs before any stuffing.
        let required = match (flags.byte(), flags.pcr) {
            (0, _) => 0,
            (_, Some(_)) => 2 + 6,
            (_, None) => 2,
        };
        let take = rest.len().min(TS_PAYLOAD - required);
        let adaptation = TS_PAYLOAD - take;

        out.push(0x47);
        out.push((u8::from(payload_start) << 6) | ((pid >> 8) as u8 & 0x1f));
        out.push(pid as u8);
        out.push(if adaptation > 0 { 0x30 } else { 0x10 } | (*cc & 0x0f));
        *cc = (*cc + 1) & 0x0f;

        if adaptation > 0 {
            write_adaptation(out, adaptation, flags);
        }

        out.extend_from_slice(&rest[..take]);
        rest = &rest[take..];
        first = false;
    }
}

/// One payload-free packet (adaptation field only) on `pid`. Such a packet repeats the
/// continuity counter of the PID's previous packet; `next_cc` is the counter the next
/// payload packet will use.
fn write_adaptation_only(out: &mut Vec<u8>, pid: u16, next_cc: u8, flags: AdaptationFlags) {
    out.push(0x47);
    out.push((pid >> 8) as u8 & 0x1f);
    out.push(pid as u8);
    out.push(0x20 | (next_cc.wrapping_sub(1) & 0x0f));
    write_adaptation(out, TS_PAYLOAD, flags);
}

/// An adaptation field of `size` bytes (length byte included): flags, the PCR when set,
/// then stuffing.
fn write_adaptation(out: &mut Vec<u8>, size: usize, flags: AdaptationFlags) {
    out.push(size as u8 - 1);
    if size > 1 {
        out.push(flags.byte());
        let mut written = 2;
        if let Some(pcr) = flags.pcr {
            write_pcr(out, pcr);
            written += 6;
        }
        out.extend(std::iter::repeat_n(0xff, size - written));
    }
}

/// A 33-bit 90 kHz PCR base with a zero 27 MHz extension.
fn write_pcr(out: &mut Vec<u8>, pcr: u64) {
    let base = pcr & 0x1_ffff_ffff;
    out.extend_from_slice(&[
        (base >> 25) as u8,
        (base >> 17) as u8,
        (base >> 9) as u8,
        (base >> 1) as u8,
        ((base as u8 & 1) << 7) | 0x7e,
        0x00,
    ]);
}

fn pat_section() -> Vec<u8> {
    let mut section = vec![
        0x00,
        0x00,
        0xb0,
        0x0d,
        0x00,
        0x01,
        0xc1,
        0x00,
        0x00,
        0x00,
        0x01,
        0xf0 | ((PMT_PID >> 8) as u8 & 0x1f),
        PMT_PID as u8,
    ];
    let crc = ace_media::mpegts::mpeg_crc32(&section[1..]);
    section.extend_from_slice(&crc.to_be_bytes());
    section
}

fn pmt_section() -> Vec<u8> {
    let section_len = 9 + 5 + 5 + 4;
    let mut section = vec![
        0x00,
        0x02,
        0xb0 | ((section_len >> 8) as u8 & 0x0f),
        section_len as u8,
        0x00,
        0x01,
        0xc1,
        0x00,
        0x00,
        0xe0 | ((VIDEO_PID >> 8) as u8 & 0x1f),
        VIDEO_PID as u8,
        0xf0,
        0x00,
        0x1b,
        0xe0 | ((VIDEO_PID >> 8) as u8 & 0x1f),
        VIDEO_PID as u8,
        0xf0,
        0x00,
        0x0f,
        0xe0 | ((AUDIO_PID >> 8) as u8 & 0x1f),
        AUDIO_PID as u8,
        0xf0,
        0x00,
    ];
    let crc = ace_media::mpegts::mpeg_crc32(&section[1..]);
    section.extend_from_slice(&crc.to_be_bytes());
    section
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::RtmpTsMuxer;
    use bytes::Bytes;
    use rtmp_rs::media::aac::AudioSpecificConfig;
    use rtmp_rs::media::h264::AvcConfig;
    use rtmp_rs::media::{AacData, H264Data};

    pub(crate) fn avc_config() -> AvcConfig {
        AvcConfig {
            profile: 100,
            compatibility: 0,
            level: 31,
            nalu_length_size: 4,
            sps: vec![Bytes::from_static(&[0x67, 0x64, 0x00, 0x1f])],
            pps: vec![Bytes::from_static(&[0x68, 0xef, 0x38])],
            raw: Bytes::new(),
        }
    }

    pub(crate) fn aac_config() -> AudioSpecificConfig {
        AudioSpecificConfig::parse(Bytes::from_static(&[0x12, 0x10])).unwrap()
    }

    /// `seconds` of synthetic RTMP-ingested media: 25 fps video with a keyframe every
    /// `gop` frames (each frame large enough to span several TS packets) and AAC every
    /// ~21 ms, muxed as the broadcast ingest does.
    pub(crate) fn rtmp_stream(seconds: u32, gop: u32) -> Vec<u8> {
        rtmp_stream_at(seconds, 25, gop)
    }

    /// [`rtmp_stream`] at `fps` frames per second.
    pub(crate) fn rtmp_stream_at(seconds: u32, fps: u32, gop: u32) -> Vec<u8> {
        let mut muxer = RtmpTsMuxer::new();
        let mut out = Vec::new();
        out.extend(muxer.push_video(&H264Data::SequenceHeader(avc_config()), 0));
        out.extend(muxer.push_audio(&AacData::SequenceHeader(aac_config()), 0));
        let mut next_audio_ms = 0u32;
        for frame in 0..seconds * fps {
            let ts = frame * 1000 / fps;
            while next_audio_ms <= ts {
                out.extend(muxer.push_audio(
                    &AacData::Frame {
                        data: Bytes::from(vec![0x21; 200]),
                    },
                    next_audio_ms,
                ));
                next_audio_ms += 21;
            }
            let keyframe = frame % gop == 0;
            let mut nalu = vec![if keyframe { 0x65 } else { 0x41 }];
            nalu.resize(1500, 0x88);
            let mut nalus = (nalu.len() as u32).to_be_bytes().to_vec();
            nalus.extend_from_slice(&nalu);
            out.extend(muxer.push_video(
                &H264Data::Frame {
                    keyframe,
                    composition_time: 0,
                    nalus: Bytes::from(nalus),
                },
                ts,
            ));
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::{aac_config, avc_config, rtmp_stream, rtmp_stream_at};
    use super::*;
    use ace_media::mpegts::{ts_pid, ts_timing, VideoAccessPointState, TS_PACKET_LEN};
    use bytes::Bytes;
    use rtmp_rs::media::aac::generate_adts_header;
    use rtmp_rs::media::{AacData, H264Data};

    #[test]
    fn muxer_emits_aligned_ts_for_h264_and_aac() {
        let mut muxer = RtmpTsMuxer::new();
        let mut out = Vec::new();

        out.extend(muxer.push_video(&H264Data::SequenceHeader(avc_config()), 0));
        out.extend(muxer.push_audio(&AacData::SequenceHeader(aac_config()), 0));
        out.extend(muxer.push_video(
            &H264Data::Frame {
                keyframe: true,
                composition_time: 0,
                nalus: Bytes::from_static(&[0x00, 0x00, 0x00, 0x05, 0x65, 0x88, 0x84, 0x21, 0xa0]),
            },
            40,
        ));
        out.extend(muxer.push_audio(
            &AacData::Frame {
                data: Bytes::from_static(&[0x21, 0x10, 0x56, 0xe5]),
            },
            42,
        ));

        assert!(!out.is_empty());
        assert_eq!(out.len() % ace_media::mpegts::TS_PACKET_LEN, 0);
        assert!(out.chunks(188).all(|packet| packet[0] == 0x47));

        let adts = generate_adts_header(&aac_config(), 4);
        assert!(
            out.windows(adts.len()).any(|window| window == adts),
            "AAC frames must be wrapped in ADTS before MPEG-TS muxing"
        );
        assert!(
            out.windows(4)
                .any(|window| window == [0x00, 0x00, 0x00, 0x01]),
            "H.264 frames must be converted to Annex B start-code form"
        );
    }

    #[test]
    fn psi_section_lengths_match_encoded_payloads() {
        for section in [pat_section(), pmt_section()] {
            let section_length = (usize::from(section[2] & 0x0f) << 8) | usize::from(section[3]);
            assert_eq!(
                section_length,
                section.len() - 4,
                "PSI section_length must cover bytes after length field through CRC"
            );
        }
    }

    fn packets(ts: &[u8]) -> impl Iterator<Item = &[u8; TS_PACKET_LEN]> {
        ts.as_chunks::<TS_PACKET_LEN>().0.iter()
    }

    #[test]
    fn viewer_joining_mid_stream_finds_tables_before_a_keyframe() {
        let ts = rtmp_stream(6, 50);
        // Join at a packet boundary well after the first keyframe, mid-GOP.
        let join = (ts.len() / TS_PACKET_LEN / 3) * TS_PACKET_LEN;
        let mut access = VideoAccessPointState::new();
        let mut joinable = 0;
        for packet in packets(&ts[join..]) {
            if access.observe(packet) && access.table_prefix().is_some() {
                joinable += 1;
            }
        }
        assert!(joinable >= 1, "a late joiner must lock on a later keyframe");
    }

    #[test]
    fn keyframes_carry_tables_rai_and_pcr_and_counters_stay_continuous() {
        let ts = rtmp_stream(4, 25);
        let mut previous: Option<u16> = None;
        let mut counters = std::collections::HashMap::new();
        let mut keyframes = 0;
        let mut video_starts = 0;
        for packet in packets(&ts) {
            let pid = ts_pid(packet);
            let cc = packet[3] & 0x0f;
            // A payload-free packet repeats the previous counter (ISO 13818-1 2.4.3.3).
            let step = u8::from(packet[3] & 0x10 != 0);
            if let Some(last) = counters.insert(pid, cc) {
                assert_eq!(cc, (last + step) & 0x0f, "continuity on PID {pid:#x}");
            }
            let pusi = packet[1] & 0x40 != 0;
            if pid == VIDEO_PID && pusi {
                video_starts += 1;
                let timing = ts_timing(packet);
                assert!(timing.pcr.is_some(), "every video PES start carries a PCR");
                let rai = packet[3] & 0x20 != 0 && packet[4] > 0 && packet[5] & 0x40 != 0;
                let es = &packet[4 + 1 + packet[4] as usize..];
                let pes_header = 9 + es[8] as usize;
                let idr = es[pes_header..].windows(5).any(|w| w == [0, 0, 0, 1, 0x67]);
                assert_eq!(rai, idr, "RAI marks exactly the keyframes");
                if rai {
                    keyframes += 1;
                    assert_eq!(previous, Some(PMT_PID), "PMT directly precedes a keyframe");
                    let dts = pes_dts(es);
                    let pcr = timing.pcr.unwrap();
                    assert_eq!(dts - pcr, PCR_DELAY_90K, "PCR trails DTS by the mux delay");
                }
            }
            previous = Some(pid);
        }
        assert_eq!(keyframes, 4);
        assert_eq!(video_starts, 100);
    }

    #[test]
    fn tables_repeat_on_the_interval_without_keyframes() {
        let mut muxer = RtmpTsMuxer::new();
        muxer.push_audio(&AacData::SequenceHeader(aac_config()), 0);
        let mut tables = 0;
        for ms in (0..2_000).step_by(20) {
            let out = muxer.push_audio(
                &AacData::Frame {
                    data: bytes::Bytes::from_static(&[0x21, 0x10]),
                },
                ms,
            );
            tables += packets(&out).filter(|p| ts_pid(*p) == PAT_PID).count();
        }
        assert_eq!(tables, 4, "PAT every {PSI_INTERVAL_MS} ms over 2 s");
    }

    fn pes_dts(es: &[u8]) -> u64 {
        // PTS+DTS flags (0xc0) put DTS at bytes 14..19; PTS-only puts PTS at 9..14.
        let at = if es[7] & 0xc0 == 0xc0 { 14 } else { 9 };
        let b = &es[at..at + 5];
        (u64::from(b[0] >> 1 & 0x07) << 30)
            | (u64::from(b[1]) << 22)
            | (u64::from(b[2] >> 1) << 15)
            | (u64::from(b[3]) << 7)
            | u64::from(b[4] >> 1)
    }

    fn pcr_times(ts: &[u8]) -> Vec<u64> {
        packets(ts)
            .filter(|p| ts_pid(*p) == PCR_PID)
            .filter_map(|p| ts_timing(p).pcr)
            .collect()
    }

    #[test]
    fn publish_opens_with_a_payload_free_discontinuity_marker() {
        let ts = rtmp_stream(1, 25);
        let first: &[u8; TS_PACKET_LEN] = packets(&ts).next().unwrap();
        assert_eq!(ts_pid(first), PCR_PID);
        assert_eq!(first[3] & 0x30, 0x20, "adaptation field only, no payload");
        let timing = ts_timing(first);
        assert!(timing.discontinuity && timing.pcr == Some(0));
        let later = packets(&ts).skip(1).filter(|p| ts_timing(p).discontinuity);
        assert_eq!(
            later.count(),
            0,
            "only the opening packet flags a discontinuity"
        );
        let second: Vec<u16> = packets(&ts).skip(1).take(2).map(|p| ts_pid(p)).collect();
        assert_eq!(second, [PAT_PID, PMT_PID]);
    }

    #[test]
    fn clock_stays_frequent_and_monotonic_below_25_fps() {
        for fps in [10, 15, 25, 60] {
            let pcrs = pcr_times(&rtmp_stream_at(4, fps, fps * 2));
            let max_gap = pcrs.windows(2).map(|w| w[1] - w[0]).max().unwrap();
            assert!(
                pcrs.windows(2).all(|w| w[1] >= w[0]),
                "monotonic at {fps} fps"
            );
            // Video's own interval at 25 fps and up; otherwise PCR_PERIOD_MS plus one 21 ms
            // audio frame. ISO 13818-1 allows 100 ms.
            let bound = if fps >= 25 {
                1000u32.div_ceil(fps)
            } else {
                PCR_PERIOD_MS + 21
            };
            assert!(
                max_gap <= u64::from(bound) * 90,
                "{fps} fps: max gap {} ms",
                max_gap / 90
            );
        }
    }

    #[test]
    fn audio_only_publish_still_carries_a_clock() {
        let mut muxer = RtmpTsMuxer::new();
        muxer.push_audio(&AacData::SequenceHeader(aac_config()), 0);
        let mut ts = Vec::new();
        for ms in (0..1_000).step_by(21) {
            let data = bytes::Bytes::from_static(&[0x21, 0x10, 0x56]);
            ts.extend(muxer.push_audio(&AacData::Frame { data }, ms));
        }
        let pcrs = pcr_times(&ts);
        let max_gap = pcrs.windows(2).map(|w| w[1] - w[0]).max().unwrap();
        assert!(
            max_gap <= 63 * 90,
            "audio-only max PCR gap {} ms",
            max_gap / 90
        );
    }

    #[test]
    fn audio_pes_states_its_length_and_video_pes_is_unbounded() {
        let ts = rtmp_stream(1, 25);
        for packet in packets(&ts).filter(|p| p[1] & 0x40 != 0) {
            let pid = ts_pid(packet);
            if pid != AUDIO_PID && pid != VIDEO_PID {
                continue;
            }
            let at = if packet[3] & 0x20 != 0 {
                5 + packet[4] as usize
            } else {
                4
            };
            let length = u16::from_be_bytes([packet[at + 4], packet[at + 5]]);
            if pid == VIDEO_PID {
                assert_eq!(length, 0);
            } else {
                // 200-byte AAC payload + 7-byte ADTS + 8-byte PES header remainder.
                assert_eq!(length, 3 + 5 + 7 + 200);
            }
        }
    }

    fn video_frame(keyframe: bool, composition_time: i32) -> H264Data {
        H264Data::Frame {
            keyframe,
            composition_time,
            nalus: Bytes::from_static(&[0x00, 0x00, 0x00, 0x05, 0x65, 0x88, 0x84, 0x21, 0xa0]),
        }
    }

    fn payload(packet: &[u8]) -> &[u8] {
        let offset = if packet[3] & 0x20 != 0 {
            5 + usize::from(packet[4])
        } else {
            4
        };
        &packet[offset..]
    }

    fn read_timestamp(data: &[u8]) -> u64 {
        (u64::from(data[0] & 0x0e) << 29)
            | (u64::from(data[1]) << 22)
            | (u64::from(data[2] & 0xfe) << 14)
            | (u64::from(data[3]) << 7)
            | u64::from(data[4] >> 1)
    }

    #[test]
    fn video_preserves_signed_composition_offsets_including_zero_crossing() {
        let expect = |ticks: i64| -> u64 {
            (ticks + PCR_DELAY_90K as i64).rem_euclid(TIMESTAMP_MODULUS) as u64
        };
        for (dts_ms, offset_ms) in [(100, -40), (20, -40), (100, 40), (u32::MAX, 40)] {
            let mut muxer = RtmpTsMuxer::new();
            muxer.push_video(&H264Data::SequenceHeader(avc_config()), 0);
            let bytes = muxer.push_video(&video_frame(true, offset_ms), dts_ms);
            let packet = bytes
                .as_chunks::<188>()
                .0
                .iter()
                .find(|packet| {
                    ace_media::mpegts::ts_pid(*packet) == VIDEO_PID && packet[1] & 0x40 != 0
                })
                .unwrap();
            let pes = payload(packet);
            assert_eq!(pes[7], 0xc0);
            let expected_pts = expect((i64::from(dts_ms) + i64::from(offset_ms)) * 90);
            assert_eq!(read_timestamp(&pes[9..14]), expected_pts);
            assert_eq!(read_timestamp(&pes[14..19]), expect(i64::from(dts_ms) * 90));
        }
    }

    #[test]
    fn late_join_keyframe_contains_tables_and_advancing_pcr() {
        use ace_media::mpegts::{ts_timing, SelectedPcrClock, VideoAccessPointState};
        let mut muxer = RtmpTsMuxer::new();
        muxer.push_video(&H264Data::SequenceHeader(avc_config()), 0);
        // A joining player never receives this first frame or its original tables.
        muxer.push_video(&video_frame(true, 0), 0);
        let mut access = VideoAccessPointState::new();
        let mut clock = SelectedPcrClock::new();
        let mut found_access = false;
        for timestamp in [2_000, 2_040, 2_080, 2_120] {
            let bytes = muxer.push_video(&video_frame(timestamp == 2_000, 0), timestamp);
            for packet in bytes.as_chunks::<188>().0.iter() {
                found_access |= access.observe(packet);
                clock.observe(ts_timing(packet));
            }
        }
        assert!(
            found_access,
            "a late join needs matching tables and a video access point"
        );
        assert!(access.table_prefix().is_some());
        assert_eq!(clock.elapsed(), Some(std::time::Duration::from_millis(120)));
    }

    #[test]
    fn pcr_adaptation_preserves_pes_payload_and_continuity() {
        for length in [1, 175, 176, 177, 183, 184, 185, 500] {
            let input = vec![0x55; length];
            let mut output = Vec::new();
            let mut cc = 15;
            let flags = AdaptationFlags {
                random_access: true,
                pcr: Some((1 << 33) + 90),
                ..Default::default()
            };
            write_ts_payload(&mut output, VIDEO_PID, &mut cc, Some(flags), &input);
            let mut recovered = Vec::new();
            for (index, packet) in output.as_chunks::<188>().0.iter().enumerate() {
                assert_eq!(packet[3] & 0xf, ((15 + index) & 0xf) as u8);
                assert_eq!(packet[1] & 0x40 != 0, index == 0);
                let timing = ace_media::mpegts::ts_timing(packet);
                assert_eq!(timing.pcr, (index == 0).then_some(90));
                recovered.extend_from_slice(payload(packet));
            }
            assert_eq!(output.len() % 188, 0);
            assert_eq!(recovered, input);
        }
    }

    #[test]
    fn audio_pes_length_matches_payload_and_rejects_adts_overflow() {
        let mut muxer = RtmpTsMuxer::new();
        muxer.push_audio(&AacData::SequenceHeader(aac_config()), 0);
        let bytes = muxer.push_audio(
            &AacData::Frame {
                data: Bytes::from(vec![0x55; MAX_ADTS_PAYLOAD]),
            },
            0,
        );
        let pes: Vec<_> = bytes
            .as_chunks::<188>()
            .0
            .iter()
            .filter(|packet| ace_media::mpegts::ts_pid(*packet) == AUDIO_PID)
            .flat_map(|packet| payload(packet))
            .copied()
            .collect();
        assert_eq!(
            usize::from(u16::from_be_bytes([pes[4], pes[5]])),
            pes.len() - 6
        );
        let adts = &pes[14..];
        let frame_length = (usize::from(adts[3] & 3) << 11)
            | (usize::from(adts[4]) << 3)
            | usize::from(adts[5] >> 5);
        assert_eq!(frame_length, MAX_ADTS_PAYLOAD + 7);
        assert!(muxer
            .push_audio(
                &AacData::Frame {
                    data: Bytes::from(vec![0x55; MAX_ADTS_PAYLOAD + 1])
                },
                20
            )
            .is_empty());
    }
}
