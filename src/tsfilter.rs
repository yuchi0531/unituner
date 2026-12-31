//! Built-in TSFilter for service streams (SPEC §5).
//!
//! A service stream must carry exactly one programme. This module is the
//! per-subscriber filter that turns the shared, post-pipeline multiplex into
//! that single-programme transport stream. One [`ServiceFilter`] instance is
//! created per service-stream subscriber, so two subscribers asking for
//! different services never interfere.
//!
//! # What passes
//!
//! * PID `0x0000` (PAT), rewritten to a single programme (see below).
//! * PID `0x0001` (CAT), `0x0010` (NIT), `0x0011` (SDT/BAT) and `0x0029`
//!   (CDT, logo transmission), byte-identical.
//! * PID `0x0012` (EIT) only when [`ServiceFilterOptions::keep_eit`] is set,
//!   byte-identical and unscoped (all services' EIT, including EIT-other).
//! * The target programme's PMT, whose PID is learned from the PAT.
//! * That PMT's `PCR_PID`, every elementary-stream PID it lists and the PIDs
//!   of DSM-CC data carousels (stream type `0x0B` / `0x0D` or the data carousel
//!   descriptor `0x13`) so BS/CS/CATV logo modules reach the receiver. The PID
//!   set is rebuilt whenever the PMT's `version_number` or its contents change.
//!
//! Everything else is dropped. Null packets (`0x1FFF`) and packets with the
//! transport error indicator set are dropped too.
//!
//! # PAT rewriting
//!
//! The rewritten PAT keeps `transport_stream_id`, the whole version /
//! `current_next_indicator` byte, and forces `section_number = 0`,
//! `last_section_number = 0`. It contains the target programme and, when the
//! original PAT had one, the `program_number == 0` network-PID entry (that
//! entry is not a programme; it identifies the NIT PID and must survive for
//! downstream SI to stay complete). The CRC32 (MPEG-2) is recomputed with
//! [`crate::si::crc32_mpeg2`].
//!
//! The rewritten PAT is a *new logical section stream*: several source packets
//! collapse into one output packet, so the source continuity counter cannot be
//! copied (a receiver would report a continuity error, e.g. CC 0 then 2). The
//! emitted CCs therefore come from a local counter for PID `0x0000`, starting
//! at 0 and incrementing for every emitted packet.
//!
//! [`rewrite_pat_for_service`] is the pure helper behind this, usable and
//! testable on a bare section.
//!
//! # Applicability
//!
//! Only tables with `current_next_indicator == 1` are applied: a next-version
//! PMT must not swap the PCR/ES PIDs before the table is in force (video would
//! stall during the switch), and a next-version PAT must not move the PMT PID
//! early. Such sections are counted in
//! [`ServiceFilter::ignored_next_version_pmt_sections`] and
//! [`ServiceFilter::ignored_next_version_pat_sections`] and never change the
//! forwarded PID set.
//!
//! # Decisions
//!
//! * **No target programme in the PAT**: nothing is emitted for that PAT
//!   (forwarding the original would leak other programmes, and an empty PAT
//!   would make downstream drop the service anyway). The event is counted in
//!   [`ServiceFilter::missing_service_sections`]. Previously learned PMT/ES
//!   knowledge is kept, so a transiently incomplete PAT does not tear down an
//!   otherwise healthy stream.
//! * **Before the first target PMT**: only the fixed PIDs and the target PMT
//!   PID (once the PAT has named it) pass. Other programmes' ES packets are
//!   dropped and counted in [`ServiceFilter::packets_dropped_pre_pmt`]. The PMT
//!   PID itself must pass so the receiver can obtain the PMT at all. The same
//!   rule applies again if a later PAT moves the service to another PMT PID.
//! * **PAT spanning several packets**: the packets are held until the section
//!   completes, then one packet carrying the (short) rewritten section is
//!   emitted in place of the group. This never delays the common single-packet
//!   PAT, which is rewritten and emitted immediately. A multi-section PAT is
//!   treated section by section: only the section that actually contains the
//!   target programme is forwarded.
//! * A PAT section that never completes (continuity gap, or a new section
//!   starting first) is dropped and counted in
//!   [`ServiceFilter::dropped_pat_sections`].
//!
//! The module is synchronous and makes no allocations beyond the buffers it
//! returns; it is intended to run inside the session's per-subscriber forward
//! path once the pipeline has produced aligned 188-byte packets.

use crate::si::{crc32_mpeg2, parse_pmt, SectionAssembler, PAT_PID};

/// Size of a normalized TS packet.
const TS_PACKET_SIZE: usize = 188;

/// The sync byte every TS packet starts with.
const SYNC_BYTE: u8 = 0x47;

/// PID of null packets, which carry nothing.
const NULL_PID: u16 = 0x1FFF;

/// Conditional Access Table PID, forwarded unchanged.
const CAT_PID: u16 = 0x0001;
/// Network Information Table PID, forwarded unchanged.
const NIT_PID: u16 = 0x0010;
/// Service Description Table / Bouquet Association Table PID.
const SDT_PID: u16 = 0x0011;
/// Common Data Table PID, carrying the broadcaster's logo (CDT).
const CDT_PID: u16 = 0x0029;
/// Event Information Table PID. Dropped unless
/// [`ServiceFilterOptions::keep_eit`] is set.
const EIT_PID: u16 = 0x0012;

/// PIDs forwarded regardless of the PAT/PMT contents.
const FIXED_PIDS: [u16; 5] = [PAT_PID, CAT_PID, NIT_PID, SDT_PID, CDT_PID];

/// Largest legal `section_length` plus the 3-byte section header.
const MAX_SECTION_LEN: usize = 4096;

/// Table id of the Program Association Table.
const TABLE_ID_PAT: u8 = 0x00;

/// Fields of a 188-byte TS packet this module needs.
#[derive(Clone, Copy, Debug)]
struct PacketHeader {
    pid: u16,
    payload_unit_start: bool,
    transport_error: bool,
    continuity_counter: u8,
    payload_offset: Option<usize>,
}

/// Parses the header of a 188-byte packet, or returns `None` when the packet is
/// malformed (wrong length or no sync byte).
fn parse_header(packet: &[u8]) -> Option<PacketHeader> {
    if packet.len() < TS_PACKET_SIZE || packet[0] != SYNC_BYTE {
        return None;
    }
    let pid = (u16::from(packet[1] & 0x1F) << 8) | u16::from(packet[2]);
    let payload_offset = match (packet[3] >> 4) & 0x03 {
        0x01 => Some(4),
        0x03 => {
            let offset = 5 + usize::from(packet[4]);
            (offset < TS_PACKET_SIZE).then_some(offset)
        }
        // 0x00 is reserved and 0x02 is "adaptation field only": no payload.
        _ => None,
    };
    Some(PacketHeader {
        pid,
        payload_unit_start: packet[1] & 0x40 != 0,
        transport_error: packet[1] & 0x80 != 0,
        continuity_counter: packet[3] & 0x0F,
        payload_offset,
    })
}

/// Returns the programme-loop bytes of a complete PAT section, or `None` when
/// the section is not a well-formed PAT.
///
/// The input CRC is not checked: the assembler only ever hands over complete
/// sections, and a rewrite replaces the checksum anyway.
fn pat_body(section: &[u8]) -> Option<&[u8]> {
    if section.len() < 12 || section[0] != TABLE_ID_PAT || section[1] & 0x80 == 0 {
        return None;
    }
    let total = 3 + ((usize::from(section[1] & 0x0F) << 8) | usize::from(section[2]));
    if total != section.len() || total > MAX_SECTION_LEN {
        return None;
    }
    let body = &section[8..total - 4];
    if body.len() % 4 != 0 {
        return None;
    }
    Some(body)
}

/// Finds the PMT PID of `service_id` in a complete PAT section.
fn find_program_pid(section: &[u8], service_id: u16) -> Option<u16> {
    if service_id == 0 {
        // Programme number zero is the network PID, never a service.
        return None;
    }
    let body = pat_body(section)?;
    body.chunks_exact(4).find_map(|entry| {
        let program_number = u16::from_be_bytes([entry[0], entry[1]]);
        (program_number == service_id)
            .then(|| (u16::from(entry[2] & 0x1F) << 8) | u16::from(entry[3]))
    })
}

/// Rewrites a PAT section so that it announces only `service_id`.
///
/// The result preserves `table_id`, `transport_stream_id`, the version /
/// `current_next_indicator` byte ([`section[5]`]) and the `program_number == 0`
/// network-PID entry, and forces `section_number = 0` and
/// `last_section_number = 0`. The trailing CRC32 is recomputed over the new
/// section.
///
/// Returns `None` when the input is not a complete PAT section, does not
/// contain `service_id`, or has `current_next_indicator == 0`: a next-version
/// PAT must not be applied before it is in force, so it is never rewritten
/// into an in-force table (callers that count such sections check
/// `section[5]` before calling).
///
/// ```
/// use unituner::si::crc32_mpeg2;
/// use unituner::tsfilter::rewrite_pat_for_service;
///
/// // A one-programme PAT: tsid 0x7FE0, version 0, programme 0x0408 -> PID 0x1F0.
/// let section = [
///     0x00, 0xB0, 0x0D, 0x7F, 0xE0, 0xC1, 0x00, 0x00, 0x04, 0x08, 0xE1, 0xF0,
///     0x00, 0x00, 0x00, 0x00,
/// ];
/// // The sample has a zero CRC; the rewrite computes the real one.
/// let rewritten = rewrite_pat_for_service(&section, 0x0408).unwrap();
/// assert_eq!(crc32_mpeg2(&rewritten[..rewritten.len() - 4]),
///            u32::from_be_bytes(rewritten[rewritten.len() - 4..].try_into().unwrap()));
/// assert!(rewrite_pat_for_service(&section, 0x0409).is_none());
/// ```
#[must_use]
pub fn rewrite_pat_for_service(section_bytes: &[u8], service_id: u16) -> Option<Vec<u8>> {
    if service_id == 0 {
        return None;
    }
    let body = pat_body(section_bytes)?;
    // `current_next_indicator` is the low bit of section[5]; a next-version
    // section (0) must never be rewritten into the in-force stream.
    if section_bytes[5] & 0x01 == 0 {
        return None;
    }

    // Two passes over the (small) entry loop, no intermediate Vec: count
    // the entries to keep and check the target exists, then copy directly.
    let mut keep = 0usize;
    let mut found = false;
    for entry in body.chunks_exact(4) {
        let program_number = u16::from_be_bytes([entry[0], entry[1]]);
        if program_number == 0 || program_number == service_id {
            keep += 1;
            found |= program_number == service_id;
        }
    }
    if !found {
        return None;
    }

    // 5 bytes: transport_stream_id (2), version/current_next (1),
    // section_number (1), last_section_number (1).
    let section_length = 5 + keep * 4 + 4;
    let mut out = Vec::with_capacity(3 + section_length);
    out.push(TABLE_ID_PAT);
    out.push(0xB0 | ((section_length >> 8) as u8 & 0x0F));
    out.push(section_length as u8);
    out.extend_from_slice(&section_bytes[3..5]); // transport_stream_id
    out.push(section_bytes[5]); // reserved bits, version, current_next
    out.push(0x00); // section_number
    out.push(0x00); // last_section_number
    for entry in body.chunks_exact(4) {
        let program_number = u16::from_be_bytes([entry[0], entry[1]]);
        if program_number == 0 || program_number == service_id {
            out.extend_from_slice(entry);
        }
    }
    let crc = crc32_mpeg2(&out);
    out.extend_from_slice(&crc.to_be_bytes());
    Some(out)
}

/// Reassembly state of the PAT PID.
#[derive(Debug, Default)]
struct PatState {
    /// Section bytes collected so far.
    partial: Vec<u8>,
    /// Section length once the header has arrived.
    expected: Option<usize>,
    /// The packet that started the section, kept as the template for the
    /// rewritten output. `None` when no section is in progress.
    /// Stored inline (188 bytes) to avoid a heap allocation per multi-
    /// packet PAT.
    template: Option<[u8; TS_PACKET_SIZE]>,
    /// Payload offset of [`template`](Self::template).
    template_offset: usize,
    /// Continuity counter of the last PAT packet with a payload.
    last_cc: Option<u8>,
    /// Continuity counter of the last PAT packet this filter emitted. The
    /// rewritten PAT is a new logical section stream, so its CCs increment
    /// locally instead of copying the (possibly skipped) source counters.
    out_cc: Option<u8>,
}

impl PatState {
    /// Forgets the section in progress but keeps the continuity counters.
    fn abandon(&mut self) {
        self.partial.clear();
        self.expected = None;
        self.template = None;
        self.template_offset = 0;
    }

    /// Whether a section is currently being assembled.
    fn in_progress(&self) -> bool {
        self.template.is_some()
    }
}

/// Options for [`ServiceFilter`].
///
/// The default matches the historical behaviour: EIT is dropped.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ServiceFilterOptions {
    /// Whether EIT packets on PID `0x0012` pass through unmodified.
    ///
    /// When `true`, every EIT packet passes before and after the PMT, for all
    /// services including EIT-other: the filter does not parse or scope EIT.
    /// When `false` (default), PID `0x0012` is not in the allowed set, so EIT
    /// packets are dropped like any other unknown PID.
    pub keep_eit: bool,
}

/// Per-subscriber service filter (SPEC §5).
///
/// Feed the post-pipeline packets with [`push`](Self::push); only the packets
/// belonging to the configured service (plus the fixed SI PIDs) come back.
#[derive(Debug)]
pub struct ServiceFilter {
    service_id: u16,
    /// Whether PID `0x0012` (EIT) is forwarded unmodified.
    keep_eit: bool,
    /// Target programme's PMT PID, learned from the PAT.
    pmt_pid: Option<u16>,
    /// Target programme's `PCR_PID`, learned from the PMT.
    pcr_pid: Option<u16>,
    /// Elementary-stream PIDs of the target programme.
    es_pids: Vec<u16>,
    /// DSM-CC data-carousel PIDs of the target programme (logo modules).
    carousel_pids: Vec<u16>,
    /// `version_number` of the PMT currently applied.
    pmt_version: Option<u8>,
    /// Whether a PMT for the target programme has been seen.
    pmt_seen: bool,
    pat: PatState,
    pmt_assembler: SectionAssembler,
    /// Bytes of a trailing partial packet, kept for the next push.
    buf: Vec<u8>,
    /// O(1) allow-set for PIDs (8192 bits): fixed + PMT + PCR + ES + carousel.
    /// Rebuilt only when the PAT/PMT changes the set, so the per-packet
    /// hot path is a bit test instead of two linear scans.
    allowed_bitmap: [u64; 128],

    /// Packets offered to the filter.
    pub packets_in: u64,
    /// Packets forwarded.
    ///
    /// A multi-packet PAT collapses into a single rewritten packet, so this
    /// can be lower than `packets_in` by more than the number of dropped
    /// packets.
    pub packets_out: u64,
    /// Packets dropped because their PID is neither fixed, the PMT, nor part
    /// of the target programme (counted only after the first PMT).
    pub packets_dropped_unknown_pid: u64,
    /// Packets dropped before the target programme's first PMT was seen.
    pub packets_dropped_pre_pmt: u64,
    /// Null packets (`0x1FFF`) dropped.
    pub packets_dropped_null: u64,
    /// Packets dropped because the transport error indicator was set.
    pub packets_dropped_tei: u64,
    /// Packets dropped because they were malformed (no sync byte).
    pub packets_dropped_malformed: u64,
    /// PAT sections rewritten and emitted.
    pub pat_rewrites: u64,
    /// Times the allowed PMT/PCR/ES PID set was (re)built.
    pub pmt_updates: u64,
    /// PAT sections that did not contain the configured service.
    pub missing_service_sections: u64,
    /// PAT sections abandoned before they completed.
    pub dropped_pat_sections: u64,
    /// PAT sections ignored because `current_next_indicator` was 0 (a
    /// next-version table: it must not move the PMT PID before it is in force).
    pub ignored_next_version_pat_sections: u64,
    /// PMT sections ignored because `current_next_indicator` was 0. Applying
    /// one early would swap the PCR/ES PID set before the version is in force.
    pub ignored_next_version_pmt_sections: u64,
}

impl ServiceFilter {
    /// Creates a filter for the service whose ISDB service id is `service_id`.
    ///
    /// Equivalent to [`with_options`](Self::with_options) and the default
    /// [`ServiceFilterOptions`], i.e. EIT is dropped.
    pub fn new(service_id: u16) -> Self {
        Self::with_options(service_id, ServiceFilterOptions::default())
    }

    /// Creates a filter with explicit options.
    pub fn with_options(service_id: u16, options: ServiceFilterOptions) -> Self {
        let mut filter = Self {
            service_id,
            keep_eit: options.keep_eit,
            pmt_pid: None,
            pcr_pid: None,
            es_pids: Vec::new(),
            carousel_pids: Vec::new(),
            pmt_version: None,
            pmt_seen: false,
            pat: PatState::default(),
            pmt_assembler: SectionAssembler::new(),
            buf: Vec::new(),
            allowed_bitmap: [0u64; 128],
            packets_in: 0,
            packets_out: 0,
            packets_dropped_unknown_pid: 0,
            packets_dropped_pre_pmt: 0,
            packets_dropped_null: 0,
            packets_dropped_tei: 0,
            packets_dropped_malformed: 0,
            pat_rewrites: 0,
            pmt_updates: 0,
            missing_service_sections: 0,
            dropped_pat_sections: 0,
            ignored_next_version_pat_sections: 0,
            ignored_next_version_pmt_sections: 0,
        };
        filter.rebuild_allowed();
        filter
    }

    /// The service id this filter was created for.
    pub fn service_id(&self) -> u16 {
        self.service_id
    }

    /// The PMT PID currently associated with the service, if the PAT named it.
    pub fn pmt_pid(&self) -> Option<u16> {
        self.pmt_pid
    }

    /// `version_number` of the PMT currently applied, if one was applied.
    ///
    /// A next-version PMT (`current_next_indicator == 0`) never changes this.
    pub fn pmt_version(&self) -> Option<u8> {
        self.pmt_version
    }

    /// Feeds a run of 188-byte packets and returns the packets to forward.
    ///
    /// `packets` should hold a whole number of packets. Trailing partial bytes
    /// (fewer than 188) are buffered and completed by a later call, so chunk
    /// boundaries never change the output.
    pub fn push(&mut self, packets: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(packets.len().min(1 << 20));
        if self.buf.is_empty() {
            // Fast path: process in place, only the trailing partial
            // (<188 bytes) is ever copied into the buffer.
            let complete = packets.len() - packets.len() % TS_PACKET_SIZE;
            for packet in packets[..complete].chunks_exact(TS_PACKET_SIZE) {
                self.process(packet, &mut out);
            }
            self.buf.extend_from_slice(&packets[complete..]);
            return out;
        }
        let mut buf = std::mem::take(&mut self.buf);
        buf.extend_from_slice(packets);
        let complete = buf.len() - buf.len() % TS_PACKET_SIZE;
        for packet in buf[..complete].chunks_exact(TS_PACKET_SIZE) {
            self.process(packet, &mut out);
        }
        buf.drain(..complete);
        self.buf = buf;
        out
    }

    fn rebuild_allowed(&mut self) {
        self.allowed_bitmap = [0u64; 128];
        let set = |bm: &mut [u64; 128], pid: u16| {
            // Release-mode assert: a PID outside the 13-bit range would index
            // past the bitmap instead of merely tripping a debug check.
            assert!(pid <= NULL_PID, "PID out of the 13-bit range");
            bm[(pid >> 6) as usize] |= 1u64 << (pid & 63);
        };
        for &pid in &FIXED_PIDS {
            set(&mut self.allowed_bitmap, pid);
        }
        if self.keep_eit {
            set(&mut self.allowed_bitmap, EIT_PID);
        }
        if let Some(pid) = self.pmt_pid {
            set(&mut self.allowed_bitmap, pid);
        }
        if let Some(pid) = self.pcr_pid {
            set(&mut self.allowed_bitmap, pid);
        }
        for &pid in &self.es_pids {
            set(&mut self.allowed_bitmap, pid);
        }
        for &pid in &self.carousel_pids {
            set(&mut self.allowed_bitmap, pid);
        }
    }

    /// Handles one 188-byte packet.
    fn process(&mut self, packet: &[u8], out: &mut Vec<u8>) {
        self.packets_in += 1;
        let Some(header) = parse_header(packet) else {
            self.packets_dropped_malformed += 1;
            return;
        };
        if header.transport_error {
            self.packets_dropped_tei += 1;
            return;
        }
        if header.pid == NULL_PID {
            self.packets_dropped_null += 1;
            return;
        }
        if header.pid == PAT_PID {
            self.handle_pat(packet, &header, out);
            return;
        }
        if Some(header.pid) == self.pmt_pid {
            if header.payload_offset.is_some() {
                for section in self.pmt_assembler.push_packet(packet) {
                    self.apply_pmt_section(&section.bytes);
                }
            }
            out.extend_from_slice(packet);
            self.packets_out += 1;
            return;
        }
        if self.is_allowed(header.pid) {
            out.extend_from_slice(packet);
            self.packets_out += 1;
        } else if self.pmt_seen {
            self.packets_dropped_unknown_pid += 1;
        } else {
            self.packets_dropped_pre_pmt += 1;
        }
    }

    /// Whether `pid` should be forwarded according to the current knowledge.
    #[inline]
    fn is_allowed(&self, pid: u16) -> bool {
        // Checked access: a PID outside the 13-bit range is simply not allowed
        // instead of indexing past the bitmap.
        self.allowed_bitmap
            .get((pid >> 6) as usize)
            .is_some_and(|word| (word >> (pid & 63)) & 1 == 1)
    }

    /// Buffers PAT packets and emits the rewritten PAT once its section is
    /// complete.
    fn handle_pat(&mut self, packet: &[u8], header: &PacketHeader, out: &mut Vec<u8>) {
        let Some(offset) = header.payload_offset else {
            // Adaptation field only: no section bytes, nothing to do.
            return;
        };
        let payload = &packet[offset..];
        if payload.is_empty() {
            return;
        }

        if let Some(last) = self.pat.last_cc {
            if header.continuity_counter == last {
                // A retransmitted packet carries nothing new.
                return;
            }
            if self.pat.in_progress() && header.continuity_counter != last.wrapping_add(1) & 0x0F {
                self.pat.abandon();
                self.dropped_pat_sections += 1;
            }
        }
        self.pat.last_cc = Some(header.continuity_counter);

        if header.payload_unit_start {
            let pointer = usize::from(payload[0]);
            let start = 1 + pointer;
            if start > payload.len() {
                // The pointer field points past the packet: unusable.
                if self.pat.in_progress() {
                    self.pat.abandon();
                    self.dropped_pat_sections += 1;
                }
                return;
            }

            // Bytes before the pointer finish the section still in progress.
            if self.pat.in_progress() && pointer > 0 {
                self.continue_pat_section(&payload[1..start], out);
            }
            if self.pat.in_progress() {
                // A new section starts here, so this one is abandoned.
                self.pat.abandon();
                self.dropped_pat_sections += 1;
            }

            // A PAT may carry several sections, and each may span packets.
            self.walk_pat_sections(&payload[start..], packet, offset, out);
        } else if self.pat.in_progress() {
            let used = self.continue_pat_section(payload, out);
            if used < payload.len() {
                // The section in progress completed inside this packet and a
                // second section starts right after it: handle it as if the
                // packet had begun with a pointer field pointing here.
                self.walk_pat_sections(&payload[used..], packet, offset, out);
            }
        }
    }

    /// Feeds `bytes` to the PAT section in progress and emits it if it has now
    /// fully arrived.
    ///
    /// Returns the number of bytes consumed: fewer than `bytes.len()` only when
    /// the section completed and the rest of `bytes` belongs to a following
    /// section (a continuation packet may carry several sections).
    fn continue_pat_section(&mut self, bytes: &[u8], out: &mut Vec<u8>) -> usize {
        let mut used = 0;
        if self.pat.expected.is_none() {
            // The section header itself was split across packets.
            let take = (3 - self.pat.partial.len()).min(bytes.len());
            self.pat.partial.extend_from_slice(&bytes[..take]);
            used += take;
            if self.pat.partial.len() < 3 {
                return used;
            }
            let total = 3
                + ((usize::from(self.pat.partial[1] & 0x0F) << 8)
                    | usize::from(self.pat.partial[2]));
            if !(12..=MAX_SECTION_LEN).contains(&total) {
                // A corrupt section length: drop it and do not try to read the
                // rest of the packet as another section (its boundaries are
                // unknown now).
                self.pat.abandon();
                self.dropped_pat_sections += 1;
                return bytes.len();
            }
            self.pat.expected = Some(total);
        }

        let expected = self.pat.expected.unwrap_or(0);
        let need = expected.saturating_sub(self.pat.partial.len());
        let take = need.min(bytes.len() - used);
        self.pat
            .partial
            .extend_from_slice(&bytes[used..used + take]);
        used += take;
        if self.pat.partial.len() < expected {
            return used;
        }

        let section = std::mem::take(&mut self.pat.partial);
        let template = self.pat.template.take();
        let template_offset = self.pat.template_offset;
        self.pat.expected = None;
        if let Some(template) = template {
            self.emit_pat(&section, &template, template_offset, out);
        }
        used
    }

    /// Walks a run of complete or partial PAT sections, emitting the complete
    /// ones and buffering the last, incomplete one.
    fn walk_pat_sections(
        &mut self,
        rest: &[u8],
        packet: &[u8],
        payload_offset: usize,
        out: &mut Vec<u8>,
    ) {
        let mut rest = rest;
        while !rest.is_empty() && rest[0] != 0xFF {
            if rest.len() < 3 {
                // The header is split across packets: buffer what there is and
                // let the continuation path compute the length.
                debug_assert_eq!(packet.len(), TS_PACKET_SIZE);
                self.pat.template = packet.try_into().ok();
                self.pat.template_offset = payload_offset;
                self.pat.partial.extend_from_slice(rest);
                return;
            }
            let total = 3 + ((usize::from(rest[1] & 0x0F) << 8) | usize::from(rest[2]));
            if !(12..=MAX_SECTION_LEN).contains(&total) {
                // A corrupt section length: drop it and abandon any section in
                // progress, exactly like `continue_pat_section` does, so the
                // dropped section is counted instead of silently vanishing.
                self.pat.abandon();
                self.dropped_pat_sections += 1;
                return;
            }
            if rest.len() >= total {
                // Callers slice whole packets, so this cannot fail; making it a
                // panic instead of a silent drop keeps a future caller honest.
                let template: &[u8; TS_PACKET_SIZE] =
                    packet.try_into().expect("callers pass whole packets");
                self.emit_pat(&rest[..total], template, payload_offset, out);
                rest = &rest[total..];
            } else {
                debug_assert_eq!(packet.len(), TS_PACKET_SIZE);
                self.pat.expected = Some(total);
                self.pat.template = packet.try_into().ok();
                self.pat.template_offset = payload_offset;
                self.pat.partial.extend_from_slice(rest);
                return;
            }
        }
    }

    /// Rewrites `section` and emits it in place of `template`.
    ///
    /// The packet's header is preserved except for `payload_unit_start_indicator`
    /// and the continuity counter, which come from a local sequence for PID
    /// `0x0000`: the rewritten PAT is a new logical section stream, so its first
    /// packet is CC 0 and every following one increments by one. Copying the
    /// source counters would emit jumps (0, 2, 4, …) whenever a multi-packet PAT
    /// collapses into one packet, which strict demuxers report as continuity
    /// errors. PUSI is set because every emitted packet starts a section, even
    /// when the template was a continuation packet. The payload is replaced by a
    /// zero pointer field, the rewritten section, and `0xFF` stuffing.
    ///
    /// A section with `current_next_indicator == 0` is a next-version table: it
    /// is counted and not emitted, so a version switch cannot move the service
    /// to another PMT PID before the new PAT is in force.
    fn emit_pat(
        &mut self,
        section: &[u8],
        template: &[u8; TS_PACKET_SIZE],
        payload_offset: usize,
        out: &mut Vec<u8>,
    ) {
        if section.get(5).is_some_and(|byte| byte & 0x01 == 0) {
            self.ignored_next_version_pat_sections += 1;
            return;
        }
        let Some(rewritten) = rewrite_pat_for_service(section, self.service_id) else {
            self.missing_service_sections += 1;
            return;
        };
        // The template packet may carry a large adaptation field, which shrinks
        // the payload capacity even though the rewritten (single-programme)
        // section is short. Fall back to a minimal 4-byte header (payload
        // only, no adaptation field) sized for the completed section instead
        // of dropping a PAT that would have fitted.
        let mut payload_offset = payload_offset;
        let mut strip_adaptation = false;
        let capacity = TS_PACKET_SIZE.saturating_sub(payload_offset + 1);
        if rewritten.len() > capacity {
            let minimal_capacity = TS_PACKET_SIZE - (4 + 1);
            if rewritten.len() > minimal_capacity {
                // Should be impossible for a single programme; never emit a
                // torn section.
                self.dropped_pat_sections += 1;
                return;
            }
            payload_offset = 4;
            strip_adaptation = true;
        }
        // Copy the template straight into `out` and patch it in place:
        // one copy instead of template->Vec + Vec->out.
        let base = out.len();
        out.extend_from_slice(template);
        let cc = match self.pat.out_cc {
            Some(cc) => cc.wrapping_add(1) & 0x0F,
            None => 0,
        };
        self.pat.out_cc = Some(cc);
        if strip_adaptation {
            // Switch the adaptation-field control to "payload only" (0x01);
            // the bytes that held the adaptation field are overwritten by the
            // pointer field, the section and 0xFF stuffing below.
            out[base + 3] = (out[base + 3] & 0xCF) | 0x10;
        }
        out[base + 3] = (out[base + 3] & 0xF0) | cc;
        // Every emitted packet begins a section, even when the template was a
        // continuation packet of the original (PUSI clear).
        out[base + 1] |= 0x40;
        out[base + payload_offset] = 0x00;
        out[base + payload_offset + 1..base + payload_offset + 1 + rewritten.len()]
            .copy_from_slice(&rewritten);
        out[base + payload_offset + 1 + rewritten.len()..base + TS_PACKET_SIZE].fill(0xFF);
        self.packets_out += 1;
        self.pat_rewrites += 1;

        if let Some(pmt_pid) = find_program_pid(section, self.service_id) {
            self.set_pmt_pid(pmt_pid);
        }
    }

    /// Records a PMT PID learned from the PAT, resetting PMT-derived state when
    /// it changes.
    fn set_pmt_pid(&mut self, pmt_pid: u16) {
        if self.pmt_pid == Some(pmt_pid) {
            return;
        }
        self.pmt_pid = Some(pmt_pid);
        self.pmt_assembler.reset();
        self.pcr_pid = None;
        self.es_pids.clear();
        self.carousel_pids.clear();
        self.pmt_version = None;
        self.pmt_seen = false;
        self.rebuild_allowed();
    }

    /// Applies a complete PMT section when it describes the target programme
    /// and is the version currently in force.
    fn apply_pmt_section(&mut self, section: &[u8]) {
        let Ok(pmt) = parse_pmt(section) else {
            return;
        };
        if pmt.program_number != self.service_id {
            return;
        }
        if !pmt.current_next {
            // A next-version PMT: applying it now would swap the PCR/ES PIDs
            // before the version is in force and stall the video.
            self.ignored_next_version_pmt_sections += 1;
            return;
        }

        let version = Some(pmt.version_number);
        // Fast path: the common case is a retransmitted, unchanged PMT.
        // Compare as sets without allocating (streams are few).
        if self.pmt_seen && self.pmt_version == version && self.pcr_pid == Some(pmt.pcr_pid) {
            let mut distinct = 0usize;
            let mut all_known = true;
            for (i, &(_, pid)) in pmt.streams.iter().enumerate() {
                if pid == NULL_PID {
                    continue;
                }
                if pmt.streams[..i].iter().any(|&(_, p)| p == pid) {
                    continue;
                }
                distinct += 1;
                if !self.es_pids.contains(&pid) {
                    all_known = false;
                }
            }
            // Compare the carousel set the same way: every distinct carousel
            // PID of the PMT must already be known, and there must be no extra
            // one on the filter side.
            let mut distinct_carousels = 0usize;
            let mut carousels_known = true;
            for (i, &pid) in pmt.carousel_pids.iter().enumerate() {
                if pid == NULL_PID {
                    continue;
                }
                if pmt.carousel_pids[..i].contains(&pid) {
                    continue;
                }
                distinct_carousels += 1;
                if !self.carousel_pids.contains(&pid) {
                    carousels_known = false;
                }
            }
            if all_known
                && carousels_known
                && distinct == self.es_pids.len()
                && distinct_carousels == self.carousel_pids.len()
            {
                return;
            }
        }
        let mut streams: Vec<u16> = Vec::with_capacity(pmt.streams.len());
        for &(_, pid) in &pmt.streams {
            if pid != NULL_PID && !streams.contains(&pid) {
                streams.push(pid);
            }
        }
        let mut carousels: Vec<u16> = Vec::with_capacity(pmt.carousel_pids.len());
        for &pid in &pmt.carousel_pids {
            if pid != NULL_PID && !carousels.contains(&pid) {
                carousels.push(pid);
            }
        }
        let changed = !self.pmt_seen
            || self.pmt_version != version
            || self.pcr_pid != Some(pmt.pcr_pid)
            || self.es_pids.len() != streams.len()
            || streams.iter().any(|pid| !self.es_pids.contains(pid))
            || self.carousel_pids != carousels;
        if changed {
            self.pmt_seen = true;
            self.pmt_version = version;
            self.pcr_pid = Some(pmt.pcr_pid);
            self.es_pids = streams;
            self.carousel_pids = carousels;
            self.rebuild_allowed();
            self.pmt_updates += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Minimal PAT section with the given `(program_number, pmt_pid)` entries.
    fn pat_section(programs: &[(u16, u16)]) -> Vec<u8> {
        let mut rest = Vec::new();
        rest.extend_from_slice(&[0x00, 0x00]); // network PID entry
        rest.extend_from_slice(&(0xE000 | NIT_PID).to_be_bytes());
        for &(program, pmt_pid) in programs {
            rest.extend_from_slice(&program.to_be_bytes());
            rest.extend_from_slice(&(0xE000 | pmt_pid).to_be_bytes());
        }
        let section_length = 5 + rest.len() + 4;
        let mut section = vec![
            0x00,
            0xB0 | ((section_length >> 8) as u8 & 0x0F),
            section_length as u8,
            0x7F,
            0xE0,
            0xC1,
            0x00,
            0x00,
        ];
        section.extend_from_slice(&rest);
        let crc = crc32_mpeg2(&section);
        section.extend_from_slice(&crc.to_be_bytes());
        section
    }

    #[test]
    fn rewrite_keeps_the_target_programme_and_the_network_entry() {
        let section = pat_section(&[(0x0400, 0x0100), (0x0401, 0x0101)]);
        let rewritten = rewrite_pat_for_service(&section, 0x0401).unwrap();

        assert_eq!(&rewritten[3..5], &section[3..5]); // tsid
        assert_eq!(rewritten[5], section[5]); // version / current_next
        assert_eq!(rewritten[6], 0); // section_number
        assert_eq!(rewritten[7], 0); // last_section_number
                                     // Network entry plus one programme.
        assert_eq!(rewritten.len(), 3 + 5 + 2 * 4 + 4);
        // CRC covers the section minus its trailing 4 bytes.
        let crc = u32::from_be_bytes(rewritten[rewritten.len() - 4..].try_into().unwrap());
        assert_eq!(crc, crc32_mpeg2(&rewritten[..rewritten.len() - 4]));
    }

    #[test]
    fn rewrite_returns_none_when_the_service_is_absent() {
        let section = pat_section(&[(0x0400, 0x0100)]);
        assert!(rewrite_pat_for_service(&section, 0x0409).is_none());
        assert!(rewrite_pat_for_service(&section, 0).is_none());
        assert!(rewrite_pat_for_service(&[], 0x0400).is_none());
    }

    #[test]
    fn rewrite_returns_none_for_a_next_version_section() {
        // current_next_indicator == 0 (0xC0): a next-version PAT must never be
        // rewritten into the in-force stream.
        let mut section = pat_section(&[(0x0400, 0x0100)]);
        section[5] = 0xC0;
        assert!(rewrite_pat_for_service(&section, 0x0400).is_none());
        // The in-force spelling (0xC1) still rewrites.
        section[5] = 0xC1;
        assert!(rewrite_pat_for_service(&section, 0x0400).is_some());
    }

    /// One 188-byte packet carrying `payload`, with `pid` and continuity
    /// counter `cc`.
    fn packet(pid: u16, payload_unit_start: bool, cc: u8, payload: &[u8]) -> Vec<u8> {
        assert!(payload.len() <= TS_PACKET_SIZE - 4);
        let mut packet = vec![0xFFu8; TS_PACKET_SIZE];
        packet[0] = SYNC_BYTE;
        packet[1] = ((payload_unit_start as u8) << 6) | (pid >> 8) as u8;
        packet[2] = pid as u8;
        packet[3] = 0x10 | (cc & 0x0F);
        packet[4..4 + payload.len()].copy_from_slice(payload);
        packet
    }

    /// A short section packetised into as many packets as it needs.
    fn section_packets(pid: u16, section: &[u8]) -> Vec<u8> {
        let mut packets = Vec::new();
        let mut remaining = section;
        let mut cc = 0u8;
        let mut first = true;
        while first || !remaining.is_empty() {
            let capacity = TS_PACKET_SIZE - 4 - usize::from(first);
            let take = capacity.min(remaining.len());
            let mut payload = Vec::with_capacity(take + 1);
            if first {
                payload.push(0x00);
            }
            payload.extend_from_slice(&remaining[..take]);
            remaining = &remaining[take..];
            packets.extend_from_slice(&packet(pid, first, cc, &payload));
            cc = cc.wrapping_add(1) & 0x0F;
            first = false;
        }
        packets
    }

    /// PMT section for `program_number` with one PCR PID and the given ES PIDs.
    fn pmt_section(program_number: u16, pcr_pid: u16, es_pids: &[u16]) -> Vec<u8> {
        let mut rest = Vec::new();
        rest.extend_from_slice(&(0xE000 | pcr_pid).to_be_bytes());
        rest.extend_from_slice(&[0xF0, 0x00]);
        for &pid in es_pids {
            rest.extend_from_slice(&[0x1B, (0xE0 | (pid >> 8)) as u8, pid as u8, 0xF0, 0x00]);
        }
        let section_length = 5 + rest.len() + 4;
        let mut section = vec![
            0x02,
            0xB0 | ((section_length >> 8) as u8 & 0x0F),
            section_length as u8,
            (program_number >> 8) as u8,
            program_number as u8,
            0xC1,
            0x00,
            0x00,
        ];
        section.extend_from_slice(&rest);
        let crc = crc32_mpeg2(&section);
        section.extend_from_slice(&crc.to_be_bytes());
        section
    }

    /// An EIT packet on PID `0x0012` with a recognisable, byte-stable payload.
    fn eit_packet(cc: u8) -> Vec<u8> {
        let mut payload = vec![0xAAu8; TS_PACKET_SIZE - 4];
        payload[0] = 0x00; // pointer field
        payload[1] = 0x4E; // table id: EIT actual TS, present/following
        packet(EIT_PID, true, cc, &payload)
    }

    #[test]
    fn eit_is_dropped_by_default() {
        // The default options must preserve the historical behaviour: even
        // after the target PMT is known, PID 0x0012 is an unknown PID.
        let mut filter = ServiceFilter::new(0x0400);
        let mut stream = section_packets(PAT_PID, &pat_section(&[(0x0400, 0x0100)]));
        stream.extend_from_slice(&section_packets(
            0x0100,
            &pmt_section(0x0400, 0x0101, &[0x0121]),
        ));
        let eit = eit_packet(0);
        stream.extend_from_slice(&eit);

        let out = filter.push(&stream);
        assert!(
            !out.chunks_exact(TS_PACKET_SIZE)
                .any(
                    |packet| ((u16::from(packet[1] & 0x1F) << 8) | u16::from(packet[2])) == EIT_PID
                ),
            "EIT must not leak by default"
        );
        assert_eq!(filter.packets_dropped_unknown_pid, 1);
        assert_eq!(filter.packets_out, 2, "rewritten PAT plus the PMT");
    }

    #[test]
    fn eit_passes_unchanged_before_the_first_pat_when_keep_eit() {
        // The bitmap must already contain 0x0012, so EIT passes from the very
        // first packet, before any PAT or PMT is known.
        let eit = eit_packet(0);
        let mut filter =
            ServiceFilter::with_options(0x0400, ServiceFilterOptions { keep_eit: true });
        let out = filter.push(&eit);
        assert_eq!(out, eit, "EIT bytes must be forwarded unmodified");
        assert_eq!(filter.packets_out, 1);
        assert_eq!(filter.packets_dropped_pre_pmt, 0);

        // It also passes after the PAT/PMT, still byte-identical.
        let mut stream = section_packets(PAT_PID, &pat_section(&[(0x0400, 0x0100)]));
        stream.extend_from_slice(&section_packets(
            0x0100,
            &pmt_section(0x0400, 0x0101, &[0x0121]),
        ));
        let later = eit_packet(1);
        stream.extend_from_slice(&later);
        let out = filter.push(&stream);
        assert!(
            out.chunks_exact(TS_PACKET_SIZE)
                .any(|packet| packet == &later[..]),
            "EIT after the PMT must be forwarded byte-identically"
        );
        assert_eq!(filter.packets_dropped_unknown_pid, 0);
    }

    #[test]
    fn eit_is_dropped_before_the_first_pmt_by_default() {
        let eit = eit_packet(0);
        let mut filter = ServiceFilter::new(0x0400);
        let out = filter.push(&eit);
        assert!(out.is_empty());
        assert_eq!(filter.packets_dropped_pre_pmt, 1);
    }

    #[test]
    fn emit_pat_falls_back_to_a_minimal_header_when_adaptation_is_large() {
        // A template whose payload starts at offset 175 leaves only 12 bytes
        // of capacity — too small for the 20-byte rewritten section — but the
        // minimal 4-byte-header form (183 bytes) fits.
        let section = pat_section(&[(0x0400, 0x0100)]);
        let mut template = [0xFFu8; TS_PACKET_SIZE];
        template[0] = SYNC_BYTE;
        template[1] = 0x40; // PUSI, PID 0x0000
        template[2] = 0x00;
        template[3] = 0x30; // adaptation field + payload
        template[4] = 170; // adaptation field length: payload starts at 175
        let mut filter = ServiceFilter::new(0x0400);
        let mut out = Vec::new();
        filter.emit_pat(&section, &template, 175, &mut out);
        assert_eq!(out.len(), TS_PACKET_SIZE);
        assert_eq!(filter.packets_out, 1);
        assert_eq!(filter.pat_rewrites, 1);
        assert_eq!(filter.dropped_pat_sections, 0);
        // Adaptation control is now payload-only and the section starts at 5.
        assert_eq!(out[3] >> 4, 0x01);
        assert_eq!(out[4], 0x00, "pointer field");
        let rewritten = rewrite_pat_for_service(&section, 0x0400).unwrap();
        assert_eq!(&out[5..5 + rewritten.len()], &rewritten[..]);
        assert!(out[5 + rewritten.len()..].iter().all(|&b| b == 0xFF));
        assert_eq!(filter.pmt_pid, Some(0x0100));
    }
}
