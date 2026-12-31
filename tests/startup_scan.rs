//! Startup service scan (SPEC §8): the background task fills the service
//! table for every channel whose tuner works, leaves it alone for a channel
//! whose tuner fails, and stops promptly on shutdown.
//!
//! Every test drives [`unituner::scan::startup_scan`] with a fake tuner command
//! and a temporary config directory, so the real process tree, the session
//! manager and the shared table are all exercised together.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use unituner::config::Config;
use unituner::scan::{startup_scan, startup_scan_with};
use unituner::services::{
    load_service_cache, read_service_cache, service_fingerprint, write_service_cache,
    write_service_cache_with_partial, ServiceRecord, ServiceTable,
};
use unituner::session::{SessionManager, SessionPhase, TunerUser};
use unituner::si::crc32_mpeg2;
use unituner::tsframe::TS_PACKET_SIZE;

const NETWORK_ID: u16 = 0x7FE0;
const TSID: u16 = 0x7FE0;

// ---------------------------------------------------------------------------
// TS fixture builders (PAT + SDT + NIT for two services)
// ---------------------------------------------------------------------------

fn packet(pid: u16, payload_unit_start: bool, cc: u8, payload: &[u8]) -> Vec<u8> {
    let mut packet = vec![0xFFu8; TS_PACKET_SIZE];
    packet[0] = 0x47;
    packet[1] = ((payload_unit_start as u8) << 6) | (pid >> 8) as u8;
    packet[2] = pid as u8;
    packet[3] = 0x10 | (cc & 0x0F);
    packet[4..4 + payload.len()].copy_from_slice(payload);
    packet
}

fn section(table_id: u8, id: u16, rest: &[u8]) -> Vec<u8> {
    section_with(table_id, id, 0xC1, 0x00, 0x00, rest)
}

/// A section with explicit `version_and_current`, `section_number` and
/// `last_section_number`.
fn section_with(
    table_id: u8,
    id: u16,
    version_and_current: u8,
    section_number: u8,
    last_section_number: u8,
    rest: &[u8],
) -> Vec<u8> {
    let section_length = 5 + rest.len() + 4;
    let mut bytes = vec![
        table_id,
        0xB0 | ((section_length >> 8) as u8 & 0x0F),
        section_length as u8,
        (id >> 8) as u8,
        id as u8,
        version_and_current,
        section_number,
        last_section_number,
    ];
    bytes.extend_from_slice(rest);
    let crc = crc32_mpeg2(&bytes);
    bytes.extend_from_slice(&crc.to_be_bytes());
    bytes
}

fn pat_section(tsid: u16, programs: &[(u16, u16)]) -> Vec<u8> {
    let mut rest = Vec::new();
    rest.extend_from_slice(&[0x00, 0x00]);
    rest.extend_from_slice(&(0xE000u16 | 0x0010).to_be_bytes());
    for &(program, pmt_pid) in programs {
        rest.extend_from_slice(&program.to_be_bytes());
        rest.extend_from_slice(&(0xE000 | pmt_pid).to_be_bytes());
    }
    section(0x00, tsid, &rest)
}

fn sdt_section(original_network_id: u16, tsid: u16, services: &[(u16, u8, &str)]) -> Vec<u8> {
    sdt_section_with(0x42, original_network_id, tsid, 0, 0, services)
}

/// An SDT section with an explicit table id and section numbers.
fn sdt_section_with(
    table_id: u8,
    original_network_id: u16,
    tsid: u16,
    section_number: u8,
    last_section_number: u8,
    services: &[(u16, u8, &str)],
) -> Vec<u8> {
    let mut loop_rest = Vec::new();
    for &(service_id, service_type, name) in services {
        let mut encoded = vec![0x1B, 0x28, 0x4A];
        encoded.extend_from_slice(name.as_bytes());
        let mut descriptor = vec![service_type, 0x00, encoded.len() as u8];
        descriptor.extend_from_slice(&encoded);
        loop_rest.extend_from_slice(&service_id.to_be_bytes());
        loop_rest.push(0xFD);
        let loop_length = 2 + descriptor.len();
        loop_rest.extend_from_slice(&[((loop_length >> 8) & 0x0F) as u8, loop_length as u8]);
        loop_rest.push(0x48);
        loop_rest.push(descriptor.len() as u8);
        loop_rest.extend_from_slice(&descriptor);
    }
    let mut rest = vec![
        (original_network_id >> 8) as u8,
        original_network_id as u8,
        0xFF,
    ];
    rest.extend_from_slice(&loop_rest);
    section_with(
        table_id,
        tsid,
        0xC1,
        section_number,
        last_section_number,
        &rest,
    )
}

fn nit_section(network_id: u16) -> Vec<u8> {
    let mut rest = vec![0xF0, 0x00];
    rest.extend_from_slice(&[0xF0, 0x00]);
    section(0x40, network_id, &rest)
}

fn section_packets(pid: u16, section: &[u8]) -> Vec<u8> {
    section_packets_with_cc(pid, section, 0)
}

/// Like [`section_packets`] but starting at `cc`: two sections on the same PID
/// need different continuity counters, or the assembler sees the second one as
/// a retransmission of the first.
fn section_packets_with_cc(pid: u16, section: &[u8], start_cc: u8) -> Vec<u8> {
    let mut packets = Vec::new();
    let mut remaining = section;
    let mut cc = start_cc;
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

/// Builds a TS stream from `(pid, section)` pairs, keeping one continuity
/// counter per PID so consecutive sections on the same PID are not mistaken for
/// retransmissions.
fn stream_of(sections: &[(u16, Vec<u8>)]) -> Vec<u8> {
    let mut counters: std::collections::HashMap<u16, u8> = std::collections::HashMap::new();
    let mut stream = Vec::new();
    for (pid, section) in sections {
        let cc = counters.entry(*pid).or_insert(0);
        let packets = section_packets_with_cc(*pid, section, *cc);
        // Each emitted packet consumed one continuity counter value.
        let count = packets.len() / TS_PACKET_SIZE;
        *cc = (*cc + count as u8) & 0x0F;
        stream.extend_from_slice(&packets);
    }
    stream
}

/// Two services on one multiplex: PAT, SDT and NIT.
fn multiplex() -> Vec<u8> {
    let mut stream = Vec::new();
    stream.extend_from_slice(&section_packets(
        0x0000,
        &pat_section(TSID, &[(0x0408, 0x01F0), (0x0409, 0x01F1)]),
    ));
    stream.extend_from_slice(&section_packets(
        0x0011,
        &sdt_section(
            NETWORK_ID,
            TSID,
            &[(0x0408, 0x01, "NHK General"), (0x0409, 0x01, "NHK E")],
        ),
    ));
    stream.extend_from_slice(&section_packets(0x0010, &nit_section(NETWORK_ID)));
    stream
}

/// PMT for `program_number` with one H.264 elementary stream per `es_pids`
/// entry. The PMT PID is the one the PAT announced, so the scan's parser sees
/// the table where the multiplex says it is.
fn pmt_section(program_number: u16, pcr_pid: u16, es_pids: &[u16]) -> Vec<u8> {
    let mut rest = Vec::new();
    rest.extend_from_slice(&(0xE000 | pcr_pid).to_be_bytes());
    rest.extend_from_slice(&[0xF0, 0x00]); // program_info_length 0
    for &pid in es_pids {
        rest.extend_from_slice(&[0x1B, (0xE0 | (pid >> 8)) as u8, pid as u8, 0xF0, 0x00]);
    }
    section(0x02, program_number, &rest)
}

/// The core tables of one multiplex for `services` (`(service_id, pmt_pid,
/// name)`), split into "the PAT alone" and "everything else".
///
/// A fake tuner that hands the PAT over first and only streams the rest later
/// stays inside the per-channel budget (and out of the SI grace) while the
/// other channel is being observed, which is what makes the overlap of a
/// parallel pass measurable from the timestamps each tuner command writes.
fn core_tables(services: &[(u16, u16, &str)], pmt: bool, nit: bool) -> (Vec<u8>, Vec<u8>) {
    let programs: Vec<(u16, u16)> = services
        .iter()
        .map(|&(service_id, pmt_pid, _)| (service_id, pmt_pid))
        .collect();
    let names: Vec<(u16, u8, &str)> = services
        .iter()
        .map(|&(service_id, _, name)| (service_id, 0x01, name))
        .collect();
    let pat = stream_of(&[(0x0000, pat_section(TSID, &programs))]);
    let mut rest: Vec<(u16, Vec<u8>)> = Vec::new();
    if pmt {
        for (index, &(service_id, pmt_pid, _)) in services.iter().enumerate() {
            rest.push((
                pmt_pid,
                pmt_section(service_id, pmt_pid, &[0x0100 + index as u16]),
            ));
        }
    }
    rest.push((0x0011, sdt_section(NETWORK_ID, TSID, &names)));
    if nit {
        rest.push((0x0010, nit_section(NETWORK_ID)));
    }
    (pat, stream_of(&rest))
}

/// [`core_tables`] concatenated into one stream.
fn core_multiplex(services: &[(u16, u16, &str)], pmt: bool, nit: bool) -> Vec<u8> {
    let (pat, rest) = core_tables(services, pmt, nit);
    [pat, rest].concat()
}

/// Channel 27's two services (`multiplex()` without a PMT).
const SERVICES_27: &[(u16, u16, &str)] =
    &[(0x0408, 0x01F0, "NHK General"), (0x0409, 0x01F1, "NHK E")];
/// A second multiplex for channel 28, with different service ids so both
/// channels' results are distinguishable in the table.
const SERVICES_28: &[(u16, u16, &str)] = &[(0x0410, 0x01F2, "BS1"), (0x0411, 0x01F3, "BS2")];

/// Reads a one-line epoch-nanosecond timestamp written by a fake tuner.
fn read_nanos(path: &Path) -> u128 {
    std::fs::read_to_string(path)
        .unwrap_or_else(|error| panic!("{} was never written: {error}", path.display()))
        .trim()
        .parse()
        .unwrap_or_else(|error| panic!("{} is not epoch nanos: {error}", path.display()))
}

// ---------------------------------------------------------------------------
// Config fixture
// ---------------------------------------------------------------------------

const SERVER: &str = "addr: \":0\"\nidle_timeout_secs: 1\n";

const PIPELINES: &str = "pipelines:\n  pass:\n    - \"cat\"\ntypes: {}\n";

const GOOD_CHANNEL: &str = "- name: NHK\n  type: GR\n  channel: \"27\"\n";
const DEAD_CHANNEL: &str = "- name: Broken\n  type: DEAD\n  channel: \"1\"\n";
const SECOND_CHANNEL: &str = "- name: Second\n  type: GR\n  channel: \"28\"\n";

/// `sh -c "cat <path>; sleep 30"`: streams the fixture, then keeps the pipe
/// open like a real tuner.
fn streaming_command(path: &Path) -> String {
    format!("sh -c \"cat {}; sleep 30\"", path.display())
}

/// A `GR` tuner running `gr` plus a `DEAD` tuner running `dead`.
fn tuners(gr: &str, dead: &str) -> String {
    format!(
        "- name: good\n  types: [GR]\n  command: '{gr}'\n\
         - name: dead\n  types: [DEAD]\n  command: '{dead}'\n"
    )
}

/// Captures the warning messages emitted through the scoped tracing subscriber.
///
/// `#[tokio::test]` runs each test on its own current-thread runtime, so the
/// thread-local default subscriber sees its events without touching the global
/// dispatcher.
#[derive(Clone, Default)]
struct CapturedWarnings(Arc<std::sync::Mutex<Vec<String>>>);

impl CapturedWarnings {
    fn subscriber(&self) -> CaptureSubscriber {
        CaptureSubscriber(self.0.clone())
    }

    fn messages(&self) -> Vec<String> {
        self.0.lock().expect("lock").clone()
    }
}

struct CaptureSubscriber(Arc<std::sync::Mutex<Vec<String>>>);

impl tracing::Subscriber for CaptureSubscriber {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.level() == &tracing::Level::WARN
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut visitor = MessageVisitor::default();
        event.record(&mut visitor);
        if let Some(message) = visitor.message {
            self.0.lock().expect("lock").push(message);
        }
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

#[derive(Default)]
struct MessageVisitor {
    message: Option<String>,
}

impl tracing::field::Visit for MessageVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.message = Some(format!("{value:?}"));
        }
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "message" {
            self.message = Some(value.to_string());
        }
    }
}

struct Fixture {
    _dir: tempfile::TempDir,
    path: PathBuf,
}

impl Fixture {
    fn new(tuners: &str, channels: &str) -> Self {
        let dir = tempfile::TempDir::new().expect("tempdir");
        for (name, body) in [
            ("server.yml", SERVER.to_string()),
            ("tuners.yml", tuners.to_string()),
            ("channels.yml", channels.to_string()),
            ("pipelines.yml", PIPELINES.to_string()),
        ] {
            std::fs::write(dir.path().join(name), body).expect("write config");
        }
        Self {
            path: dir.path().to_path_buf(),
            _dir: dir,
        }
    }

    fn write_ts(&self, name: &str, bytes: &[u8]) -> PathBuf {
        let path = self.path.join(name);
        std::fs::write(&path, bytes).expect("write fixture ts");
        path
    }

    fn manager(&self) -> SessionManager {
        let config = Config::load(&self.path).expect("config loads");
        SessionManager::new(Arc::new(config), ServiceTable::new())
    }

    fn config(&self) -> Arc<Config> {
        Arc::new(Config::load(&self.path).expect("config loads"))
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Writes the synthetic PAT + PMT + SDT + NIT multiplex to the path named by
/// `UNITUNER_LIVE_FIXTURE`, for the manual live-server check.
///
/// It is a no-op in normal test runs (the variable is unset), so it does not
/// touch `/tmp` or any shared state.
#[test]
fn export_live_fixture_for_manual_checks() {
    if let Some(path) = std::env::var_os("UNITUNER_LIVE_FIXTURE") {
        std::fs::write(path, core_multiplex(SERVICES_27, true, true))
            .expect("write the live fixture TS");
    }
}

#[tokio::test]
async fn startup_scan_populates_the_table_for_a_working_channel() {
    // 27 streams a real multiplex; the DEAD channel's tuner exits at once.
    let fixture = Fixture::new(&tuners("true", "true"), "");
    let ts = fixture.write_ts("mux.ts", &multiplex());
    std::fs::write(
        fixture.path.join("tuners.yml"),
        tuners(&streaming_command(&ts), "sh -c \"exit 1\""),
    )
    .expect("rewrite tuners.yml");
    std::fs::write(
        fixture.path.join("channels.yml"),
        format!("{GOOD_CHANNEL}{DEAD_CHANNEL}"),
    )
    .expect("write channels.yml");

    let manager = fixture.manager();
    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(startup_scan(
        manager.clone(),
        fixture.config(),
        fixture.path.clone(),
        shutdown_rx,
    ));

    // One pass: 27 succeeds and the failing channel is not retried.
    tokio::time::timeout(Duration::from_secs(20), task)
        .await
        .expect("startup scan finished")
        .expect("startup scan task");

    let services = manager.services().list();
    assert_eq!(services.len(), 2, "{services:?}");
    assert_eq!(services[0].name, "NHK General");
    assert_eq!(services[0].network_id, NETWORK_ID);
    assert_eq!(services[0].tsid, TSID);
    assert_eq!(services[0].service_id, 0x0408);
    assert_eq!(services[0].service_type, 0x01);
    assert_eq!(services[0].pmt_pid, Some(0x01F0));
    assert_eq!(
        services[0].channel,
        Some(("GR".to_string(), "27".to_string()))
    );
    assert_eq!(services[1].name, "NHK E");
    assert_eq!(services[1].pmt_pid, Some(0x01F1));

    // The scan session is released before the task ends.
    assert!(manager.sessions_snapshot().is_empty());
    manager.shutdown().await;
}

/// Bytes with no `0x47` sync byte at all, like a TLV/MMT stream.
fn tlv_bytes() -> Vec<u8> {
    let mut bytes = Vec::new();
    for index in 0..256u16 {
        bytes.extend_from_slice(&[
            0x80 | ((index >> 8) as u8 & 0x01),
            0xA0 | (index as u8 & 0x1F),
            0x12,
            0x34,
            0x56,
            0x78,
        ]);
    }
    bytes
}

#[tokio::test]
async fn startup_scan_finds_services_behind_a_tlv_like_pipeline() {
    // The tuner emits TLV-like bytes: a TS normalizer would discard the whole
    // stream. The pipeline records its stdin and converts it into the synthetic
    // TS, which unituner then scans.
    let fixture = Fixture::new(&tuners("true", "true"), "");
    let tlv = tlv_bytes();
    let tlv_path = fixture.write_ts("tlv.bin", &tlv);
    let ts = fixture.write_ts("mux.ts", &multiplex());
    let capture = fixture.path.join("pipeline-stdin.bin");
    let tuners_yml = format!(
        "- name: bs4k\n  types: [BS4K]\n  command: 'cat {}'\n",
        tlv_path.display()
    );
    std::fs::write(fixture.path.join("tuners.yml"), tuners_yml).expect("rewrite tuners.yml");
    std::fs::write(
        fixture.path.join("channels.yml"),
        "- name: BS4K\n  type: BS4K\n  channel: \"BS01\"\n",
    )
    .expect("write channels.yml");
    let pipelines = format!(
        "pipelines:\n  mmt:\n    - \"sh -c 'cat > {}; cat {}'\"\ntypes:\n  BS4K: {{ pipeline: mmt }}\n",
        capture.display(),
        ts.display()
    );
    std::fs::write(fixture.path.join("pipelines.yml"), pipelines).expect("write pipelines.yml");

    let manager = fixture.manager();
    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    tokio::time::timeout(
        Duration::from_secs(20),
        tokio::spawn(startup_scan(
            manager.clone(),
            fixture.config(),
            fixture.path.clone(),
            shutdown_rx,
        )),
    )
    .await
    .expect("startup scan finished")
    .expect("startup scan task");

    let services = manager.services().list();
    assert_eq!(services.len(), 2, "{services:?}");
    assert_eq!(services[0].name, "NHK General");
    assert_eq!(
        services[0].channel,
        Some(("BS4K".to_string(), "BS01".to_string()))
    );

    // Stage 0 received the tuner bytes byte-for-byte: no TS sync detection
    // (which would have thrown the TLV-like bytes away) ran before the converter.
    let recorded = std::fs::read(&capture).expect("pipeline stdin was recorded");
    assert_eq!(recorded, tlv);

    // The release runs after the scan task returns; give the stop path a
    // bounded moment under parallel test load (process teardown is async).
    for _ in 0..100 {
        if manager.sessions_snapshot().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(manager.sessions_snapshot().is_empty());
    manager.shutdown().await;
}

#[tokio::test]
async fn startup_scan_leaves_the_table_empty_when_the_tuner_fails() {
    // The only channel's tuner exits before producing any byte.
    let fixture = Fixture::new(&tuners("true", "sh -c \"exit 1\""), DEAD_CHANNEL);

    let manager = fixture.manager();
    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(startup_scan(
        manager.clone(),
        fixture.config(),
        fixture.path.clone(),
        shutdown_rx,
    ));

    tokio::time::timeout(Duration::from_secs(20), task)
        .await
        .expect("startup scan finished")
        .expect("startup scan task");

    assert!(manager.services().list().is_empty());
    assert!(manager.sessions_snapshot().is_empty());
    manager.shutdown().await;
}

#[tokio::test]
async fn startup_scan_tolerates_twelve_seconds_before_the_first_byte() {
    // `tune` on the failing deployment needs 6–11 s to lock and dantto4k needs
    // 9–15 s before its first output, so 12 s must fit the default budgets.
    let fixture = Fixture::new(&tuners("true", "true"), "");
    let ts = fixture.write_ts("mux.ts", &core_multiplex(SERVICES_27, true, true));
    let command = format!("sh -c \"sleep 12; cat {}; sleep 30\"", ts.display());
    std::fs::write(fixture.path.join("tuners.yml"), tuners(&command, "true"))
        .expect("rewrite tuners.yml");
    std::fs::write(fixture.path.join("channels.yml"), GOOD_CHANNEL).expect("write channels.yml");

    let manager = fixture.manager();
    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let started = Instant::now();
    let task = tokio::spawn(startup_scan(
        manager.clone(),
        fixture.config(),
        fixture.path.clone(),
        shutdown_rx,
    ));
    tokio::time::timeout(Duration::from_secs(20), task)
        .await
        .expect("startup scan finished")
        .expect("startup scan task");
    let elapsed = started.elapsed();

    let services = manager.services().list();
    assert_eq!(services.len(), 2, "{services:?}");
    assert!(
        elapsed >= Duration::from_secs(12),
        "the scan did not wait for the delayed output: {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(18),
        "the default budget wasted time after the first byte: {elapsed:?}"
    );
    manager.shutdown().await;
}

#[tokio::test]
async fn an_explicit_five_second_scan_budget_times_out_a_twelve_second_startup() {
    use unituner::scan::{run_scan, ScanQuery};

    let fixture = Fixture::new(&tuners("true", "true"), "");
    let ts = fixture.write_ts("mux.ts", &core_multiplex(SERVICES_27, true, true));
    let command = format!("sh -c \"sleep 12; cat {}; sleep 30\"", ts.display());
    std::fs::write(fixture.path.join("tuners.yml"), tuners(&command, "true"))
        .expect("rewrite tuners.yml");
    let config = fixture.config();
    // Channel 27 is already configured, so `refresh` is required for the
    // discovery scan to tune it again. `dryRun` keeps channels.yml untouched.
    std::fs::write(fixture.path.join("channels.yml"), GOOD_CHANNEL).expect("write channels.yml");
    let mut query = ScanQuery::from_params(&std::collections::HashMap::from([
        ("type".to_string(), "GR".to_string()),
        ("minCh".to_string(), "27".to_string()),
        ("maxCh".to_string(), "27".to_string()),
        ("refresh".to_string(), "true".to_string()),
        ("dryRun".to_string(), "true".to_string()),
    ]))
    .expect("query");
    query.timeout = Duration::from_secs(5);

    let (tx, mut rx) = tokio::sync::mpsc::channel(64);
    let started = Instant::now();
    tokio::time::timeout(
        Duration::from_secs(15),
        run_scan(&fixture.manager(), &config, &fixture.path, &query, tx, None),
    )
    .await
    .expect("the explicit budget must end the scan")
    .expect("scan");
    let elapsed = started.elapsed();
    assert!(elapsed >= Duration::from_secs(4), "{elapsed:?}");
    assert!(elapsed < Duration::from_secs(10), "{elapsed:?}");

    let mut progress = String::new();
    while let Ok(line) = rx.try_recv() {
        progress.push_str(&line);
    }
    assert!(
        progress.contains("tuner failed to start: timed out waiting for the tuner to start"),
        "a 5 s budget must report a timeout, not services: {progress:?}"
    );
    assert!(!progress.contains("services found"), "{progress:?}");
}

#[tokio::test]
async fn startup_scan_does_not_cache_an_all_start_failure_pass() {
    // A broken command must not be remembered as "this config has no services":
    // an empty services.json would suppress the next boot's retry.
    let fixture = Fixture::new(&tuners("/nonexistent/x", "true"), GOOD_CHANNEL);
    let manager = fixture.manager();
    run_startup(&fixture, manager.clone()).await;
    assert!(
        !fixture.path.join("services.json").exists(),
        "an all-start-failure pass must not write services.json"
    );
    assert!(manager.services().is_empty());
    manager.shutdown().await;
}

#[tokio::test]
async fn startup_scan_warns_once_when_every_channel_fails_to_start_a_tuner() {
    let capture = CapturedWarnings::default();
    let _guard = tracing::subscriber::set_default(capture.subscriber());
    let channels = "- name: A\n  type: GR\n  channel: \"26\"\n\
                    - name: B\n  type: GR\n  channel: \"27\"\n\
                    - name: C\n  type: GR\n  channel: \"28\"\n";
    let fixture = Fixture::new(
        "- name: broken\n  types: [GR]\n  command: '/nonexistent/x {channel}'\n",
        channels,
    );
    let manager = fixture.manager();
    run_startup(&fixture, manager.clone()).await;

    let messages = capture.messages();
    let aggregate =
        "every channel failed to start its tuner; check tuners.yml (command/device path)";
    assert_eq!(
        messages
            .iter()
            .filter(|message| message.contains(aggregate))
            .count(),
        1,
        "exactly one aggregate warning: {messages:?}"
    );
    assert!(!fixture.path.join("services.json").exists());
    manager.shutdown().await;
}

#[tokio::test]
async fn startup_scan_stops_on_shutdown() {
    // The tuner produces no byte at all, so the scan is mid-tune when the
    // shutdown signal arrives.
    let fixture = Fixture::new(
        "- name: good\n  types: [GR]\n  command: 'sh -c \"sleep 30\"'\n",
        GOOD_CHANNEL,
    );

    let manager = fixture.manager();
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(startup_scan(
        manager.clone(),
        fixture.config(),
        fixture.path.clone(),
        shutdown_rx,
    ));

    // Let the scan reach the acquire, then shut down the way `serve` does.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let started = Instant::now();
    let _ = shutdown_tx.send(true);
    manager.shutdown().await;
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the startup scan stopped promptly")
        .expect("startup scan task");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the startup scan took {:?} to stop",
        started.elapsed()
    );
    assert!(manager.sessions_snapshot().is_empty());
}

#[tokio::test]
async fn startup_scan_releases_the_tuner_for_the_next_channel() {
    // The first channel streams a real multiplex and the second also has a
    // working tuner: the scan's own session must be released in between, so the
    // second channel is never reported as busy.
    let fixture = Fixture::new(&tuners("true", "true"), "");
    let ts = fixture.write_ts("mux.ts", &multiplex());
    let command = streaming_command(&ts);
    // Two independent GR tuners, so a lingering scan session on the first would
    // make the second channel busy.
    std::fs::write(
        fixture.path.join("tuners.yml"),
        format!(
            "- name: good\n  types: [GR]\n  command: '{command}'\n\
             - name: second\n  types: [GR]\n  command: '{command}'\n"
        ),
    )
    .expect("rewrite tuners.yml");
    std::fs::write(
        fixture.path.join("channels.yml"),
        format!("{GOOD_CHANNEL}{SECOND_CHANNEL}"),
    )
    .expect("write channels.yml");

    let manager = fixture.manager();
    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(startup_scan(
        manager.clone(),
        fixture.config(),
        fixture.path.clone(),
        shutdown_rx,
    ));

    tokio::time::timeout(Duration::from_secs(20), task)
        .await
        .expect("startup scan finished")
        .expect("startup scan task");

    let channels: Vec<String> = manager
        .services()
        .list()
        .iter()
        .filter_map(|record| record.channel.as_ref().map(|(_, channel)| channel.clone()))
        .collect();
    assert!(
        channels.contains(&"27".to_string()) && channels.contains(&"28".to_string()),
        "both channels must be scanned: {channels:?}"
    );
    assert!(manager.sessions_snapshot().is_empty());
    manager.shutdown().await;
}

#[tokio::test]
async fn startup_scan_ignores_an_sdt_other_and_still_finds_the_real_services() {
    // The stream starts with the SDT-other (0x46) of another transponder, then
    // carries the real SDT-actual (0x42) of this multiplex. Only the latter may
    // reach the service table.
    let fixture = Fixture::new(&tuners("true", "true"), "");
    let stream = stream_of(&[
        (
            0x0000,
            pat_section(TSID, &[(0x0408, 0x01F0), (0x0409, 0x01F1)]),
        ),
        (
            0x0011,
            sdt_section_with(
                0x46,
                NETWORK_ID,
                0x1111,
                0,
                0,
                &[(0x7001, 0x01, "Wrong Transponder")],
            ),
        ),
        (
            0x0011,
            sdt_section(
                NETWORK_ID,
                TSID,
                &[(0x0408, 0x01, "NHK General"), (0x0409, 0x01, "NHK E")],
            ),
        ),
        (0x0010, nit_section(NETWORK_ID)),
    ]);
    let ts = fixture.write_ts("mux.ts", &stream);
    std::fs::write(
        fixture.path.join("tuners.yml"),
        tuners(&streaming_command(&ts), "true"),
    )
    .expect("rewrite tuners.yml");
    std::fs::write(fixture.path.join("channels.yml"), GOOD_CHANNEL).expect("write channels.yml");

    let manager = fixture.manager();
    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(startup_scan(
        manager.clone(),
        fixture.config(),
        fixture.path.clone(),
        shutdown_rx,
    ));
    tokio::time::timeout(Duration::from_secs(20), task)
        .await
        .expect("startup scan finished")
        .expect("startup scan task");

    let services = manager.services().list();
    let names: Vec<&str> = services.iter().map(|record| record.name.as_str()).collect();
    assert_eq!(names, ["NHK General", "NHK E"], "{services:?}");
    assert!(
        !services
            .iter()
            .any(|record| record.name == "Wrong Transponder"),
        "the SDT-other must not contribute services: {services:?}"
    );
    assert!(services.iter().all(|record| record.tsid == TSID));
    manager.shutdown().await;
}

#[tokio::test]
async fn startup_scan_collects_every_section_of_a_multi_section_sdt() {
    // A 3-section SDT-actual. Sections 2 and 0 arrive before section 1, so the
    // scan must not stop at the first SDT section it sees.
    let fixture = Fixture::new(&tuners("true", "true"), "");
    let stream = stream_of(&[
        (
            0x0000,
            pat_section(
                TSID,
                &[
                    (0x0408, 0x01F0),
                    (0x0409, 0x01F1),
                    (0x040A, 0x01F2),
                    (0x040B, 0x01F3),
                ],
            ),
        ),
        (
            0x0011,
            sdt_section_with(
                0x42,
                NETWORK_ID,
                TSID,
                2,
                2,
                &[(0x040A, 0x01, "Service Two")],
            ),
        ),
        (
            0x0011,
            sdt_section_with(
                0x42,
                NETWORK_ID,
                TSID,
                0,
                2,
                &[(0x0408, 0x01, "Service Zero")],
            ),
        ),
        (
            0x0011,
            sdt_section_with(
                0x42,
                NETWORK_ID,
                TSID,
                1,
                2,
                &[(0x0409, 0x01, "Service One")],
            ),
        ),
        (0x0010, nit_section(NETWORK_ID)),
    ]);
    let ts = fixture.write_ts("mux.ts", &stream);
    std::fs::write(
        fixture.path.join("tuners.yml"),
        tuners(&streaming_command(&ts), "true"),
    )
    .expect("rewrite tuners.yml");
    std::fs::write(fixture.path.join("channels.yml"), GOOD_CHANNEL).expect("write channels.yml");

    let manager = fixture.manager();
    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(startup_scan(
        manager.clone(),
        fixture.config(),
        fixture.path.clone(),
        shutdown_rx,
    ));
    tokio::time::timeout(Duration::from_secs(20), task)
        .await
        .expect("startup scan finished")
        .expect("startup scan task");

    let mut ids: Vec<u16> = manager
        .services()
        .list()
        .iter()
        .map(|record| record.service_id)
        .collect();
    ids.sort_unstable();
    assert_eq!(
        ids,
        [0x0408, 0x0409, 0x040A],
        "every section of the SDT must contribute: {:?}",
        manager.services().list()
    );
    manager.shutdown().await;
}

#[tokio::test]
async fn a_scan_api_reports_a_user_takeover_as_preempted() {
    // A viewer takes the tuner while the scan is reading the channel. The
    // channel must be reported as preempted (the startup scan retries it with
    // the busy backoff), never as "no signal", which would write the channel
    // off for the lifetime of the process.
    use unituner::scan::{run_scan, ScanQuery};

    let fixture = Fixture::new(&tuners("true", "true"), "");
    // A stream without SI: the scan keeps reading until its budget, which is
    // the window a viewer takeover has to land in.
    let mut packet = vec![0x11u8; TS_PACKET_SIZE];
    packet[0] = 0x47;
    let ts = fixture.write_ts(
        "silent.ts",
        &[packet.clone(), packet.clone(), packet].concat(),
    );
    let command = streaming_command(&ts);
    std::fs::write(
        fixture.path.join("tuners.yml"),
        format!("- name: good\n  types: [GR]\n  command: '{command}'\n"),
    )
    .expect("rewrite tuners.yml");
    std::fs::write(fixture.path.join("channels.yml"), GOOD_CHANNEL).expect("write channels.yml");

    let manager = fixture.manager();
    let config = fixture.config();
    let mut query = ScanQuery::from_params(&std::collections::HashMap::from([
        ("type".to_string(), "GR".to_string()),
        ("minCh".to_string(), "27".to_string()),
        ("maxCh".to_string(), "27".to_string()),
        ("scanMode".to_string(), "Channel".to_string()),
        // The channel is already configured: scan it again, without writing.
        ("refresh".to_string(), "true".to_string()),
        ("dryRun".to_string(), "true".to_string()),
    ]))
    .expect("query");
    query.timeout = Duration::from_secs(20);

    let (tx, mut rx) = tokio::sync::mpsc::channel(64);
    let scan = tokio::spawn({
        let manager = manager.clone();
        let config = Arc::clone(&config);
        let dir = fixture.path.clone();
        async move { run_scan(&manager, &config, &dir, &query, tx, None).await }
    });

    // Take the tuner over once the scan is streaming on it (a takeover cannot
    // replace a reservation that is still starting).
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let streaming = manager.sessions_snapshot().iter().any(|session| {
            session.type_name == "GR"
                && session.channel == "27"
                && session.phase == unituner::session::SessionPhase::Ready
        });
        if streaming {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the scan never acquired the tuner: {:?}",
            manager.sessions_snapshot()
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // A different channel: a same-channel request would just join the scan.
    let viewer = manager
        .acquire(
            "GR",
            "28",
            unituner::session::TunerUser::new("viewer", 0),
            None,
            true,
        )
        .await
        .expect("the viewer must win over the scan");

    let result = tokio::time::timeout(Duration::from_secs(15), scan)
        .await
        .expect("the scan must finish")
        .expect("scan task");
    result.expect("the scan itself must not fail");

    let mut progress = String::new();
    while let Ok(line) = rx.try_recv() {
        progress.push_str(&line);
    }
    assert!(
        progress.contains("preempted"),
        "the scan must report the preemption instead of no signal: {progress:?}"
    );

    drop(viewer);
    manager.shutdown().await;
}

#[tokio::test]
async fn startup_scan_tunes_two_channels_on_two_tuners_at_once() {
    // Two GR tuners and two channels. Each fake tuner writes the epoch
    // nanoseconds of its own start, then streams only the PAT, waits 1 s,
    // stamps a second marker and streams the rest of the multiplex (SDT + NIT,
    // but no PMT, so the channel ends on the 700 ms SI grace).
    //
    // A sequential pass cannot start the second tuner before the first
    // channel's grace expires, so `start_28 < sdt_27` can only hold when both
    // channels are tuned concurrently. The session snapshot is sampled as well:
    // two `GR` sessions must be `Ready` at the same instant.
    let fixture = Fixture::new(&tuners("true", "true"), "");
    for (channel, services) in [("27", SERVICES_27), ("28", SERVICES_28)] {
        let (pat, rest) = core_tables(services, false, true);
        fixture.write_ts(&format!("{channel}-pat.ts"), &pat);
        fixture.write_ts(&format!("{channel}-rest.ts"), &rest);
    }

    let dir = fixture.path.display().to_string();
    // `{channel}` is substituted by the session layer before argv splitting, so
    // one command template serves both channels. argv[0] is `sh` (executed
    // directly, no implicit shell): the double-quoted argument is one token.
    let command = format!(
        "sh -c \"date +%s%N > {dir}/scan_{{channel}}.start; cat {dir}/{{channel}}-pat.ts; \
         sleep 1.0; date +%s%N > {dir}/scan_{{channel}}.sdt; cat {dir}/{{channel}}-rest.ts; sleep 30\""
    );
    std::fs::write(
        fixture.path.join("tuners.yml"),
        format!(
            "- name: tuner-a\n  types: [GR]\n  command: '{command}'\n\
             - name: tuner-b\n  types: [GR]\n  command: '{command}'\n"
        ),
    )
    .expect("rewrite tuners.yml");
    std::fs::write(
        fixture.path.join("channels.yml"),
        format!("{GOOD_CHANNEL}{SECOND_CHANNEL}"),
    )
    .expect("write channels.yml");

    let manager = fixture.manager();
    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

    // Sample the session table while the pass runs and remember whether both
    // channels were `Ready` at the same instant.
    let overlapping = Arc::new(AtomicBool::new(false));
    let poller = {
        let manager = manager.clone();
        let overlapping = Arc::clone(&overlapping);
        tokio::spawn(async move {
            loop {
                let snapshot = manager.sessions_snapshot();
                let ready = |channel: &str| {
                    snapshot.iter().any(|session| {
                        session.type_name == "GR"
                            && session.channel == channel
                            && session.phase == SessionPhase::Ready
                    })
                };
                if ready("27") && ready("28") {
                    overlapping.store(true, Ordering::SeqCst);
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
    };

    let started = Instant::now();
    let task = tokio::spawn(startup_scan(
        manager.clone(),
        fixture.config(),
        fixture.path.clone(),
        shutdown_rx,
    ));
    tokio::time::timeout(Duration::from_secs(20), task)
        .await
        .expect("startup scan finished")
        .expect("startup scan task");
    let elapsed = started.elapsed();
    poller.abort();

    let start_27 = read_nanos(&fixture.path.join("scan_27.start"));
    let start_28 = read_nanos(&fixture.path.join("scan_28.start"));
    let sdt_27 = read_nanos(&fixture.path.join("scan_27.sdt"));
    let sdt_28 = read_nanos(&fixture.path.join("scan_28.sdt"));
    assert!(
        start_27 < sdt_28 && start_28 < sdt_27,
        "the two tuners must run concurrently: 27 {start_27}..{sdt_27}, 28 {start_28}..{sdt_28}"
    );
    assert!(
        overlapping.load(Ordering::SeqCst),
        "two GR sessions must be Ready at the same instant"
    );
    // One channel costs ~1 s of stream + the 700 ms grace; a sequential pass
    // would cost twice that.
    assert!(
        elapsed < Duration::from_secs(3),
        "the parallel pass took {elapsed:?}"
    );

    let mut found: Vec<(String, String)> = manager
        .services()
        .list()
        .iter()
        .map(|record| {
            let channel = record
                .channel
                .as_ref()
                .map(|(_, channel)| channel.clone())
                .unwrap_or_default();
            (channel, record.name.clone())
        })
        .collect();
    found.sort();
    assert_eq!(
        found,
        [
            ("27".to_string(), "NHK E".to_string()),
            ("27".to_string(), "NHK General".to_string()),
            ("28".to_string(), "BS1".to_string()),
            ("28".to_string(), "BS2".to_string()),
        ],
        "both channels' services must be in the table"
    );
    assert!(manager.sessions_snapshot().is_empty());
    manager.shutdown().await;
}

#[tokio::test]
async fn startup_scan_exits_once_the_core_tables_are_complete() {
    // PAT + PMT + SDT-actual + NIT-actual in one burst, then the tuner keeps
    // the stream open (`sleep 30`): the scan must return as soon as the core
    // tables are in, well before CHANNEL_TIMEOUT (25 s) and without waiting for
    // the stream to end.
    let fixture = Fixture::new(&tuners("true", "true"), "");
    let ts = fixture.write_ts("mux.ts", &core_multiplex(SERVICES_27, true, true));
    std::fs::write(
        fixture.path.join("tuners.yml"),
        tuners(&streaming_command(&ts), "true"),
    )
    .expect("rewrite tuners.yml");
    std::fs::write(fixture.path.join("channels.yml"), GOOD_CHANNEL).expect("write channels.yml");

    let manager = fixture.manager();
    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let started = Instant::now();
    let task = tokio::spawn(startup_scan(
        manager.clone(),
        fixture.config(),
        fixture.path.clone(),
        shutdown_rx,
    ));
    tokio::time::timeout(Duration::from_secs(20), task)
        .await
        .expect("startup scan finished")
        .expect("startup scan task");
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(3),
        "the scan waited {elapsed:?} for a stream that never ends"
    );

    let services = manager.services().list();
    assert_eq!(services.len(), 2, "{services:?}");
    assert_eq!(services[0].name, "NHK General");
    assert_eq!(services[0].network_id, NETWORK_ID); // NIT-actual
    assert_eq!(services[0].tsid, TSID);
    assert_eq!(services[0].pmt_pid, Some(0x01F0)); // PAT
    assert_eq!(services[1].name, "NHK E");
    assert_eq!(services[1].pmt_pid, Some(0x01F1));
    assert!(manager.sessions_snapshot().is_empty());
    manager.shutdown().await;
}

#[tokio::test]
async fn startup_scan_falls_back_to_the_sdt_network_id_after_the_grace() {
    // PAT + PMT + SDT-actual, but no NIT-actual, and the stream stays open. The
    // scan must still finish on SI_GRACE_AFTER_SDT (700 ms) + slack instead of
    // the channel budget, and the records must carry the SDT's
    // original_network_id as their network id (the documented fallback).
    let fixture = Fixture::new(&tuners("true", "true"), "");
    let (pat, rest) = core_tables(SERVICES_27, true, false);
    let ts = fixture.write_ts("mux.ts", &[pat, rest].concat());
    std::fs::write(
        fixture.path.join("tuners.yml"),
        tuners(&streaming_command(&ts), "true"),
    )
    .expect("rewrite tuners.yml");
    std::fs::write(fixture.path.join("channels.yml"), GOOD_CHANNEL).expect("write channels.yml");

    let manager = fixture.manager();
    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let started = Instant::now();
    let task = tokio::spawn(startup_scan(
        manager.clone(),
        fixture.config(),
        fixture.path.clone(),
        shutdown_rx,
    ));
    tokio::time::timeout(Duration::from_secs(20), task)
        .await
        .expect("startup scan finished")
        .expect("startup scan task");
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(4),
        "the scan waited {elapsed:?} after a complete SDT without a NIT"
    );
    // The grace really was waited out (a channel that exited earlier would have
    // had every core table, which this stream never provides).
    assert!(
        elapsed >= Duration::from_millis(500),
        "the SDT grace was not applied: {elapsed:?}"
    );

    let services = manager.services().list();
    assert_eq!(services.len(), 2, "{services:?}");
    assert_eq!(services[0].name, "NHK General");
    assert_eq!(
        services[0].network_id, NETWORK_ID,
        "the SDT's original_network_id is the documented fallback"
    );
    assert_eq!(services[0].tsid, TSID);
    assert_eq!(services[0].pmt_pid, Some(0x01F0));
    assert_eq!(services[1].name, "NHK E");
    assert!(manager.sessions_snapshot().is_empty());
    manager.shutdown().await;
}

// ---------------------------------------------------------------------------
// Persistent service cache (SPEC §8.2)
// ---------------------------------------------------------------------------

/// A fixture whose GR tuner streams a complete multiplex on channel 27.
fn cacheable_fixture() -> Fixture {
    let fixture = Fixture::new(&tuners("true", "true"), "");
    let ts = fixture.write_ts("mux.ts", &core_multiplex(SERVICES_27, true, true));
    std::fs::write(
        fixture.path.join("tuners.yml"),
        tuners(&streaming_command(&ts), "sh -c \"exit 1\""),
    )
    .expect("rewrite tuners.yml");
    std::fs::write(fixture.path.join("channels.yml"), GOOD_CHANNEL).expect("write channels.yml");
    fixture
}

async fn run_startup(fixture: &Fixture, manager: SessionManager) {
    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(startup_scan(
        manager.clone(),
        fixture.config(),
        fixture.path.clone(),
        shutdown_rx,
    ));
    tokio::time::timeout(Duration::from_secs(20), task)
        .await
        .expect("startup scan finished")
        .expect("startup scan task");
}

#[tokio::test]
async fn startup_scan_persists_the_cache_and_a_restart_restores_it() {
    let fixture = cacheable_fixture();
    let manager = fixture.manager();
    run_startup(&fixture, manager.clone()).await;

    let data = std::fs::read_to_string(fixture.path.join("services.json")).expect("cache");
    let value: serde_json::Value = serde_json::from_str(&data).expect("valid JSON");
    assert_eq!(value["version"], 1);
    assert_eq!(
        value["fingerprint"],
        service_fingerprint(&fixture.config().channels)
    );
    assert!(
        value["generated_at"]
            .as_str()
            .expect("generated_at")
            .ends_with('Z'),
        "{value}"
    );
    assert_eq!(value["services"].as_array().expect("services").len(), 2);
    assert!(!fixture.path.join("services.json.tmp").exists());

    let cache = read_service_cache(&fixture.path)
        .expect("read")
        .expect("present");
    assert_eq!(cache.version, 1);
    assert!(!cache.partial, "a complete pass writes partial = false");
    assert_eq!(value["partial"], false);
    assert_eq!(cache.services, manager.services().snapshot());

    // A restart only has the file: build the table from it, as `serve` does.
    let restored = load_service_cache(&fixture.path);
    assert_eq!(restored.snapshot(), manager.services().snapshot());
    assert_eq!(restored.list()[0].name, "NHK General");

    manager.shutdown().await;
}

#[tokio::test]
async fn a_valid_cache_skips_the_scan_without_spawning_a_tuner() {
    let fixture = cacheable_fixture();
    let manager = fixture.manager();
    run_startup(&fixture, manager.clone()).await;
    manager.shutdown().await;

    // Every command would leave a marker if it were spawned. The cache matches
    // the unchanged channels.yml, so startup must not touch a tuner at all.
    let marker = fixture.path.join("spawned");
    let command = format!("sh -c \"touch {}; exec /nonexistent/x\"", marker.display());
    std::fs::write(fixture.path.join("tuners.yml"), tuners(&command, &command))
        .expect("rewrite tuners.yml");

    // A fresh, empty table: startup_scan itself restores the cache.
    let manager = fixture.manager();
    run_startup(&fixture, manager.clone()).await;

    assert!(!marker.exists(), "a valid cache must not spawn a tuner");
    assert_eq!(
        manager.services().list().len(),
        2,
        "the cached services are restored"
    );
    manager.shutdown().await;
}

#[tokio::test]
async fn an_empty_cache_with_a_matching_fingerprint_is_valid() {
    let fixture = cacheable_fixture();
    let config = fixture.config();
    let fingerprint = service_fingerprint(&config.channels);
    write_service_cache(&fixture.path, &fingerprint, &ServiceTable::new()).expect("write cache");

    let marker = fixture.path.join("spawned");
    let command = format!("sh -c \"touch {}; sleep 30\"", marker.display());
    std::fs::write(fixture.path.join("tuners.yml"), tuners(&command, &command))
        .expect("rewrite tuners.yml");

    let manager = fixture.manager();
    run_startup(&fixture, manager.clone()).await;
    assert!(
        !marker.exists(),
        "an empty service list is a valid cache, not a reason to scan"
    );
    assert!(manager.services().is_empty());
    manager.shutdown().await;
}

#[tokio::test]
async fn adding_a_channel_invalidates_the_cache_and_rescans() {
    let fixture = cacheable_fixture();
    let manager = fixture.manager();
    run_startup(&fixture, manager.clone()).await;
    manager.shutdown().await;

    let old = read_service_cache(&fixture.path)
        .expect("read")
        .expect("present");
    let old_fingerprint = old.fingerprint.clone();

    // A second channel plus a command that records every spawn. The same TS is
    // served for both channels, which keeps the fixture simple.
    let ts = fixture.path.join("mux.ts");
    let command = format!(
        "sh -c \"date +%s%N > {}/spawn_{{channel}}; cat {}; sleep 30\"",
        fixture.path.display(),
        ts.display()
    );
    std::fs::write(
        fixture.path.join("tuners.yml"),
        format!(
            "- name: good\n  types: [GR]\n  command: '{command}'\n\
             - name: second\n  types: [GR]\n  command: '{command}'\n"
        ),
    )
    .expect("rewrite tuners.yml");
    std::fs::write(
        fixture.path.join("channels.yml"),
        format!("{GOOD_CHANNEL}{SECOND_CHANNEL}"),
    )
    .expect("write channels.yml");

    let manager = fixture.manager();
    run_startup(&fixture, manager.clone()).await;

    assert!(
        fixture.path.join("spawn_27").exists(),
        "channel 27 was scanned"
    );
    assert!(
        fixture.path.join("spawn_28").exists(),
        "channel 28 was scanned"
    );

    let new = read_service_cache(&fixture.path)
        .expect("read")
        .expect("present");
    let expected = service_fingerprint(&fixture.config().channels);
    assert_eq!(new.fingerprint, expected);
    assert_ne!(new.fingerprint, old_fingerprint);
    assert!(
        new.generated_at != old.generated_at,
        "the rewritten cache has a new timestamp"
    );
    assert!(
        manager
            .services()
            .list()
            .iter()
            .any(|record| record.channel.as_ref() == Some(&("GR".to_owned(), "28".to_owned()))),
        "the new channel's services are cached"
    );
    manager.shutdown().await;
}

#[tokio::test]
async fn a_corrupt_cache_falls_back_to_a_scan_and_rewrites_it() {
    let fixture = cacheable_fixture();
    std::fs::write(
        fixture.path.join("services.json"),
        "{\"version\":1,\"fingerprint\":\"truncated",
    )
    .expect("write corrupt cache");

    let manager = fixture.manager();
    run_startup(&fixture, manager.clone()).await;

    let cache = read_service_cache(&fixture.path)
        .expect("the corrupt file was replaced")
        .expect("present");
    assert_eq!(cache.version, 1);
    assert_eq!(
        cache.fingerprint,
        service_fingerprint(&fixture.config().channels)
    );
    assert_eq!(cache.services.len(), 2);
    assert_eq!(manager.services().list().len(), 2);
    manager.shutdown().await;
}

#[tokio::test]
async fn a_wrong_version_cache_falls_back_to_a_scan_and_rewrites_it() {
    let fixture = cacheable_fixture();
    std::fs::write(
        fixture.path.join("services.json"),
        "{\"version\":99,\"fingerprint\":\"x\",\"generated_at\":\"x\",\"services\":[]}",
    )
    .expect("write old cache");

    let manager = fixture.manager();
    run_startup(&fixture, manager.clone()).await;

    let cache = read_service_cache(&fixture.path)
        .expect("read")
        .expect("present");
    assert_eq!(cache.version, 1, "the scan rewrites the supported version");
    assert_eq!(cache.services.len(), 2);
    manager.shutdown().await;
}

#[tokio::test]
async fn a_pass_with_a_busy_channel_writes_a_partial_cache() {
    // Two GR tuners and two channels, with one tuner held by a viewer: one
    // channel is scanned and the other is Busy, so the first pass writes a
    // partial cache while the retry is pending.
    let fixture = Fixture::new(&tuners("true", "true"), "");
    let ts = fixture.write_ts("mux.ts", &core_multiplex(SERVICES_27, true, true));
    let command = streaming_command(&ts);
    std::fs::write(
        fixture.path.join("tuners.yml"),
        format!(
            "- name: a\n  types: [GR]\n  command: '{command}'\n\
             - name: b\n  types: [GR]\n  command: '{command}'\n"
        ),
    )
    .expect("rewrite tuners.yml");
    std::fs::write(
        fixture.path.join("channels.yml"),
        format!("{GOOD_CHANNEL}{SECOND_CHANNEL}"),
    )
    .expect("write channels.yml");

    let manager = fixture.manager();
    // A viewer holds one tuner, so the scan cannot get both channels.
    let viewer = manager
        .acquire("GR", "99", TunerUser::new("viewer", 0), None, true)
        .await
        .expect("the viewer must hold a tuner");

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(startup_scan(
        manager.clone(),
        fixture.config(),
        fixture.path.clone(),
        shutdown_rx,
    ));

    // The first pass writes the partial cache while the retry is still pending
    // (it then sleeps for the 30 s backoff, so wait for the file).
    let cache_path = fixture.path.join("services.json");
    let deadline = Instant::now() + Duration::from_secs(15);
    while !cache_path.exists() {
        assert!(
            Instant::now() < deadline,
            "the partial cache was not written: sessions={:?}",
            manager.sessions_snapshot()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let cache = read_service_cache(&fixture.path)
        .expect("read")
        .expect("present");
    assert!(cache.partial, "a pass with a pending retry is partial");
    assert_eq!(cache.services.len(), 2, "one channel was cached");
    let cached_channels: Vec<&(String, String)> = cache
        .services
        .iter()
        .filter_map(|record| record.channel.as_ref())
        .collect();
    assert!(
        cached_channels
            .iter()
            .all(|(_, channel)| channel == &cached_channels[0].1),
        "the partial cache holds only the successful channel: {cached_channels:?}"
    );

    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the startup scan stopped")
        .expect("startup scan task");
    drop(viewer);
    manager.shutdown().await;
}

#[tokio::test]
async fn a_partial_cache_is_restored_but_the_scan_continues() {
    let fixture = cacheable_fixture();
    let fingerprint = service_fingerprint(&fixture.config().channels);
    write_service_cache_with_partial(&fixture.path, &fingerprint, &ServiceTable::new(), true)
        .expect("write partial cache");

    // A marker in the tuner command: the partial cache must not skip the scan.
    // The same command streams the saved multiplex so the scan succeeds.
    let marker = fixture.path.join("spawned");
    let ts = fixture.path.join("mux.ts");
    let command = format!(
        "sh -c \"touch {}; cat {}; sleep 30\"",
        marker.display(),
        ts.display()
    );
    std::fs::write(fixture.path.join("tuners.yml"), tuners(&command, &command))
        .expect("rewrite tuners.yml");

    let manager = fixture.manager();
    // A record already in the table (a concurrent manual re-scan, or the
    // preload) must survive the partial restore: it is merged, not wiped.
    let mut existing = ServiceRecord::new(NETWORK_ID, TSID, 0x0500, 0x01, "Kept");
    existing.channel = Some(("GR".to_string(), "27".to_string()));
    manager.services().upsert(existing);

    run_startup(&fixture, manager.clone()).await;

    assert!(marker.exists(), "a partial cache must not skip the scan");
    assert!(
        manager
            .services()
            .list()
            .iter()
            .any(|record| record.name == "Kept"),
        "the partial restore must merge, not clear, the in-memory table"
    );
    assert_eq!(manager.services().list().len(), 3);
    let cache = read_service_cache(&fixture.path)
        .expect("read")
        .expect("present");
    assert!(
        !cache.partial,
        "a scan that finishes without retries writes partial = false"
    );
    manager.shutdown().await;
}

#[tokio::test]
async fn a_finished_retry_clears_the_partial_flag_even_without_new_services() {
    // Pass 1: one channel is scanned and the other is Busy (a viewer holds one
    // tuner), so the cache is written with partial: true. Pass 2: the viewer
    // is gone and the tuner now streams no SI (a flag file), so the table does
    // not change. The completed scan must still rewrite the cache with
    // partial: false, or every boot would rescan.
    let fixture = Fixture::new(&tuners("true", "true"), "");
    std::fs::write(
        fixture.path.join("server.yml"),
        "addr: \":0\"\nidle_timeout_secs: 1\ntuner_readiness_timeout_secs: 1\nscan_channel_timeout_secs: 2\n",
    )
    .expect("write server.yml");
    let ts = fixture.write_ts("mux.ts", &core_multiplex(SERVICES_27, true, true));
    // Pass 2's tuner exits before any data (a TunerFailed channel, which is
    // not retried and produces no services) once the flag file exists.
    let flag = fixture.path.join("broken-now");
    let command = format!(
        "sh -c \"if [ -e {flag} ]; then exit 1; fi; cat {ts}; sleep 30\"",
        flag = flag.display(),
        ts = ts.display()
    );
    std::fs::write(
        fixture.path.join("tuners.yml"),
        format!(
            "- name: a\n  types: [GR]\n  command: '{command}'\n\
             - name: b\n  types: [GR]\n  command: '{command}'\n"
        ),
    )
    .expect("rewrite tuners.yml");
    std::fs::write(
        fixture.path.join("channels.yml"),
        format!("{GOOD_CHANNEL}{SECOND_CHANNEL}"),
    )
    .expect("write channels.yml");

    let manager = fixture.manager();
    // A viewer holds the second tuner, so in pass 1 one channel is scanned and
    // the other is Busy.
    let viewer = manager
        .acquire(
            "GR",
            "99",
            TunerUser::new("viewer", 0),
            Some("b".to_string()),
            true,
        )
        .await
        .expect("the viewer must hold the tuner");

    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(startup_scan_with(
        manager.clone(),
        fixture.config(),
        fixture.path.clone(),
        shutdown_rx,
        |_| Duration::from_millis(300),
    ));

    // Wait for pass 1 to write the partial cache, then make the tuner fail and
    // release the viewer for pass 2.
    let deadline = Instant::now() + Duration::from_secs(20);
    let services = loop {
        if let Ok(Some(cache)) = read_service_cache(&fixture.path) {
            if cache.partial {
                break cache.services;
            }
        }
        assert!(
            Instant::now() < deadline,
            "the partial cache was not written: sessions={:?}",
            manager.sessions_snapshot()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert!(!services.is_empty(), "pass 1 cached its services");
    std::fs::write(&flag, b"").expect("make the tuner fail on pass 2");
    drop(viewer);

    tokio::time::timeout(Duration::from_secs(30), task)
        .await
        .expect("the scan finished")
        .expect("startup scan task");

    let cache = read_service_cache(&fixture.path)
        .expect("read")
        .expect("present");
    assert_eq!(
        cache.services, services,
        "pass 2 produced no new services, so the table did not change"
    );
    assert!(
        !cache.partial,
        "a scan with no retries left clears partial even without new services"
    );
    manager.shutdown().await;
}

#[tokio::test]
async fn the_startup_scan_gives_up_after_the_retry_limit_and_keeps_a_partial_cache() {
    let fixture = cacheable_fixture();
    let manager = fixture.manager();
    // The only GR tuner is held by a viewer, so every pass is Busy.
    let viewer = manager
        .acquire(
            "GR",
            "99",
            TunerUser::new("viewer", 0),
            Some("good".to_string()),
            true,
        )
        .await
        .expect("the viewer must hold the tuner");

    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(startup_scan_with(
        manager.clone(),
        fixture.config(),
        fixture.path.clone(),
        shutdown_rx,
        |_| Duration::ZERO,
    ));
    tokio::time::timeout(Duration::from_secs(20), task)
        .await
        .expect("the scan gave up instead of retrying forever")
        .expect("startup scan task");

    let cache = read_service_cache(&fixture.path)
        .expect("read")
        .expect("present");
    assert!(cache.partial, "giving up leaves a partial cache");
    assert!(cache.services.is_empty());

    drop(viewer);
    manager.shutdown().await;
}

#[test]
fn the_giving_up_message_points_at_a_manual_rescan() {
    let message = unituner::scan::GIVING_UP_MESSAGE;
    assert!(message.contains("startup scan giving up"), "{message}");
    assert!(
        message.contains("POST /webui/api/services/scan"),
        "the give-up log must point at the manual Re-scan: {message}"
    );
}

/// Ten services already in a `partial: false` cache, belonging to a channel
/// list this fixture's cache is compared against.
fn cached_services(count: u16) -> Vec<ServiceRecord> {
    (0..count)
        .map(|index| {
            let mut record = ServiceRecord::new(NETWORK_ID, TSID, 0x0600 + index, 0x01, "Cached");
            record.channel = Some(("GR".to_string(), "99".to_string()));
            record
        })
        .collect()
}

/// A two-channel / two-GR-tuner fixture whose `services.json` already holds
/// `cached` services as a `partial: true` snapshot (the only kind of cache a
/// startup scan compares itself against: a `partial: false` one skips the scan
/// entirely). One tuner is left held by a viewer, so a pass reaches exactly
/// one channel: the scan produces a partial snapshot that is far smaller than
/// the cache on disk.
struct GuardedFixture {
    fixture: Fixture,
    manager: SessionManager,
    existing: Vec<ServiceRecord>,
    viewer: unituner::session::Subscription,
}

impl GuardedFixture {
    async fn new(cached: u16) -> Self {
        let fixture = Fixture::new(&tuners("true", "true"), "");
        let ts = fixture.write_ts("mux.ts", &core_multiplex(SERVICES_27, true, true));
        let command = streaming_command(&ts);
        std::fs::write(
            fixture.path.join("tuners.yml"),
            format!(
                "- name: a\n  types: [GR]\n  command: '{command}'\n\
                 - name: b\n  types: [GR]\n  command: '{command}'\n"
            ),
        )
        .expect("rewrite tuners.yml");
        std::fs::write(
            fixture.path.join("channels.yml"),
            format!("{GOOD_CHANNEL}{SECOND_CHANNEL}"),
        )
        .expect("write channels.yml");

        // The pre-existing cache is partial: `partial: false` would make the
        // scan a no-op and the guard would never be reached.
        let existing = cached_services(cached);
        let table = ServiceTable::new();
        for record in &existing {
            table.upsert(record.clone());
        }
        let fingerprint = service_fingerprint(&fixture.config().channels);
        write_service_cache_with_partial(&fixture.path, &fingerprint, &table, true)
            .expect("write the existing partial cache");

        let manager = fixture.manager();
        // The viewer must hold its tuner on the manager the scan uses.
        let viewer = manager
            .acquire("GR", "99", TunerUser::new("viewer", 0), None, true)
            .await
            .expect("the viewer must hold a tuner");
        Self {
            fixture,
            manager,
            existing,
            viewer,
        }
    }
}

#[tokio::test]
async fn a_partial_result_does_not_overwrite_a_larger_existing_cache() {
    // Ten cached services, one reachable channel: the shrunken partial
    // snapshot (two services) must not replace the cache on disk.
    let guarded = GuardedFixture::new(10).await;
    let fixture = &guarded.fixture;
    let capture = CapturedWarnings::default();
    let _guard = tracing::subscriber::set_default(capture.subscriber());

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(startup_scan(
        guarded.manager.clone(),
        fixture.config(),
        fixture.path.clone(),
        shutdown_rx,
    ));
    // The first pass reaches one channel, tries to write the shrunken partial
    // cache and then sleeps for the backoff.
    tokio::time::sleep(Duration::from_millis(500)).await;

    let cache = read_service_cache(&fixture.path)
        .expect("read")
        .expect("present");
    assert_eq!(
        cache.services, guarded.existing,
        "a partial result that is far smaller must not overwrite the existing cache"
    );
    assert!(cache.partial, "the kept cache is the previous partial one");
    let messages = capture.messages();
    assert!(
        messages.iter().any(|message| message
            .contains("partial result is far smaller than the existing service cache")),
        "the refused write must be reported: {messages:?}"
    );

    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the startup scan stopped")
        .expect("startup scan task");
    drop(guarded.viewer);
    guarded.manager.shutdown().await;
}

#[tokio::test]
async fn a_partial_result_is_still_written_on_a_first_boot() {
    // No cache at all: the partial snapshot of the one reachable channel is
    // still written, so the next boot starts from something.
    let fixture = Fixture::new(&tuners("true", "true"), "");
    let ts = fixture.write_ts("mux.ts", &core_multiplex(SERVICES_27, true, true));
    let command = streaming_command(&ts);
    std::fs::write(
        fixture.path.join("tuners.yml"),
        format!(
            "- name: a\n  types: [GR]\n  command: '{command}'\n\
             - name: b\n  types: [GR]\n  command: '{command}'\n"
        ),
    )
    .expect("rewrite tuners.yml");
    std::fs::write(
        fixture.path.join("channels.yml"),
        format!("{GOOD_CHANNEL}{SECOND_CHANNEL}"),
    )
    .expect("write channels.yml");

    let manager = fixture.manager();
    // One of the two GR tuners is held, so the first pass writes a partial
    // cache while the other channel waits for its retry.
    let viewer = manager
        .acquire("GR", "99", TunerUser::new("viewer", 0), None, true)
        .await
        .expect("the viewer must hold a tuner");

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(startup_scan(
        manager.clone(),
        fixture.config(),
        fixture.path.clone(),
        shutdown_rx,
    ));

    let cache_path = fixture.path.join("services.json");
    let deadline = Instant::now() + Duration::from_secs(15);
    while !cache_path.exists() {
        assert!(
            Instant::now() < deadline,
            "a first boot must still write its partial cache"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let cache = read_service_cache(&fixture.path)
        .expect("read")
        .expect("present");
    assert!(cache.partial, "the snapshot is partial");
    assert_eq!(cache.services.len(), 2, "one channel was cached");

    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the startup scan stopped")
        .expect("startup scan task");
    drop(viewer);
    manager.shutdown().await;
}

#[tokio::test]
async fn giving_up_keeps_the_existing_cache() {
    // Both tuners are held, so every pass is Busy and the scan really gives
    // up; the cache on disk holds ten services and must not be shrunk.
    let guarded = GuardedFixture::new(10).await;
    let fixture = &guarded.fixture;
    let second = guarded
        .manager
        .acquire("GR", "98", TunerUser::new("viewer2", 0), None, true)
        .await
        .expect("the second viewer must hold the other tuner");
    let capture = CapturedWarnings::default();
    let _guard = tracing::subscriber::set_default(capture.subscriber());

    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(startup_scan_with(
        guarded.manager.clone(),
        fixture.config(),
        fixture.path.clone(),
        shutdown_rx,
        |_| Duration::ZERO,
    ));
    tokio::time::timeout(Duration::from_secs(20), task)
        .await
        .expect("the scan gave up instead of retrying forever")
        .expect("startup scan task");

    let cache = read_service_cache(&fixture.path)
        .expect("read")
        .expect("present");
    assert_eq!(
        cache.services, guarded.existing,
        "giving up must keep the existing cache instead of writing a shrunken one"
    );
    assert!(cache.partial, "the kept cache is the previous partial one");
    let messages = capture.messages();
    assert!(
        messages
            .iter()
            .filter(|message| message.contains("service cache"))
            .count()
            <= 2,
        "the guard must not warn on every backoff pass: {messages:?}"
    );

    drop(second);
    drop(guarded.viewer);
    guarded.manager.shutdown().await;
}
