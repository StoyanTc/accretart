//! A log kept in files: segment files, a CRC on every record, and tolerance for a torn last write.
//!
//! Layout. One directory holds every segment of every run and every worker:
//!
//! ```text
//! 00000001-w000-000000.log      run 1, worker 0, first segment
//! 00000001-w000-000001.log      run 1, worker 0, after the first segment filled up
//! 00000001-w001-000000.log
//! 00000002-w000-000000.log      run 2 (the next start of the program) never touches run 1's files
//! ```
//!
//! A segment starts with a header (magic, format version, the schema descriptor) and then holds
//! frames: `length u32`, `crc32 u32`, then the record bytes. A crash can leave the last frame of a
//! segment half written; replay recognises that and stops at the damage instead of failing.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use accreta::Schema;

use super::codec::crc32;
use super::{LogWriter, Persistence, PersistenceError, ReplayReport};

const MAGIC: &[u8; 13] = b"accretart-log";
const FORMAT: u16 = 1;
/// Magic, format version and the descriptor's length.
const HEADER_PREFIX: usize = MAGIC.len() + 2 + 8;
const MAX_RECORD_BYTES: usize = 256 * 1024 * 1024;
const DEFAULT_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

/// When a [`FileLog`] writer forces its data to disk.
///
/// Whatever the policy, [`Runtime::flush`](crate::Runtime::flush) and shutdown always sync.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SyncPolicy {
    /// Only on flush, shutdown and when a segment is closed. Fastest; after a crash you can lose
    /// everything since the last flush.
    #[default]
    OnFlush,
    /// Also when this long has passed since the last sync, checked as records are appended. After
    /// a crash you lose at most about this much, plus any quiet period before the next append.
    Interval(Duration),
    /// After every record. Slowest; after a crash you lose at most the record being written.
    EveryRecord,
}

#[derive(Debug, Clone)]
struct Segment {
    path: PathBuf,
    run: u32,
    worker: u32,
    seq: u32,
}

fn segment_name(run: u32, worker: u32, seq: u32) -> String {
    format!("{run:08}-w{worker:03}-{seq:06}.log")
}

fn parse_segment_name(name: &str) -> Option<(u32, u32, u32)> {
    let mut parts = name.strip_suffix(".log")?.split('-');
    let run = parts.next()?.parse().ok()?;
    let worker = parts.next()?.strip_prefix('w')?.parse().ok()?;
    let seq = parts.next()?.parse().ok()?;
    parts.next().is_none().then_some((run, worker, seq))
}

fn header_for(schema: &Schema) -> Vec<u8> {
    let descriptor = schema.descriptor();
    let mut header = Vec::with_capacity(MAGIC.len() + 2 + 8 + descriptor.len());
    header.extend_from_slice(MAGIC);
    header.extend_from_slice(&FORMAT.to_le_bytes());
    header.extend_from_slice(&(descriptor.len() as u64).to_le_bytes());
    header.extend_from_slice(descriptor);
    header
}

/// A [`Persistence`] backend that stores the log in a directory.
///
/// ```no_run
/// use accretart::{FileLog, Runtime, SyncPolicy};
/// # fn demo(schema: accreta::Schema) -> Result<(), Box<dyn std::error::Error>> {
/// let log = FileLog::new("data/accretart")?.sync_policy(SyncPolicy::Interval(
///     std::time::Duration::from_secs(1),
/// ));
/// let runtime = Runtime::builder(schema).persistence(log).build()?;
/// # Ok(()) }
/// ```
///
/// Creating a `FileLog` only looks at the directory. It never modifies existing files: each start
/// of the program writes new segments under a new run number, and replay reads the older ones.
/// Nothing is ever deleted, so the directory grows with the input. See `docs/persistence.md`.
#[derive(Debug)]
pub struct FileLog {
    dir: PathBuf,
    run: u32,
    recovered: Vec<Segment>,
    segment_bytes: u64,
    sync: SyncPolicy,
}

impl FileLog {
    /// Use `dir`, creating it if needed, and note the segments already in it for replay.
    pub fn new(dir: impl Into<PathBuf>) -> Result<Self, PersistenceError> {
        let dir = dir.into();
        fs::create_dir_all(&dir)?;
        let mut recovered = Vec::new();
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some((run, worker, seq)) = name.to_str().and_then(parse_segment_name) else {
                continue;
            };
            recovered.push(Segment {
                path: entry.path(),
                run,
                worker,
                seq,
            });
        }
        recovered.sort_by_key(|s| (s.run, s.worker, s.seq));
        let run = recovered.iter().map(|s| s.run).max().map_or(1, |r| r + 1);
        Ok(Self {
            dir,
            run,
            recovered,
            segment_bytes: DEFAULT_SEGMENT_BYTES,
            sync: SyncPolicy::default(),
        })
    }

    /// Start a new segment once the current one reaches this size. Default 64 MiB.
    pub fn segment_bytes(mut self, bytes: u64) -> Self {
        self.segment_bytes = bytes.max(1);
        self
    }

    /// When writers force data to disk. Default [`SyncPolicy::OnFlush`].
    pub fn sync_policy(mut self, policy: SyncPolicy) -> Self {
        self.sync = policy;
        self
    }

    /// The directory the log lives in.
    pub fn dir(&self) -> &Path {
        &self.dir
    }
}

struct FileWriter {
    dir: PathBuf,
    run: u32,
    worker: u32,
    seq: u32,
    header: Vec<u8>,
    file: Option<BufWriter<File>>,
    written: u64,
    segment_bytes: u64,
    policy: SyncPolicy,
    last_sync: Instant,
    dirty: bool,
}

impl FileWriter {
    /// Segments are created on the first append, so a worker that never receives data leaves no
    /// empty file behind. `create_new` refuses to touch a file that already exists.
    fn open_segment(&mut self) -> Result<(), PersistenceError> {
        let path = self.dir.join(segment_name(self.run, self.worker, self.seq));
        let file = OpenOptions::new().write(true).create_new(true).open(path)?;
        let mut writer = BufWriter::new(file);
        writer.write_all(&self.header)?;
        self.written = self.header.len() as u64;
        self.file = Some(writer);
        Ok(())
    }
}

impl LogWriter for FileWriter {
    fn append(&mut self, record: &[u8]) -> Result<(), PersistenceError> {
        if record.len() > MAX_RECORD_BYTES {
            return Err(PersistenceError::Other("record too large".into()));
        }
        if self.file.is_none() {
            self.open_segment()?;
        }
        let Some(file) = self.file.as_mut() else {
            return Err(PersistenceError::Other("no open segment".into()));
        };
        file.write_all(&(record.len() as u32).to_le_bytes())?;
        file.write_all(&crc32(record).to_le_bytes())?;
        file.write_all(record)?;
        self.written += 8 + record.len() as u64;
        self.dirty = true;

        if self.written >= self.segment_bytes {
            self.sync()?;
            self.file = None;
            self.seq += 1;
            return Ok(());
        }
        match self.policy {
            SyncPolicy::OnFlush => Ok(()),
            SyncPolicy::EveryRecord => self.sync(),
            SyncPolicy::Interval(every) if self.last_sync.elapsed() >= every => self.sync(),
            SyncPolicy::Interval(_) => Ok(()),
        }
    }

    fn sync(&mut self) -> Result<(), PersistenceError> {
        if self.dirty
            && let Some(file) = self.file.as_mut()
        {
            file.flush()?;
            file.get_ref().sync_data()?;
        }
        self.dirty = false;
        self.last_sync = Instant::now();
        Ok(())
    }
}

impl Drop for FileWriter {
    fn drop(&mut self) {
        // Best effort. The runtime syncs explicitly and reports failures; this only covers a
        // writer that is dropped some other way.
        let _ = self.sync();
    }
}

enum Fill {
    Full,
    Partial,
    Eof,
}

fn read_full(reader: &mut impl Read, buf: &mut [u8]) -> io::Result<Fill> {
    let mut got = 0;
    while got < buf.len() {
        match reader.read(&mut buf[got..]) {
            Ok(0) => break,
            Ok(n) => got += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(if got == buf.len() {
        Fill::Full
    } else if got == 0 {
        Fill::Eof
    } else {
        Fill::Partial
    })
}

/// Damage in the final segment of a worker's run is a torn write and is tolerated. Damage anywhere
/// else means the log cannot be trusted.
fn damaged(
    segment: &Segment,
    offset: u64,
    last_in_stream: bool,
    report: &mut ReplayReport,
    what: &str,
) -> Result<(), PersistenceError> {
    if last_in_stream {
        report.torn_tails += 1;
        Ok(())
    } else {
        Err(PersistenceError::Corrupt(format!(
            "{}: {what} at byte {offset}",
            segment.path.display()
        )))
    }
}

fn replay_segment(
    segment: &Segment,
    expected_header: &[u8],
    last_in_stream: bool,
    visit: &mut dyn FnMut(&[u8]) -> Result<(), PersistenceError>,
    report: &mut ReplayReport,
) -> Result<(), PersistenceError> {
    let mut file = BufReader::new(File::open(&segment.path)?);

    // The fixed part of the header says how long the rest is, so read it first. Reading the length
    // the *runtime's* schema would have could run past a shorter header written for another
    // schema and mistake that for a torn write.
    let mut prefix = [0u8; HEADER_PREFIX];
    if !matches!(read_full(&mut file, &mut prefix)?, Fill::Full) {
        return damaged(segment, 0, last_in_stream, report, "incomplete header");
    }
    if &prefix[..MAGIC.len()] != MAGIC {
        return Err(PersistenceError::Corrupt(format!(
            "{}: not an accretart log",
            segment.path.display()
        )));
    }
    let format = u16::from_le_bytes([prefix[MAGIC.len()], prefix[MAGIC.len() + 1]]);
    if format != FORMAT {
        return Err(PersistenceError::UnsupportedFormat(format));
    }
    // Same magic, format and descriptor length as ours, or it is another schema.
    if prefix[..] != expected_header[..HEADER_PREFIX] {
        return Err(PersistenceError::SchemaMismatch);
    }
    let mut descriptor = vec![0u8; expected_header.len() - HEADER_PREFIX];
    if !matches!(read_full(&mut file, &mut descriptor)?, Fill::Full) {
        return damaged(
            segment,
            HEADER_PREFIX as u64,
            last_in_stream,
            report,
            "incomplete header",
        );
    }
    if descriptor[..] != expected_header[HEADER_PREFIX..] {
        return Err(PersistenceError::SchemaMismatch);
    }

    let mut offset = expected_header.len() as u64;
    loop {
        let mut frame = [0u8; 8];
        match read_full(&mut file, &mut frame)? {
            Fill::Eof => return Ok(()),
            Fill::Partial => {
                return damaged(segment, offset, last_in_stream, report, "incomplete frame");
            }
            Fill::Full => {}
        }
        let len = u32::from_le_bytes([frame[0], frame[1], frame[2], frame[3]]) as usize;
        let crc = u32::from_le_bytes([frame[4], frame[5], frame[6], frame[7]]);
        if len > MAX_RECORD_BYTES {
            return damaged(
                segment,
                offset,
                last_in_stream,
                report,
                "implausible length",
            );
        }
        let mut payload = vec![0u8; len];
        if !matches!(read_full(&mut file, &mut payload)?, Fill::Full) {
            return damaged(segment, offset, last_in_stream, report, "incomplete record");
        }
        if crc32(&payload) != crc {
            return damaged(segment, offset, last_in_stream, report, "checksum mismatch");
        }
        visit(&payload)?;
        report.records += 1;
        offset += 8 + len as u64;
    }
}

impl Persistence for FileLog {
    fn open_writer(
        &self,
        worker: usize,
        schema: &Schema,
    ) -> Result<Box<dyn LogWriter>, PersistenceError> {
        let worker = u32::try_from(worker)
            .map_err(|_| PersistenceError::Other("worker index out of range".into()))?;
        Ok(Box::new(FileWriter {
            dir: self.dir.clone(),
            run: self.run,
            worker,
            seq: 0,
            header: header_for(schema),
            file: None,
            written: 0,
            segment_bytes: self.segment_bytes,
            policy: self.sync,
            last_sync: Instant::now(),
            dirty: false,
        }))
    }

    fn replay(
        &self,
        schema: &Schema,
        visit: &mut dyn FnMut(&[u8]) -> Result<(), PersistenceError>,
    ) -> Result<ReplayReport, PersistenceError> {
        let expected_header = header_for(schema);
        let mut report = ReplayReport::default();
        for (i, segment) in self.recovered.iter().enumerate() {
            let last_in_stream = self
                .recovered
                .get(i + 1)
                .is_none_or(|next| (next.run, next.worker) != (segment.run, segment.worker));
            replay_segment(
                segment,
                &expected_header,
                last_in_stream,
                visit,
                &mut report,
            )?;
        }
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use accreta::aggregates::Sum;

    use super::*;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            static COUNTER: AtomicU32 = AtomicU32::new(0);
            let dir = std::env::temp_dir().join(format!(
                "accretart-unit-{}-{}",
                std::process::id(),
                COUNTER.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = fs::remove_dir_all(&dir);
            Self(dir)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn schema(extra_measure: bool) -> Schema {
        let mut builder = Schema::builder();
        builder
            .dimension("host")
            .measure("value")
            .with::<Sum<f64>>();
        if extra_measure {
            builder.measure("other").with::<Sum<f64>>();
        }
        builder.build().unwrap()
    }

    fn replay_all(
        log: &FileLog,
        schema: &Schema,
    ) -> Result<(Vec<Vec<u8>>, ReplayReport), PersistenceError> {
        let mut seen = Vec::new();
        let report = log.replay(schema, &mut |r| {
            seen.push(r.to_vec());
            Ok(())
        })?;
        Ok((seen, report))
    }

    fn write(log: &FileLog, schema: &Schema, worker: usize, records: &[&[u8]]) {
        let mut writer = log.open_writer(worker, schema).unwrap();
        for r in records {
            writer.append(r).unwrap();
        }
        writer.sync().unwrap();
    }

    #[test]
    fn records_come_back_in_order_across_runs_and_segments() {
        let dir = TempDir::new();
        let schema = schema(false);
        let first = FileLog::new(&dir.0).unwrap().segment_bytes(100);
        let a: Vec<Vec<u8>> = (0..10u8).map(|i| vec![i; 30]).collect();
        let refs: Vec<&[u8]> = a.iter().map(Vec::as_slice).collect();
        write(&first, &schema, 0, &refs);
        write(&first, &schema, 1, &[b"other-worker"]);

        let second = FileLog::new(&dir.0).unwrap();
        let (seen, report) = replay_all(&second, &schema).unwrap();
        assert_eq!(report.records, 11);
        assert_eq!(report.torn_tails, 0);
        // Worker 0's records are in order, worker 1's follows.
        assert_eq!(&seen[..10], a.as_slice());
        assert_eq!(seen[10], b"other-worker");
        let segments = fs::read_dir(&dir.0).unwrap().count();
        assert!(segments > 3, "expected several segments, found {segments}");

        // A third start sees run 1 and run 2 and numbers itself run 3.
        write(&second, &schema, 0, &[b"second-run"]);
        let third = FileLog::new(&dir.0).unwrap();
        let (seen, _) = replay_all(&third, &schema).unwrap();
        assert_eq!(seen.len(), 12);
        assert_eq!(seen.last().unwrap().as_slice(), b"second-run");
    }

    #[test]
    fn a_torn_final_write_is_ignored_and_counted() {
        let dir = TempDir::new();
        let schema = schema(false);
        let log = FileLog::new(&dir.0).unwrap();
        write(&log, &schema, 0, &[b"one", b"two", b"three"]);

        let segment = dir.0.join(segment_name(1, 0, 0));
        let len = fs::metadata(&segment).unwrap().len();
        OpenOptions::new()
            .write(true)
            .open(&segment)
            .unwrap()
            .set_len(len - 2)
            .unwrap();

        let (seen, report) = replay_all(&FileLog::new(&dir.0).unwrap(), &schema).unwrap();
        assert_eq!(seen, vec![b"one".to_vec(), b"two".to_vec()]);
        assert_eq!(report.torn_tails, 1);
    }

    #[test]
    fn damage_before_the_last_segment_is_an_error() {
        let dir = TempDir::new();
        let schema = schema(false);
        let log = FileLog::new(&dir.0).unwrap().segment_bytes(80);
        let records: Vec<Vec<u8>> = (0..6u8).map(|i| vec![i; 40]).collect();
        let refs: Vec<&[u8]> = records.iter().map(Vec::as_slice).collect();
        write(&log, &schema, 0, &refs);

        // Flip a byte inside the first segment's payload.
        let first = dir.0.join(segment_name(1, 0, 0));
        let mut bytes = fs::read(&first).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
        fs::write(&first, bytes).unwrap();

        let result = replay_all(&FileLog::new(&dir.0).unwrap(), &schema);
        assert!(
            matches!(result, Err(PersistenceError::Corrupt(_))),
            "{result:?}"
        );
    }

    #[test]
    fn a_log_written_for_another_schema_is_refused() {
        let dir = TempDir::new();
        let log = FileLog::new(&dir.0).unwrap();
        write(&log, &schema(false), 0, &[b"x"]);
        let result = replay_all(&FileLog::new(&dir.0).unwrap(), &schema(true));
        assert!(matches!(result, Err(PersistenceError::SchemaMismatch)));
    }

    #[test]
    fn names_that_are_not_segments_are_ignored() {
        let dir = TempDir::new();
        fs::create_dir_all(&dir.0).unwrap();
        fs::write(dir.0.join("notes.txt"), b"hello").unwrap();
        fs::write(dir.0.join("1-2.log"), b"hello").unwrap();
        let log = FileLog::new(&dir.0).unwrap();
        assert!(log.recovered.is_empty());
        assert_eq!(
            parse_segment_name("00000003-w012-000004.log"),
            Some((3, 12, 4))
        );
        assert_eq!(parse_segment_name("00000003-w012-000004.log.tmp"), None);
    }
}
