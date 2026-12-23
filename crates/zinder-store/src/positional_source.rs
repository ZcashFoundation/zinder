//! Positional byte-source trait and byte-range descriptor for storage-neutral
//! settled segment readers.
//!
//! Keep this module free of storage-engine (`RocksDB`, SQL) imports so the same
//! segment decoders work identically over local files (`File` `pread`), in-memory
//! buffers (`Bytes`), asynchronous database slices (`PostgreSQL` `substring`),
//! and HTTP `Range` fetches.

use std::{
    collections::VecDeque,
    fs::File,
    io,
    num::NonZeroU64,
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};

use bytes::Bytes;
use parking_lot::Mutex;
pub use zinder_segments::ByteRange;

/// Maximum planned slab payload bytes verified synchronously on a non-waiting
/// resident read when the reader must re-verify payload digests on every read.
pub(crate) const MAX_RESIDENT_REVERIFY_PAYLOAD_BYTES: usize = 256 * 1024;

/// Whether a positional segment read may wait on storage I/O or must only
/// succeed from bytes already resident in memory or the page cache.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SegmentReadMode {
    /// Perform normal blocking positional reads, latching rows on failure.
    Waiting,
    /// Attempt non-waiting resident reads only; return `None` instead of
    /// waiting, opening files, or latching rows on any miss or error.
    ResidentOnly,
}

type DiscardScanPages<S> = fn(&S, u64, NonZeroU64);

#[cfg(target_os = "linux")]
fn discard_file_pages(source: &File, offset: u64, len: NonZeroU64) {
    #[cfg(test)]
    {
        use std::os::unix::fs::MetadataExt as _;
        tracing::trace!(
            target: "zinder::store",
            event = "settled_scan_discard_pages",
            inode = source.metadata().map_or(0, |meta| meta.ino()),
            offset,
            len = len.get()
        );
    }
    if let Err(error) = rustix::fs::fadvise(source, offset, Some(len), rustix::fs::Advice::DontNeed)
    {
        tracing::debug!(target: "zinder::store", %error, "could not discard settled segment scan pages");
    }
}

/// Carries incomplete consumed pages across scans of one immutable file.
pub(crate) struct TrackedScanPages<S> {
    discard: DiscardScanPages<S>,
    page_size: NonZeroU64,
    partial: Mutex<VecDeque<Range<u64>>>,
}

impl TrackedScanPages<File> {
    fn for_file(constrained: bool) -> Option<Box<Self>> {
        if !constrained {
            return None;
        }
        #[cfg(target_os = "linux")]
        {
            let page_size = NonZeroU64::new(u64::try_from(rustix::param::page_size()).ok()?)?;
            Some(Box::new(Self {
                discard: discard_file_pages,
                page_size,
                partial: Mutex::new(VecDeque::new()),
            }))
        }
        #[cfg(not(target_os = "linux"))]
        {
            None
        }
    }
}

impl<S> TrackedScanPages<S> {
    fn completed_pages(&self, mut consumed: Range<u64>) -> Option<Range<u64>> {
        let mut partial = self.partial.lock();
        while let Some(index) = partial
            .iter()
            .position(|old| old.start <= consumed.end && consumed.start <= old.end)
        {
            let old = partial.remove(index)?;
            consumed.start = consumed.start.min(old.start);
            consumed.end = consumed.end.max(old.end);
        }
        let page_size = self.page_size.get();
        let end = consumed.end - consumed.end % page_size;
        let start = consumed
            .start
            .checked_next_multiple_of(page_size)
            .filter(|start| *start < end);
        let Some(start) = start else {
            Self::remember(&mut partial, consumed);
            return None;
        };
        Self::remember(&mut partial, consumed.start..start);
        Self::remember(&mut partial, end..consumed.end);
        drop(partial);
        Some(start..end)
    }

    fn remember(partial: &mut VecDeque<Range<u64>>, extent: Range<u64>) {
        const MAX_PARTIAL_EXTENTS: usize = 16;
        if !extent.is_empty() {
            if partial.len() == MAX_PARTIAL_EXTENTS {
                // Forgetting a fragment leaves its page cached until reclaim or another scan.
                partial.pop_front();
            }
            partial.push_back(extent);
        }
    }
}

/// Collects consumed payload ranges before advising the kernel.
pub(crate) struct ScanDropBehind<'a, S> {
    source: &'a S,
    pages: &'a TrackedScanPages<S>,
    pending: Option<(u64, u64)>,
}

impl<'a, S> ScanDropBehind<'a, S> {
    pub(crate) const fn tracked(source: &'a S, pages: &'a TrackedScanPages<S>) -> Self {
        Self {
            source,
            pages,
            pending: None,
        }
    }

    pub(crate) fn consumed(&mut self, range: ByteRange) {
        const BATCH_BYTES: u64 = 1024 * 1024;
        let Some(end) = range.end() else {
            return;
        };
        if let Some((start, previous_end)) = self.pending
            && range.offset <= previous_end
            && end >= start
        {
            self.pending = Some((start.min(range.offset), previous_end.max(end)));
        } else {
            self.flush();
            self.pending = Some((range.offset, end));
        }
        if self
            .pending
            .is_some_and(|(start, end)| end - start >= BATCH_BYTES)
        {
            self.flush();
        }
    }

    fn flush(&mut self) {
        let Some((start, end)) = self.pending.take() else {
            return;
        };
        if let Some(extent) = self.pages.completed_pages(start..end)
            && let Some(len) = NonZeroU64::new(extent.end - extent.start)
        {
            (self.pages.discard)(self.source, extent.start, len);
        }
    }
}

impl<S> Drop for ScanDropBehind<'_, S> {
    fn drop(&mut self) {
        self.flush();
    }
}

/// Engine-neutral positional read interface for settled segment blobs.
pub trait PositionalByteSource: Send + Sync {
    /// Returns the total byte length of the segment artifact.
    ///
    /// # Errors
    ///
    /// Returns [`io::Error`] if the underlying metadata query fails.
    fn total_len(&self) -> io::Result<u64>;

    /// Reads exactly `buf.len()` bytes starting at `offset` without mutating any
    /// shared cursor.
    ///
    /// # Errors
    ///
    /// Returns [`io::ErrorKind::UnexpectedEof`] when fewer than `buf.len()`
    /// bytes exist at `offset`, or any underlying I/O failure.
    fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()>;

    /// Reads `len` bytes starting at `offset` into an owned buffer.
    ///
    /// # Errors
    ///
    /// Returns [`io::ErrorKind::UnexpectedEof`] when fewer than `len` bytes
    /// exist at `offset`, or any underlying I/O failure.
    fn read_vec_at(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let mut owned = vec![0_u8; len];
        self.read_exact_at(offset, &mut owned)?;
        Ok(owned)
    }

    /// Hints that `range` will be read soon, so the source can start fetching
    /// it while the caller waits on another read.
    ///
    /// The hint never fails and never changes what a later read returns.
    /// Sources that cannot fetch ahead ignore it.
    fn prefetch(&self, _range: ByteRange) {}

    /// Attempts to read `len` bytes starting at `offset` without waiting on
    /// disk I/O or blocking locks.
    ///
    /// Returns `None` when the source cannot guarantee a non-waiting read, the
    /// requested range is not resident, the read returns fewer than `len` bytes
    /// (including zero bytes), or an underlying call fails. Callers must treat
    /// `None` as "would wait" and fall back to a waiting read without marking
    /// the target rows invalid.
    fn try_read_resident_at(&self, _offset: u64, _len: usize) -> Option<Bytes> {
        None
    }
}

impl PositionalByteSource for File {
    fn total_len(&self) -> io::Result<u64> {
        Ok(self.metadata()?.len())
    }

    fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        read_exact_file_at(self, offset, buf)
    }

    fn read_vec_at(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        read_vec_file_at(self, offset, len)
    }

    fn prefetch(&self, range: ByteRange) {
        prefetch_file_range(self, range);
    }

    fn try_read_resident_at(&self, offset: u64, len: usize) -> Option<Bytes> {
        try_read_resident_file_at(self, offset, len, None)
    }
}

type TryReadResident<S> = fn(&S, u64, usize, &AtomicBool) -> Option<Bytes>;

fn try_read_resident_via_trait<S: PositionalByteSource>(
    source: &S,
    offset: u64,
    len: usize,
    _unsupported: &AtomicBool,
) -> Option<Bytes> {
    source.try_read_resident_at(offset, len)
}

#[cfg(target_os = "linux")]
fn try_read_resident_file_at_cached(
    file: &File,
    offset: u64,
    len: usize,
    unsupported: &AtomicBool,
) -> Option<Bytes> {
    try_read_resident_file_at(file, offset, len, Some(unsupported))
}

#[cfg(not(target_os = "linux"))]
const fn try_read_resident_file_at_cached(
    _file: &File,
    _offset: u64,
    _len: usize,
    _unsupported: &AtomicBool,
) -> Option<Bytes> {
    None
}

#[cfg(target_os = "linux")]
fn try_read_resident_file_at(
    file: &File,
    offset: u64,
    len: usize,
    unsupported: Option<&AtomicBool>,
) -> Option<Bytes> {
    if len == 0 || unsupported.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
        return None;
    }
    // `rustix` 1.1.6's `preadv2` only takes `&mut [IoSliceMut<'_>]` (not `Buffer<u8>`
    // like `pread`), and `std::io::BorrowedBuf` is unstable on Rust 1.100, so under
    // `unsafe_code = "forbid"` we must allocate an initialized buffer.
    let mut owned = vec![0_u8; len];
    let mut bufs = [io::IoSliceMut::new(&mut owned)];
    match rustix::io::retry_on_intr(|| {
        rustix::io::preadv2(file, &mut bufs, offset, rustix::io::ReadWriteFlags::NOWAIT)
    }) {
        Ok(read) if read == len => Some(Bytes::from(owned)),
        Ok(_) => None,
        Err(errno) => {
            if matches!(
                errno,
                rustix::io::Errno::OPNOTSUPP | rustix::io::Errno::NOSYS
            ) && let Some(flag) = unsupported
            {
                flag.store(true, Ordering::Relaxed);
            }
            None
        }
    }
}

#[cfg(not(target_os = "linux"))]
const fn try_read_resident_file_at(
    _file: &File,
    _offset: u64,
    _len: usize,
    _unsupported: Option<&AtomicBool>,
) -> Option<Bytes> {
    None
}

#[cfg(target_os = "linux")]
fn prefetch_file_range(file: &File, range: ByteRange) {
    let Some(len) = u64::try_from(range.len).ok().and_then(NonZeroU64::new) else {
        return;
    };
    if let Err(error) =
        rustix::fs::fadvise(file, range.offset, Some(len), rustix::fs::Advice::WillNeed)
    {
        tracing::debug!(target: "zinder::store", %error, "could not prefetch settled segment range");
    }
}

#[cfg(not(target_os = "linux"))]
const fn prefetch_file_range(_file: &File, _range: ByteRange) {}

/// Binds read metric handles once for a settled segment file.
pub(crate) struct SegmentSource<S> {
    source: S,
    scan_pages: Option<Box<TrackedScanPages<S>>>,
    metrics: Option<(metrics::Counter, metrics::Histogram)>,
    try_read_resident: TryReadResident<S>,
    nowait_unsupported: AtomicBool,
}

impl SegmentSource<File> {
    pub(crate) fn file(source: File, kind: &'static str, constrained: bool) -> Self {
        Self {
            scan_pages: TrackedScanPages::for_file(constrained),
            source,
            metrics: Some((
                metrics::counter!("zinder_store_settled_segment_pread_bytes_total", "kind" => kind),
                metrics::histogram!("zinder_store_settled_segment_pread_duration_seconds", "kind" => kind),
            )),
            try_read_resident: try_read_resident_file_at_cached,
            nowait_unsupported: AtomicBool::new(false),
        }
    }
}

impl<S: PositionalByteSource> SegmentSource<S> {
    pub(crate) const fn unmeasured(source: S) -> Self {
        Self {
            source,
            scan_pages: None,
            metrics: None,
            try_read_resident: try_read_resident_via_trait,
            nowait_unsupported: AtomicBool::new(false),
        }
    }
}

impl<S> SegmentSource<S> {
    /// Releases consumed pages of a one-pass read under the constrained policy.
    ///
    /// Served range reads must not use it. Wallets reread their ranges, and
    /// releasing those pages turns every repeat into a disk read.
    pub(crate) fn one_pass_drop_behind(&self) -> Option<ScanDropBehind<'_, S>> {
        self.scan_pages
            .as_deref()
            .map(|pages| ScanDropBehind::tracked(&self.source, pages))
    }

    fn read<T>(&self, len: usize, read: impl FnOnce(&S) -> io::Result<T>) -> io::Result<T> {
        let Some((bytes, duration)) = self.metrics.as_ref().filter(|_| len != 0) else {
            return read(&self.source);
        };
        let start = Instant::now();
        let outcome = read(&self.source);
        duration.record(start.elapsed().as_secs_f64());
        if outcome.is_ok() {
            bytes.increment(len as u64);
        }
        outcome
    }
}

impl<S: PositionalByteSource> PositionalByteSource for SegmentSource<S> {
    fn total_len(&self) -> io::Result<u64> {
        self.source.total_len()
    }

    fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.read(buf.len(), |source| source.read_exact_at(offset, buf))
    }

    fn read_vec_at(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        self.read(len, |source| source.read_vec_at(offset, len))
    }

    fn prefetch(&self, range: ByteRange) {
        self.source.prefetch(range);
    }

    fn try_read_resident_at(&self, offset: u64, len: usize) -> Option<Bytes> {
        if len == 0 || self.nowait_unsupported.load(Ordering::Relaxed) {
            return None;
        }
        let Some((bytes, duration)) = self.metrics.as_ref() else {
            return (self.try_read_resident)(&self.source, offset, len, &self.nowait_unsupported);
        };
        let start = Instant::now();
        let outcome = (self.try_read_resident)(&self.source, offset, len, &self.nowait_unsupported);
        if outcome.is_some() {
            duration.record(start.elapsed().as_secs_f64());
            bytes.increment(len as u64);
        }
        outcome
    }
}

impl PositionalByteSource for Bytes {
    fn total_len(&self) -> io::Result<u64> {
        u64::try_from(self.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "byte buffer length exceeds u64")
        })
    }

    fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        let start =
            usize::try_from(offset).map_err(|_| io::Error::from(io::ErrorKind::UnexpectedEof))?;
        let end = start
            .checked_add(buf.len())
            .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
        let slice = self
            .get(start..end)
            .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
        buf.copy_from_slice(slice);
        Ok(())
    }

    fn read_vec_at(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let start =
            usize::try_from(offset).map_err(|_| io::Error::from(io::ErrorKind::UnexpectedEof))?;
        let end = start
            .checked_add(len)
            .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
        let slice = self
            .get(start..end)
            .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
        Ok(slice.to_vec())
    }

    fn try_read_resident_at(&self, offset: u64, len: usize) -> Option<Bytes> {
        if len == 0 {
            return None;
        }
        let start = usize::try_from(offset).ok()?;
        let end = start.checked_add(len)?;
        if end > self.len() {
            return None;
        }
        Some(self.slice(start..end))
    }
}

impl<S: PositionalByteSource + ?Sized> PositionalByteSource for Arc<S> {
    fn total_len(&self) -> io::Result<u64> {
        (**self).total_len()
    }

    fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        (**self).read_exact_at(offset, buf)
    }

    fn read_vec_at(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        (**self).read_vec_at(offset, len)
    }

    fn prefetch(&self, range: ByteRange) {
        (**self).prefetch(range);
    }

    fn try_read_resident_at(&self, offset: u64, len: usize) -> Option<Bytes> {
        (**self).try_read_resident_at(offset, len)
    }
}

#[cfg(unix)]
fn read_exact_file_at(file: &File, offset: u64, buf: &mut [u8]) -> io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, buf, offset)
}

#[cfg(not(unix))]
fn read_exact_file_at(file: &File, offset: u64, buf: &mut [u8]) -> io::Result<()> {
    use std::os::windows::fs::FileExt as _;
    let mut read_total = 0_usize;
    let mut cursor_offset = offset;
    while read_total < buf.len() {
        let count = file.seek_read(&mut buf[read_total..], cursor_offset)?;
        if count == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        read_total += count;
        cursor_offset += count as u64;
    }
    Ok(())
}

#[cfg(unix)]
fn read_vec_file_at(file: &File, mut offset: u64, len: usize) -> io::Result<Vec<u8>> {
    use rustix::{
        buffer::spare_capacity,
        io::{pread, retry_on_intr},
    };

    let mut owned = Vec::with_capacity(len);
    while owned.len() < len {
        let count = retry_on_intr(|| pread(file, spare_capacity(&mut owned), offset))?;
        if count == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        offset += count as u64;
    }
    owned.truncate(len);
    Ok(owned)
}

#[cfg(not(unix))]
fn read_vec_file_at(file: &File, offset: u64, len: usize) -> io::Result<Vec<u8>> {
    let mut owned = vec![0_u8; len];
    read_exact_file_at(file, offset, &mut owned)?;
    Ok(owned)
}

#[cfg(test)]
mod tests {
    use std::{cell::RefCell, fs, sync::Arc};

    use bytes::Bytes;
    use tempfile::TempDir;

    use super::{ByteRange, PositionalByteSource, ScanDropBehind, TrackedScanPages};

    type TestOutcome<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

    #[test]
    fn interleaved_scan_fragments_only_discard_fully_consumed_pages() -> TestOutcome {
        let discarded = RefCell::new(Vec::new());
        let pages = TrackedScanPages {
            discard: |out: &RefCell<Vec<(u64, u64)>>, offset, len| {
                out.borrow_mut().push((offset, len.get()));
            },
            page_size: std::num::NonZeroU64::new(4_096).ok_or("expected nonzero page size")?,
            partial: parking_lot::Mutex::default(),
        };
        for (offset, len) in [(0, 1024), (8192, 2048), (2048, 2048)] {
            ScanDropBehind::tracked(&discarded, &pages).consumed(ByteRange::new(offset, len));
        }
        assert!(discarded.borrow().is_empty());
        ScanDropBehind::tracked(&discarded, &pages).consumed(ByteRange::new(1024, 1024));
        assert_eq!(*discarded.borrow(), [(0, 4096)]);
        ScanDropBehind::tracked(&discarded, &pages).consumed(ByteRange::new(10240, 2048));
        assert_eq!(*discarded.borrow(), [(0, 4096), (8192, 4096)]);
        Ok(())
    }

    #[test]
    fn scan_discards_only_consumed_extents_in_bounded_batches() -> TestOutcome {
        let discarded = RefCell::new(Vec::new());
        let pages = TrackedScanPages {
            discard: |out: &RefCell<Vec<(u64, u64)>>, offset, len| {
                out.borrow_mut().push((offset, len.get()));
            },
            page_size: std::num::NonZeroU64::new(4_096).ok_or("expected nonzero page size")?,
            partial: parking_lot::Mutex::default(),
        };
        let mut scan = ScanDropBehind::tracked(&discarded, &pages);
        for offset in [524_288, 0, 3_145_728, 3_670_016, 5_242_880] {
            scan.consumed(ByteRange::new(offset, 524_288));
        }
        assert_eq!(
            *discarded.borrow(),
            [(0, 1_048_576), (3_145_728, 1_048_576)]
        );
        drop(scan);
        assert_eq!(
            *discarded.borrow(),
            [(0, 1_048_576), (3_145_728, 1_048_576), (5_242_880, 524_288)]
        );
        Ok(())
    }

    #[test]
    fn byte_range_arithmetic_and_empty_checks() {
        let empty = ByteRange::new(10, 0);
        assert!(empty.is_empty());
        assert_eq!(empty.end(), Some(10));

        let non_empty = ByteRange::new(128, 512);
        assert!(!non_empty.is_empty());
        assert_eq!(non_empty.end(), Some(640));

        let overflow = ByteRange::new(u64::MAX - 2, 10);
        assert_eq!(overflow.end(), None);
    }

    #[test]
    fn bytes_file_and_arc_sources_read_positionally_and_fail_on_eof() -> TestOutcome {
        let payload = b"zinder-positional-source-bytes";
        let bytes_source = Bytes::from_static(payload);
        assert_eq!(bytes_source.total_len()?, u64::try_from(payload.len())?);
        assert_eq!(bytes_source.read_vec_at(7, 10)?, b"positional");
        assert!(matches!(
            bytes_source.read_vec_at(u64::try_from(payload.len())?, 1),
            Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof
        ));

        let shared_source = Arc::new(bytes_source);
        shared_source.prefetch(ByteRange::new(0, 6));
        let mut exact = [0_u8; 6];
        shared_source.read_exact_at(0, &mut exact)?;
        assert_eq!(&exact, b"zinder");

        let dir = TempDir::new()?;
        let path = dir.path().join("sample.bin");
        fs::write(&path, payload)?;
        let file = fs::File::open(&path)?;
        for hint in [
            ByteRange::new(18, 6),
            ByteRange::new(0, 0),
            ByteRange::new(u64::MAX - 2, 10),
        ] {
            file.prefetch(hint);
        }
        assert_eq!(file.total_len()?, u64::try_from(payload.len())?);
        assert_eq!(file.read_vec_at(18, 6)?, b"source");
        assert!(matches!(
            file.read_vec_at(100, 4),
            Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof
        ));
        Ok(())
    }

    #[test]
    fn try_read_resident_at_handles_bytes_file_and_default_impl() -> TestOutcome {
        struct DefaultOnlySource;
        impl PositionalByteSource for DefaultOnlySource {
            fn total_len(&self) -> std::io::Result<u64> {
                Ok(0)
            }
            fn read_exact_at(&self, _offset: u64, _buf: &mut [u8]) -> std::io::Result<()> {
                Err(std::io::ErrorKind::UnexpectedEof.into())
            }
        }
        assert_eq!(DefaultOnlySource.try_read_resident_at(0, 4), None);

        let payload = b"zinder-resident-bytes";
        let bytes_source = Bytes::from_static(payload);
        assert_eq!(
            bytes_source.try_read_resident_at(7, 8).as_deref(),
            Some(&b"resident"[..])
        );
        assert_eq!(bytes_source.try_read_resident_at(0, 0), None);
        assert_eq!(
            bytes_source.try_read_resident_at(u64::try_from(payload.len())?, 1),
            None
        );

        let dir = TempDir::new()?;
        let path = dir.path().join("resident.bin");
        fs::write(&path, payload)?;
        let file = fs::File::open(&path)?;
        assert_eq!(file.try_read_resident_at(0, 0), None);
        assert_eq!(
            file.try_read_resident_at(u64::try_from(payload.len())?, 4),
            None
        );
        #[cfg(target_os = "linux")]
        {
            // On tmpfs (EOPNOTSUPP) preadv2(NOWAIT) returns None; on ext4/xfs/etc.
            // the freshly written page is resident and returns exact bytes.
            if let Some(read) = file.try_read_resident_at(7, 8) {
                assert_eq!(read.as_ref(), b"resident");
            }
            let shared_file = Arc::new(file);
            if let Some(read) = shared_file.try_read_resident_at(0, 6) {
                assert_eq!(read.as_ref(), b"zinder");
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            assert_eq!(file.try_read_resident_at(0, 6), None);
        }
        Ok(())
    }

    #[test]
    fn segment_source_caches_unsupported_nowait_after_first_probe() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        use super::SegmentSource;

        struct ProbeCounter {
            probes: AtomicUsize,
        }

        impl PositionalByteSource for ProbeCounter {
            fn total_len(&self) -> std::io::Result<u64> {
                Ok(16)
            }

            fn read_exact_at(&self, _offset: u64, _buf: &mut [u8]) -> std::io::Result<()> {
                Err(std::io::ErrorKind::UnexpectedEof.into())
            }
        }

        fn simulate_opnotsupp(
            source: &ProbeCounter,
            _offset: u64,
            _len: usize,
            unsupported: &AtomicBool,
        ) -> Option<Bytes> {
            source.probes.fetch_add(1, Ordering::Relaxed);
            unsupported.store(true, Ordering::Relaxed);
            None
        }

        let wrapped = SegmentSource {
            source: ProbeCounter {
                probes: AtomicUsize::new(0),
            },
            scan_pages: None,
            metrics: None,
            try_read_resident: simulate_opnotsupp,
            nowait_unsupported: AtomicBool::new(false),
        };
        assert_eq!(wrapped.try_read_resident_at(0, 8), None);
        assert_eq!(wrapped.source.probes.load(Ordering::Relaxed), 1);
        assert_eq!(wrapped.try_read_resident_at(0, 8), None);
        assert_eq!(wrapped.try_read_resident_at(8, 8), None);
        assert_eq!(
            wrapped.source.probes.load(Ordering::Relaxed),
            1,
            "subsequent resident reads must skip probing once unsupported is cached"
        );
    }
}
