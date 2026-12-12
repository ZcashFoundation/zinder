//! Local regular-file container shared by the `ZSHRNG02`, `ZSTSUP01`, and
//! `ZSBLKB01` settled segment adapters.
//!
//! Every settled segment kind frames its body the same way on the host: a
//! `128`-byte header at offset `0`, kind-specific sections, and a `32`-byte
//! SHA-256 trailer over all preceding bytes. Writers stage the body, seal the
//! header and trailer, then either protect and atomically persist a temporary
//! file or hand a caller-owned file back to the sealer. Readers admit a
//! segment from a path, an opened file, or any [`PositionalByteSource`] by
//! reading the header and the authenticated index-and-trailer span. This
//! module owns that shared framing; the per-kind modules own their section
//! layouts, index digests, and payload verification.

use std::{
    fs::File,
    io::{self, BufReader, Read as _, Seek as _, SeekFrom, Write as _},
    path::Path,
};

use sha2::{Digest as _, Sha256};
use tempfile::NamedTempFile;
use zinder_segment_format::IndexPageIntegrity;

use crate::{
    positional_source::{ByteRange, PositionalByteSource, SegmentSource},
    segment_verity::{self, SegmentVerityError},
};

use super::layout::SettledSegmentKind;

/// Fixed header length shared by every settled segment kind.
pub(crate) const SEGMENT_HEADER_LEN: usize = 128;
/// Fixed SHA-256 trailer length shared by every settled segment kind.
pub(crate) const SEGMENT_TRAILER_LEN: usize = 32;
/// Streaming chunk size used to hash staged bodies and buffer one-pass scans.
pub(crate) const SEGMENT_STAGING_CHUNK: usize = 256 * 1024;

const _: () = {
    use zinder_segment_format::{raw_block, shielded, supplement};
    assert!(shielded::format::HEADER_LEN == SEGMENT_HEADER_LEN);
    assert!(supplement::format::HEADER_LEN == SEGMENT_HEADER_LEN);
    assert!(raw_block::format::HEADER_LEN == SEGMENT_HEADER_LEN);
    assert!(shielded::format::TRAILER_LEN == SEGMENT_TRAILER_LEN);
    assert!(supplement::format::TRAILER_LEN == SEGMENT_TRAILER_LEN);
    assert!(raw_block::format::TRAILER_LEN == SEGMENT_TRAILER_LEN);
    assert!(shielded::format::STAGING_CHUNK == SEGMENT_STAGING_CHUNK);
    assert!(supplement::format::STAGING_CHUNK == SEGMENT_STAGING_CHUNK);
    assert!(raw_block::format::STAGING_CHUNK == SEGMENT_STAGING_CHUNK);
};

/// Kind-specific error type that the shared container can construct.
pub(crate) trait SegmentContainerError: From<io::Error> + From<SegmentVerityError> {
    /// Builds the kind's framing or format violation.
    fn invalid_format(reason: String) -> Self;
    /// Builds the kind's digest or integrity failure.
    fn payload_integrity(reason: String) -> Self;
    /// Builds the kind's required-but-absent `fs-verity` refusal.
    fn fs_verity_required() -> Self;
}

/// Kind-specific segment identity carrying the container integrity pins.
pub(crate) trait SegmentContainerIdentity: Copy {
    /// Trailing SHA-256 digest over all preceding segment bytes.
    fn sha256(&self) -> [u8; 32];
    /// Expected Linux `fs-verity` SHA-256 measurement, when known.
    fn fs_verity_sha256(&self) -> Option<[u8; 32]>;
    /// Returns this span with the pins computed while sealing a new segment.
    #[must_use]
    fn sealed(self, sha256: [u8; 32], index_sha256: [u8; 32], fs_verity_sha256: [u8; 32]) -> Self;
}

/// Binds one settled segment kind to the shared host container.
pub(crate) trait SegmentContainerSpec {
    /// Settled segment kind, which selects labels and metrics.
    const KIND: SettledSegmentKind;
    /// Reads and checks the trailer against the pinned SHA-256 before the
    /// index-and-trailer span during admission.
    const PRECHECK_TRAILER_ON_ADMIT: bool;

    /// Kind-specific identity pins.
    type Identity: SegmentContainerIdentity;
    /// Kind-specific error type.
    type Error: SegmentContainerError;
    /// Decoded kind-specific header.
    type Header;

    /// Rejects a source too short to frame before the header is read.
    ///
    /// # Errors
    ///
    /// Returns the kind's error when `total_len` cannot hold the container.
    fn check_total_len(total_len: u64) -> Result<(), Self::Error> {
        let _ = total_len;
        Ok(())
    }

    /// Decodes and checks `bytes` against `expected` and the source length.
    ///
    /// # Errors
    ///
    /// Returns the kind's error on malformed or mismatched header fields.
    fn decode_header(
        bytes: &[u8; SEGMENT_HEADER_LEN],
        expected: &Self::Identity,
        total_len: u64,
    ) -> Result<Self::Header, Self::Error>;

    /// Returns the byte range covering the kind's indexes and the trailer.
    ///
    /// # Errors
    ///
    /// Returns the kind's error when header offsets overflow.
    fn index_and_trailer_range(header: &Self::Header) -> Result<ByteRange, Self::Error>;

    /// Returns the byte range covering only the trailer.
    ///
    /// # Errors
    ///
    /// Returns the kind's error when header offsets overflow.
    fn trailer_range(header: &Self::Header) -> Result<ByteRange, Self::Error>;

    /// Opens an already-persisted `target` with default options and fails
    /// unless it admits against `identity`.
    ///
    /// # Errors
    ///
    /// Returns the kind's error when the existing file is not equivalent.
    fn admit_existing(target: &Path, identity: &Self::Identity) -> Result<(), Self::Error>;
}

/// Staged destination of one settled segment writer.
pub(crate) enum StagedSegmentTarget {
    /// Temporary file that `finish` protects and persists to a target path.
    Temp(NamedTempFile),
    /// Caller-owned file that `finish_staged_file` returns unpersisted.
    OwnedFile(File),
}

impl StagedSegmentTarget {
    /// Returns the underlying staged file.
    pub(crate) fn as_file(&self) -> &File {
        match self {
            Self::Temp(temp) => temp.as_file(),
            Self::OwnedFile(file) => file,
        }
    }

    /// Returns the underlying staged file mutably.
    pub(crate) fn as_file_mut(&mut self) -> &mut File {
        match self {
            Self::Temp(temp) => temp.as_file_mut(),
            Self::OwnedFile(file) => file,
        }
    }
}

impl io::Write for StagedSegmentTarget {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.as_file_mut().write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.as_file_mut().flush()
    }
}

/// Sealed staged body awaiting persistence or handoff.
pub(crate) struct FinalizedSegmentBody<Id> {
    /// Staged destination holding the sealed bytes.
    pub(crate) target: StagedSegmentTarget,
    /// Identity carrying the computed integrity pins.
    pub(crate) identity: Id,
    /// Linux `fs-verity` SHA-256 measurement of the sealed bytes.
    pub(crate) verity_digest: [u8; 32],
}

/// Admission flags shared by every settled segment open path.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct SegmentContainerOpenFlags {
    /// Fail admission unless kernel `fs-verity` verified the pinned digest.
    pub(crate) require_fs_verity: bool,
}

/// Source and raw container spans read during admission.
pub(crate) struct AdmittedSegmentContainer<S> {
    /// Admitted positional source.
    pub(crate) source: SegmentSource<S>,
    /// Raw header bytes at offset `0`.
    pub(crate) header_bytes: [u8; SEGMENT_HEADER_LEN],
    /// Raw indexes followed by the trailer.
    pub(crate) index_and_trailer: Vec<u8>,
    /// Total source length in bytes.
    pub(crate) total_len: u64,
    /// Whether kernel `fs-verity` verified the pinned digest.
    pub(crate) kernel_verified: bool,
}

/// Returns `path`'s parent directory, or `.` for a bare file name.
pub(crate) fn parent_directory(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

/// Unix `(dev, ino)` identity of a staged file.
pub(crate) type FileDevIno = (u64, u64);

/// Returns the Unix `(dev, ino)` identity of `file`, or `(0, 0)` elsewhere.
pub(crate) fn staged_file_dev_ino(file: &File) -> io::Result<FileDevIno> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        let meta = file.metadata()?;
        Ok((meta.dev(), meta.ino()))
    }
    #[cfg(not(unix))]
    {
        let _ = file;
        Ok((0, 0))
    }
}

/// Writes all of `bytes` at `offset` without moving the file cursor.
pub(crate) fn write_all_at(file: &File, bytes: &[u8], offset: u64) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt as _;
        file.write_all_at(bytes, offset)
    }
    #[cfg(not(unix))]
    {
        use std::os::windows::fs::FileExt as _;
        let mut written = 0;
        let mut cursor_offset = offset;
        while written < bytes.len() {
            let count = file.seek_write(&bytes[written..], cursor_offset)?;
            if count == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            written += count;
            cursor_offset += count as u64;
        }
        Ok(())
    }
}

/// Selects index page authentication for a kernel-verified or portable admission.
pub(crate) const fn index_page_integrity(kernel_verified: bool) -> IndexPageIntegrity {
    if kernel_verified {
        IndexPageIntegrity::ExternallyAuthenticated
    } else {
        IndexPageIntegrity::PortablePageDigests
    }
}

/// Writes `header_bytes` at offset `0`, streams `[0, trailer_offset)` through
/// SHA-256 and the `fs-verity` hasher, writes the trailer, and syncs `file`.
///
/// Returns the trailer digest and the `fs-verity` measurement of the sealed
/// file.
///
/// # Errors
///
/// Returns the kind's error on staged I/O or `fs-verity` digest failure.
pub(crate) fn seal_header_and_trailer<Spec: SegmentContainerSpec>(
    file: &File,
    header_bytes: &[u8; SEGMENT_HEADER_LEN],
    trailer_offset: u64,
) -> Result<([u8; 32], [u8; 32]), Spec::Error> {
    write_all_at(file, header_bytes, 0)?;
    let mut digest = Sha256::new();
    let mut verity_hasher = fs_verity::new_dyn(fs_verity::InnerHashAlgorithm::Sha256);
    let mut input = BufReader::with_capacity(SEGMENT_STAGING_CHUNK, file);
    input.seek(SeekFrom::Start(0))?;
    let mut chunk = vec![0_u8; SEGMENT_STAGING_CHUNK];
    let mut remaining = trailer_offset;
    while remaining > 0 {
        let wanted = usize::try_from(remaining.min(chunk.len() as u64)).map_err(|_| {
            Spec::Error::invalid_format(format!(
                "{} exceeds address space",
                Spec::KIND.verity_label()
            ))
        })?;
        input.read_exact(&mut chunk[..wanted])?;
        digest.update(&chunk[..wanted]);
        verity_hasher.write_all(&chunk[..wanted])?;
        remaining -= wanted as u64;
    }
    let trailer: [u8; 32] = digest.finalize().into();
    verity_hasher.write_all(&trailer)?;
    let verity_digest: [u8; 32] = verity_hasher.finalize().as_ref().try_into().map_err(|_| {
        Spec::Error::payload_integrity("invalid fs-verity digest length".to_owned())
    })?;
    write_all_at(file, &trailer, trailer_offset)?;
    file.sync_all()?;
    Ok((trailer, verity_digest))
}

/// Protects a sealed temporary body with `fs-verity` and atomically persists
/// it at `target`, returning the sealed identity.
///
/// The writable descriptor closes before protection because Linux refuses to
/// enable `fs-verity` on a file opened for write (`ETXTBSY`). An existing
/// `target` is accepted only when it admits against the same identity.
///
/// # Errors
///
/// Returns the kind's error when the body is caller-owned, or on protection,
/// equivalence, persistence, or directory sync failure.
pub(crate) fn finish_temp_segment<Spec: SegmentContainerSpec>(
    body: FinalizedSegmentBody<Spec::Identity>,
    target: &Path,
) -> Result<Spec::Identity, Spec::Error> {
    let StagedSegmentTarget::Temp(staged_file) = body.target else {
        return Err(Spec::Error::invalid_format(format!(
            "caller-owned staged {} writer must use finish_staged_file",
            Spec::KIND.short_label()
        )));
    };
    let label = Spec::KIND.verity_label();
    let readonly_staged = segment_verity::reopen_staged(&staged_file, label)?;
    let (writable_file, temp_path) = staged_file.into_parts();
    drop(writable_file);
    segment_verity::protect_new_segment(&readonly_staged, Some(body.verity_digest), label)?;
    drop(readonly_staged);

    if let Err(failure) = temp_path.persist_noclobber(target) {
        if failure.error.kind() != io::ErrorKind::AlreadyExists {
            return Err(failure.error.into());
        }
        Spec::admit_existing(target, &body.identity)?;
        failure
            .path
            .persist(target)
            .map_err(|persist_err| persist_err.error)?;
    }
    File::open(parent_directory(target))?.sync_all()?;
    Ok(body.identity)
}

/// Returns a sealed caller-owned body's Unix `(dev, ino)` and identity after
/// dropping its writable descriptor.
///
/// # Errors
///
/// Returns the kind's error when the body is path-backed or metadata fails.
pub(crate) fn finish_owned_segment<Spec: SegmentContainerSpec>(
    body: FinalizedSegmentBody<Spec::Identity>,
) -> Result<(FileDevIno, Spec::Identity), Spec::Error> {
    let StagedSegmentTarget::OwnedFile(staged_file) = body.target else {
        return Err(Spec::Error::invalid_format(format!(
            "path-backed staged {} writer must use finish",
            Spec::KIND.short_label()
        )));
    };
    let dev_ino = staged_file_dev_ino(&staged_file)?;
    drop(staged_file);
    Ok((dev_ino, body.identity))
}

/// Opens `path` as a regular file and admits it against `expected`.
///
/// # Errors
///
/// Returns the kind's error on open, `fs-verity`, or header failure.
pub(crate) fn open_and_admit_path<Spec: SegmentContainerSpec>(
    path: &Path,
    expected: &Spec::Identity,
    flags: SegmentContainerOpenFlags,
) -> Result<AdmittedSegmentContainer<File>, Spec::Error> {
    let file = segment_verity::open_regular_file(path, Spec::KIND.verity_label())?;
    open_and_admit_file::<Spec>(file, expected, flags, false)
}

/// Checks `file`'s pinned `fs-verity` measurement and admits it against
/// `expected`, binding read metrics and the scan page policy.
///
/// # Errors
///
/// Returns the kind's error on non-regular files, `fs-verity` mismatch or
/// required absence, or header failure.
pub(crate) fn open_and_admit_file<Spec: SegmentContainerSpec>(
    file: File,
    expected: &Spec::Identity,
    flags: SegmentContainerOpenFlags,
    constrained: bool,
) -> Result<AdmittedSegmentContainer<File>, Spec::Error> {
    let label = Spec::KIND.verity_label();
    let metadata = file.metadata()?;
    if !metadata.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("expected a regular settled {label} file"),
        )
        .into());
    }
    let measured_verity = segment_verity::measure(&file)?;
    let kernel_verified =
        segment_verity::check_pinned_verity(expected.fs_verity_sha256(), measured_verity, label)?;
    if flags.require_fs_verity && !kernel_verified {
        return Err(Spec::Error::fs_verity_required());
    }
    admit::<Spec, File>(
        SegmentSource::file(file, Spec::KIND.metric_label(), constrained),
        expected,
        kernel_verified,
    )
}

/// Admits any positional `source` against `expected` without kernel
/// `fs-verity`, refusing before any read when it is required.
///
/// # Errors
///
/// Returns the kind's error when `fs-verity` is required, or on header failure.
pub(crate) fn open_and_admit_source<Spec: SegmentContainerSpec, S: PositionalByteSource>(
    source: S,
    expected: &Spec::Identity,
    flags: SegmentContainerOpenFlags,
) -> Result<AdmittedSegmentContainer<S>, Spec::Error> {
    if flags.require_fs_verity {
        return Err(Spec::Error::fs_verity_required());
    }
    admit::<Spec, S>(SegmentSource::unmeasured(source), expected, false)
}

fn admit<Spec: SegmentContainerSpec, S: PositionalByteSource>(
    source: SegmentSource<S>,
    expected: &Spec::Identity,
    kernel_verified: bool,
) -> Result<AdmittedSegmentContainer<S>, Spec::Error> {
    let total_len = source.total_len()?;
    Spec::check_total_len(total_len)?;
    let mut header_bytes = [0_u8; SEGMENT_HEADER_LEN];
    source.read_exact_at(0, &mut header_bytes)?;
    let header = Spec::decode_header(&header_bytes, expected, total_len)?;
    if Spec::PRECHECK_TRAILER_ON_ADMIT {
        let trailer_range = Spec::trailer_range(&header)?;
        let mut trailer_bytes = [0_u8; SEGMENT_TRAILER_LEN];
        source.read_exact_at(trailer_range.offset, &mut trailer_bytes)?;
        if trailer_bytes != expected.sha256() {
            return Err(Spec::Error::payload_integrity(format!(
                "{} trailer SHA-256 mismatch",
                Spec::KIND.verity_label()
            )));
        }
    }
    let index_range = Spec::index_and_trailer_range(&header)?;
    let index_and_trailer = source.read_vec_at(index_range.offset, index_range.len)?;
    Ok(AdmittedSegmentContainer {
        source,
        header_bytes,
        index_and_trailer,
        total_len,
        kernel_verified,
    })
}

/// Rereads an admitted segment's header and index-and-trailer span for an
/// explicit full-payload verification.
///
/// # Errors
///
/// Returns the kind's error on I/O or header failure.
pub(crate) fn verify_opened_full_payload<Spec: SegmentContainerSpec, S: PositionalByteSource>(
    source: &SegmentSource<S>,
    expected: &Spec::Identity,
) -> Result<([u8; SEGMENT_HEADER_LEN], Vec<u8>), Spec::Error> {
    let total_len = source.total_len()?;
    let mut header_bytes = [0_u8; SEGMENT_HEADER_LEN];
    source.read_exact_at(0, &mut header_bytes)?;
    let header = Spec::decode_header(&header_bytes, expected, total_len)?;
    let index_range = Spec::index_and_trailer_range(&header)?;
    let index_and_trailer = source.read_vec_at(index_range.offset, index_range.len)?;
    Ok((header_bytes, index_and_trailer))
}

/// Checks a streamed whole-segment digest against both the stored trailer
/// and the pinned identity digest.
///
/// # Errors
///
/// Returns the kind's integrity error with `mismatch_reason` on disagreement.
pub(crate) fn verify_whole_segment_sha256<E: SegmentContainerError>(
    whole_digest: Sha256,
    trailer: &[u8],
    pinned_sha256: &[u8; 32],
    mismatch_reason: &str,
) -> Result<(), E> {
    let computed: [u8; 32] = whole_digest.finalize().into();
    if computed != trailer || computed != *pinned_sha256 {
        return Err(E::payload_integrity(mismatch_reason.to_owned()));
    }
    Ok(())
}

/// Reads `range` and runs `latch` on failure so the caller can mark the
/// affected rows or chunks sticky invalid.
///
/// Returns the source's owned buffer unchanged, so zero-copy consumers keep
/// unique ownership of it.
///
/// # Errors
///
/// Returns the source's I/O error after running `latch`.
pub(crate) fn read_range_or_latch<S: PositionalByteSource>(
    source: &S,
    range: ByteRange,
    latch: impl FnOnce(),
) -> io::Result<Vec<u8>> {
    source
        .read_vec_at(range.offset, range.len)
        .inspect_err(|_| latch())
}

/// Sequential buffered reader over `[offset, offset + len)` of a positional source.
pub(crate) struct BufferedSourceSpan<'a, S> {
    source: &'a S,
    cursor_offset: u64,
    remaining: u64,
    buffer: Vec<u8>,
    pos: usize,
    filled: usize,
}

impl<'a, S: PositionalByteSource> BufferedSourceSpan<'a, S> {
    /// Creates a reader over `len` bytes of `source` starting at `offset`.
    pub(crate) const fn new(source: &'a S, offset: u64, len: u64) -> Self {
        Self {
            source,
            cursor_offset: offset,
            remaining: len,
            buffer: Vec::new(),
            pos: 0,
            filled: 0,
        }
    }

    /// Returns the span bytes not yet fetched from the source.
    pub(crate) const fn unfetched_len(&self) -> u64 {
        self.remaining
    }

    /// Fills `dst` from the span, fetching `256 KiB` chunks as needed.
    ///
    /// # Errors
    ///
    /// Returns the kind's error on I/O failure or when the span ends early.
    pub(crate) fn read_exact<E: SegmentContainerError>(
        &mut self,
        mut dst: &mut [u8],
    ) -> Result<(), E> {
        while !dst.is_empty() {
            if self.pos == self.filled {
                if self.remaining == 0 {
                    return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
                }
                let next_len = usize::try_from(self.remaining.min(SEGMENT_STAGING_CHUNK as u64))
                    .map_err(|_| E::invalid_format("staging chunk size overflow".to_owned()))?;
                self.buffer.resize(next_len, 0);
                self.source
                    .read_exact_at(self.cursor_offset, &mut self.buffer)?;
                self.cursor_offset += next_len as u64;
                self.remaining -= next_len as u64;
                self.pos = 0;
                self.filled = next_len;
            }
            let take = dst.len().min(self.filled - self.pos);
            dst[..take].copy_from_slice(&self.buffer[self.pos..self.pos + take]);
            self.pos += take;
            dst = &mut dst[take..];
        }
        Ok(())
    }
}

/// Streams `[offset, offset + remaining)` of `source` through every hasher
/// using `scratch` as the read buffer.
///
/// # Errors
///
/// Returns the kind's error on I/O failure.
pub(crate) fn hash_source_span_into<S: PositionalByteSource, E: SegmentContainerError>(
    source: &S,
    mut offset: u64,
    mut remaining: u64,
    scratch: &mut [u8],
    hashers: &mut [&mut Sha256],
) -> Result<(), E> {
    while remaining > 0 {
        let wanted = usize::try_from(remaining.min(scratch.len() as u64))
            .map_err(|_| E::invalid_format("staging span exceeds usize".to_owned()))?;
        source.read_exact_at(offset, &mut scratch[..wanted])?;
        for hasher in hashers.iter_mut() {
            hasher.update(&scratch[..wanted]);
        }
        offset += wanted as u64;
        remaining -= wanted as u64;
    }
    Ok(())
}
