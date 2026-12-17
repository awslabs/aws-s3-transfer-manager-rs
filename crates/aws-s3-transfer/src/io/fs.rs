/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

//! Positioned filesystem operations used by transfer data paths.
//!
//! Reads and writes operate at explicit offsets so disjoint ranges of one
//! open file can progress concurrently without coordinating on a shared
//! cursor. The cursor is left unchanged on Unix and WASI; on Windows it ends
//! after the last byte transferred, as a side effect of `ReadFile` /
//! `WriteFile` with `OVERLAPPED` on a synchronous handle. Callers that rely on
//! cursor state for other I/O must restore it themselves after these calls.
//! The read facade initializes pooled writable runs, while the write facade
//! preserves segmented buffers for vectored I/O where the platform supports
//! it. Preallocation prepares an output file for later writes but does not
//! flush data or provide a durability boundary.
//!
//! [`is_append_only`] reports whether a handle's positioned writes would land
//! at their offsets, and [`create_first_new`] creates the first of several
//! candidate paths that does not exist yet, without opening any existing entry.
//! [`Handle`] identifies the file a path names, so that two paths can be
//! compared. [`open_without_blocking`] opens a file without waiting for a
//! FIFO writer, and [`restore_blocking`] clears that mode on the handle.
//! [`FileHandle`] is an open upload source that reports a change to the file
//! made after it was opened.
//!
//! The `_async` helpers keep blocking filesystem calls off async worker
//! threads: natively through `tokio::fs` or tokio's blocking pool, and inline
//! on wasm targets, which have no blocking pool.

use bytes::Buf;
use std::fs::File;
use std::io;
#[cfg(any(unix, windows, target_os = "wasi"))]
use std::mem::MaybeUninit;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use crate::io::PartBuffer;

/// Repeats positioned reads until every byte of `dst` is initialized.
///
/// `read` receives the uninitialized remainder of `dst` and the file offset of
/// its first byte, and returns how many leading bytes it initialized. It may
/// initialize a prefix, return [`io::ErrorKind::Interrupted`], or report end of
/// file with a zero-length read. Offsets advance only by bytes `read` reports
/// initialized, so a successful return initializes all of `dst` provided `read`
/// reports no byte it did not write.
#[cfg(any(unix, windows, target_os = "wasi"))]
fn read_exact_at_loop(
    mut dst: &mut [MaybeUninit<u8>],
    mut offset: u64,
    mut read: impl FnMut(&mut [MaybeUninit<u8>], u64) -> io::Result<usize>,
) -> io::Result<()> {
    while !dst.is_empty() {
        match read(dst, offset) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "positioned read reached end of file",
                ));
            }
            Ok(count) if count <= dst.len() => {
                offset = offset
                    .checked_add(count as u64)
                    .ok_or_else(|| io::Error::other("file read offset overflowed"))?;
                let current = dst;
                dst = &mut current[count..];
            }
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "positioned read reported more bytes than requested",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// Repeats positioned writes until `buf` is empty.
///
/// The callback observes the buffer at its current cursor. A successful
/// partial write advances both the buffer and absolute file offset. Interrupted
/// calls are retried without advancement; zero progress is [`io::ErrorKind::WriteZero`].
#[cfg(any(unix, windows, target_os = "wasi"))]
fn write_all_at_loop<B>(
    buf: &mut B,
    mut offset: u64,
    mut write: impl FnMut(&B, u64) -> io::Result<usize>,
) -> io::Result<()>
where
    B: Buf,
{
    while buf.has_remaining() {
        let remaining = buf.remaining();
        match write(buf, offset) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "positioned write made no progress",
                ));
            }
            Ok(count) if count <= remaining => {
                buf.advance(count);
                offset = offset
                    .checked_add(count as u64)
                    .ok_or_else(|| io::Error::other("file write offset overflowed"))?;
            }
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "positioned write reported more bytes than provided",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// Rejects a range whose last byte exceeds `max`, or whose length exceeds
/// `max_len` (a tighter count limit, e.g. `SSIZE_MAX` on 32-bit Unix).
/// `len == 0` is always accepted.
#[cfg(any(unix, windows, target_os = "wasi"))]
fn validate_range(offset: u64, len: usize, max: u64, max_len: usize) -> io::Result<()> {
    if len == 0 {
        return Ok(());
    }
    if len > max_len {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "file range exceeds the platform count limit",
        ));
    }
    // usize is at most 64 bits on all supported Rust targets, so this cast is lossless.
    let last = offset
        .checked_add(len as u64 - 1)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "file range overflowed"))?;
    if last > max {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "file range exceeds the platform offset limit",
        ));
    }
    Ok(())
}

/// Rejects a range whose last byte exceeds `off_t::MAX` for this platform,
/// and on Unix also rejects a chunk whose byte count exceeds `SSIZE_MAX`
/// (the maximum `pread` count on 32-bit targets with `_FILE_OFFSET_BITS=64`,
/// where `off_t` is `i64` but `ssize_t` remains `i32`).
/// On WASI, `rustix` uses `i64` for positioned I/O offsets.
#[cfg(any(unix, target_os = "wasi"))]
fn validate_off_t_range(offset: u64, len: usize) -> io::Result<()> {
    #[cfg(unix)]
    let off_t_max: u64 = libc::off_t::MAX as u64;
    #[cfg(not(unix))] // WASI: rustix uses i64 for pread/pwrite offsets
    let off_t_max: u64 = i64::MAX as u64;
    // On Unix, pread's count is bounded by SSIZE_MAX regardless of off_t width;
    // a >2 GB chunk on 32-bit + LFS would get EINVAL from the kernel.
    #[cfg(unix)]
    let max_len: usize = libc::ssize_t::MAX as usize;
    #[cfg(not(unix))]
    let max_len: usize = usize::MAX;
    validate_range(offset, len, off_t_max, max_len)
}

/// Initializes every byte of `dst` from `file`, starting at `offset`, without
/// changing the file cursor.
///
/// Calls `pread64` with the destination's raw pointer, so no `&mut [u8]` is
/// formed over uninitialized memory. `pread64` takes a 64-bit offset even where
/// `off_t` is 32 bits; targets whose `pread` already takes a 64-bit `off_t` use
/// `pread`.
#[cfg(unix)]
fn read_exact_at_unix(file: &File, dst: &mut [MaybeUninit<u8>], offset: u64) -> io::Result<()> {
    #[cfg(any(
        all(target_os = "linux", not(target_env = "musl")),
        target_os = "android"
    ))]
    use libc::{off64_t, pread64};
    #[cfg(not(any(
        all(target_os = "linux", not(target_env = "musl")),
        target_os = "android"
    )))]
    use libc::{off_t as off64_t, pread as pread64};
    use std::os::unix::io::AsRawFd;

    // `pread`'s count is bounded by SSIZE_MAX regardless of off_t width; a
    // >2 GB chunk on 32-bit + LFS would get EINVAL from the kernel.
    validate_range(
        offset,
        dst.len(),
        off64_t::MAX as u64,
        libc::ssize_t::MAX as usize,
    )?;
    let fd = file.as_raw_fd();
    read_exact_at_loop(dst, offset, |dst, offset| {
        // `validate_range` bounds every offset in the range by `off64_t::MAX`,
        // and intermediate offsets stay within that range.
        let offset = offset as off64_t;
        // SAFETY: `dst` is valid for writes of `dst.len()` bytes, and `pread64`
        // writes only within the count it is given.
        let n = unsafe { pread64(fd, dst.as_mut_ptr().cast(), dst.len(), offset) };
        match n {
            0 => Ok(0),
            n if n > 0 => Ok(n as usize),
            _ => Err(io::Error::last_os_error()),
        }
    })
}

/// An open upload source, with its size and modification time when it was
/// opened.
///
/// [`validate`](Self::validate) reports a write, truncation or extension of the
/// open file since then. Renaming or replacing the path doesn't change the open
/// file, so it isn't reported. A write that changes neither the size nor,
/// within the filesystem's timestamp resolution, the modification time is not
/// detected.
#[derive(Debug)]
pub(crate) struct FileHandle {
    file: File,
    /// Taken from the same `fstat` as the open's file-type check.
    snapshot: FileSnapshot,
}

impl FileHandle {
    /// Wraps the opened `file`, recording the size and modification time in
    /// `metadata`, which must have been read from `file`.
    pub(crate) fn new(file: File, metadata: &std::fs::Metadata) -> Self {
        Self {
            file,
            snapshot: FileSnapshot::from_metadata(metadata),
        }
    }

    /// Returns the file's size in bytes when it was opened.
    pub(crate) fn len_at_open(&self) -> u64 {
        self.snapshot.len
    }

    /// Fills `dst` from the file starting at `offset`, as [`read_exact_at`].
    ///
    /// A read that fails because the file changed, such as a read past the end
    /// of a file that shrank, reports the change instead of the read error.
    pub(crate) fn read_exact_at(&self, dst: &mut PartBuffer, offset: u64) -> io::Result<()> {
        read_exact_at(&self.file, dst, offset).map_err(|error| self.change_or(error))
    }

    /// Returns an error when the file no longer has the size and modification
    /// time it had when it was opened, or when its metadata cannot be read.
    /// Costs one `fstat`.
    pub(crate) fn validate(&self) -> io::Result<()> {
        self.snapshot.check_unchanged(&self.file)
    }

    /// Returns the change when the file no longer matches its snapshot, and
    /// `error` otherwise.
    ///
    /// A file that shrinks fails the next read with
    /// [`io::ErrorKind::UnexpectedEof`], which doesn't say that the file
    /// changed. Reporting the change instead gives the same error as the check
    /// after a read, whether the file shrank, grew or was rewritten. It also
    /// keeps a single PUT of a file that shrank an `IOError`: the upload
    /// recognizes the change through the SDK's dispatch failure, where a plain
    /// read error would be reported as a `ServiceError`.
    fn change_or(&self, error: io::Error) -> io::Error {
        match self.validate() {
            Err(changed) => changed,
            Ok(()) => error,
        }
    }
}

/// The size and modification time of a file at one point in time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FileSnapshot {
    len: u64,
    modified: Option<SystemTime>,
}

impl FileSnapshot {
    /// Records the size and modification time in `metadata`.
    fn from_metadata(metadata: &std::fs::Metadata) -> Self {
        Self {
            len: metadata.len(),
            modified: metadata.modified().ok(),
        }
    }

    /// Returns an error when `file` has a different size, or a different
    /// modification time when this snapshot recorded one, or when its metadata
    /// cannot be read.
    fn check_unchanged(&self, file: &File) -> io::Result<()> {
        let current = Self::from_metadata(&file.metadata()?);
        if current.len != self.len {
            return Err(source_changed_size(self.len, current.len));
        }
        if self.modified.is_some() && current.modified != self.modified {
            return Err(source_changed("its modification time changed".to_owned()));
        }
        Ok(())
    }
}

/// The error for an upload source whose size is no longer `expected` bytes.
pub(crate) fn source_changed_size(expected: u64, actual: u64) -> io::Error {
    source_changed(format!(
        "its size changed from {expected} to {actual} bytes"
    ))
}

fn source_changed(detail: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, SourceChanged(detail))
}

/// The cause of the [`io::Error`] that reports an upload source changed.
///
/// A single PUT's body reports the change to the HTTP client, which wraps it in
/// a dispatch failure. The type lets the upload find it there and report the
/// change as a local I/O error, as a multipart upload does.
#[derive(Debug)]
struct SourceChanged(String);

impl std::fmt::Display for SourceChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the file changed after the upload recorded its size and modification time: {}",
            self.0
        )
    }
}

impl std::error::Error for SourceChanged {}

/// Whether `error`, or any error in its source chain, reports that an upload
/// source changed.
pub(crate) fn reports_source_changed(error: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(error), |e| e.source()).any(|e| {
        e.is::<SourceChanged>()
            || e.downcast_ref::<io::Error>()
                .and_then(io::Error::get_ref)
                .is_some_and(|inner| inner.is::<SourceChanged>())
    })
}

/// Reads exactly enough bytes to fill every writable run in `dst`.
///
/// The first byte is read from `offset`; subsequent runs continue from the end
/// of the preceding run. The file cursor is unchanged on Unix and WASI; on
/// Windows it ends after the last byte read.
///
/// A run is published to [`PartBuffer`] only after the positioned read has
/// initialized that complete run. If a later read fails, earlier completed
/// runs remain initialized, but the failing run remains unpublished. Callers
/// must discard the complete buffer on error rather than freezing a partial
/// upload payload.
///
/// Returns [`io::ErrorKind::UnexpectedEof`] when the requested range extends
/// beyond the file and an error when the range offset cannot be represented.
pub(crate) fn read_exact_at(file: &File, dst: &mut PartBuffer, mut offset: u64) -> io::Result<()> {
    while dst.writable() != 0 {
        // SAFETY: the returned slice remains `MaybeUninit<u8>` until the
        // positioned read initializes the complete range.
        let uninitialized = unsafe { dst.chunk_mut().as_uninit_slice_mut() };
        let count = uninitialized.len();
        if count == 0 {
            return Err(io::Error::other(
                "pooled file buffer exposed no writable range",
            ));
        }

        sys::read_exact_at(file, uninitialized, offset)?;
        // SAFETY: `sys::read_exact_at` returned `Ok`, so it initialized all
        // `count` bytes of the run.
        unsafe {
            dst.advance_mut(count);
        }
        offset = offset
            .checked_add(count as u64)
            .ok_or_else(|| io::Error::other("file read offset overflowed"))?;
    }
    Ok(())
}

/// Writes all remaining bytes from `buf` beginning at `offset`.
///
/// Each call writes at its own offset, so disjoint calls on the same open file
/// may progress concurrently without coordinating on a shared cursor. The
/// cursor is unchanged on Unix and WASI; on Windows it ends after the last
/// byte written, as a side effect of `WriteFile` with `OVERLAPPED` on a
/// synchronous handle. The buffer is advanced after each successful write; an
/// error leaves it positioned after the bytes already written so the caller
/// can observe partial progress.
///
/// Unix uses vectored positioned writes to preserve segment boundaries.
/// Windows and WASI write one segment per call. Platforms without
/// positioned-write support return [`io::ErrorKind::Unsupported`].
pub(crate) fn write_all_at(file: &File, buf: &mut impl Buf, offset: u64) -> io::Result<()> {
    sys::write_all_at(file, buf, offset)
}

/// Prepares `file` for an expected final length of `len` bytes.
///
/// Linux reserves the range with `posix_fallocate`, allowing allocation
/// failures to surface before transfer writes begin. Other Unix systems,
/// Windows, and WASI set the logical file length without guaranteeing physical
/// space; unsupported platforms treat the request as a no-op.
///
/// This operation does not flush file data or metadata. Successful return is
/// not a durability guarantee.
pub(crate) fn preallocate(file: &File, len: u64) -> io::Result<()> {
    sys::preallocate(file, len)
}

/// Reports whether `file`'s handle is in append mode, so that positioned
/// writes through it would not land at their offsets.
///
/// - On Unix, true when the open file description has `O_APPEND` set. Linux
///   and Android append every positioned write to such a file regardless of
///   its offset.
/// - On Windows, true when the handle was granted `FILE_APPEND_DATA` without
///   `FILE_WRITE_DATA`, as [`OpenOptions::append`](std::fs::OpenOptions::append)
///   opens it. Every write through such a handle goes to the end of the file
///   regardless of its offset.
/// - On WASI, true when wasi-libc reports `O_APPEND` in the descriptor's status
///   flags.
/// - Under Miri, and on other targets, the handle is not inspected and the
///   result is `Ok(false)`.
///
/// The result describes the handle at the time of the call. An error means
/// the handle's mode could not be read.
pub(crate) fn is_append_only(file: &File) -> io::Result<bool> {
    sys::is_append_only(file)
}

/// Creates the first of `candidates` that does not exist yet and opens it for
/// writing.
///
/// Each candidate is opened with
/// [`create_new`](std::fs::OpenOptions::create_new), so it succeeds only if no
/// entry, including a dangling symbolic link, exists at that path. An existing
/// entry is never opened, truncated, or followed; the next candidate is tried
/// instead. The caller bounds the attempts by the candidates it passes.
///
/// Returns the open file and its path. Returns
/// [`io::ErrorKind::AlreadyExists`] when every candidate named an existing
/// entry, or there were none. Any other error from opening a candidate is
/// returned at once.
pub(crate) fn create_first_new(
    candidates: impl IntoIterator<Item = PathBuf>,
) -> io::Result<(File, PathBuf)> {
    let mut tried = 0;
    for path in candidates {
        tried += 1;
        match File::options().write(true).create_new(true).open(&path) {
            Ok(file) => return Ok((file, path)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        format!("every candidate path already exists ({tried} tried)"),
    ))
}

/// Runs [`create_first_new`] on the blocking thread pool, or inline on wasm
/// targets.
///
/// Returns its result, or an error if the blocking task panics or is
/// cancelled.
#[cfg(any(unix, windows, target_os = "wasi"))]
pub(crate) async fn create_first_new_async(
    candidates: Vec<PathBuf>,
) -> io::Result<(File, PathBuf)> {
    run_blocking(move || create_first_new(candidates)).await
}

/// Whether `file` is a file on disk, rather than a pipe, a character device
/// (such as `NUL` or a console), or a socket.
#[cfg(windows)]
pub(crate) fn is_disk_file(file: &File) -> bool {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{GetFileType, FILE_TYPE_DISK};

    // SAFETY: the handle is borrowed from `file` and stays open for the call.
    unsafe { GetFileType(file.as_raw_handle()) == FILE_TYPE_DISK }
}

/// Opens `path` read-only with `O_NONBLOCK`, so opening a FIFO does not wait
/// for a writer.
#[cfg(all(unix, not(miri)))]
pub(crate) fn open_without_blocking(path: &Path) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;

    File::options()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)
}

/// Clears the `O_NONBLOCK` status flag set by [`open_without_blocking`].
#[cfg(all(unix, not(miri)))]
pub(crate) fn restore_blocking(file: &File) -> io::Result<()> {
    use nix::fcntl::{fcntl, FcntlArg, OFlag};
    use std::os::unix::io::AsFd;

    let flags =
        OFlag::from_bits_truncate(fcntl(file.as_fd(), FcntlArg::F_GETFL).map_err(io::Error::from)?);
    fcntl(file.as_fd(), FcntlArg::F_SETFL(flags - OFlag::O_NONBLOCK)).map_err(io::Error::from)?;
    Ok(())
}

/// Opens `path` read-only.
#[cfg(not(all(unix, not(miri))))]
pub(crate) fn open_without_blocking(path: &Path) -> io::Result<File> {
    File::open(path)
}

/// Does nothing: [`open_without_blocking`] sets no status flags here.
#[cfg(not(all(unix, not(miri))))]
pub(crate) fn restore_blocking(_file: &File) -> io::Result<()> {
    Ok(())
}

/// Renames `from` to `to`.
///
/// Uses [`tokio::fs::rename`], or [`std::fs::rename`] on the calling thread on
/// wasm targets, where tokio's blocking pool is unavailable. Returns the
/// rename's result.
#[cfg(not(target_family = "wasm"))]
pub(crate) async fn rename_async(from: &Path, to: &Path) -> io::Result<()> {
    tokio::fs::rename(from, to).await
}

/// Renames `from` to `to`.
///
/// Uses [`tokio::fs::rename`], or [`std::fs::rename`] on the calling thread on
/// wasm targets, where tokio's blocking pool is unavailable. Returns the
/// rename's result.
#[cfg(target_family = "wasm")]
pub(crate) async fn rename_async(from: &Path, to: &Path) -> io::Result<()> {
    std::fs::rename(from, to)
}

/// Removes the file at `path`.
///
/// Uses [`tokio::fs::remove_file`], or [`std::fs::remove_file`] on the calling
/// thread on wasm targets, where tokio's blocking pool is unavailable. Returns
/// the removal's result.
#[cfg(not(target_family = "wasm"))]
pub(crate) async fn remove_file_async(path: &Path) -> io::Result<()> {
    tokio::fs::remove_file(path).await
}

/// Removes the file at `path`.
///
/// Uses [`tokio::fs::remove_file`], or [`std::fs::remove_file`] on the calling
/// thread on wasm targets, where tokio's blocking pool is unavailable. Returns
/// the removal's result.
#[cfg(target_family = "wasm")]
pub(crate) async fn remove_file_async(path: &Path) -> io::Result<()> {
    std::fs::remove_file(path)
}

/// Runs `operation` on tokio's blocking thread pool.
///
/// Returns its result, or an error if the blocking task panics or is
/// cancelled.
#[cfg(not(target_family = "wasm"))]
async fn run_blocking<T: Send + 'static>(
    operation: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    tokio::task::spawn_blocking(operation).await?
}

/// Runs `operation` on the calling thread.
///
/// wasip1 and wasip2 cannot spawn the threads a blocking pool needs, and
/// wasip3's cooperative threads run one at a time.
#[cfg(all(target_family = "wasm", not(target_os = "unknown")))]
async fn run_blocking<T>(operation: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
    operation()
}

#[cfg(not(target_os = "wasi"))]
pub(crate) use same_file::Handle;
#[cfg(target_os = "wasi")]
pub(crate) use sys::Handle;

#[cfg(all(unix, not(miri)))]
mod sys {
    //! Native Unix positioned I/O.

    use bytes::Buf;
    use std::fs::File;
    use std::io::{self, IoSlice};
    use std::os::unix::io::AsFd;

    /// Maximum number of I/O vector entries per system call.
    const MAX_IO_SLICES: usize = 128;

    pub(super) use super::read_exact_at_unix as read_exact_at;

    /// Drains segmented input with as few positioned writes as the iovec limit permits.
    pub(super) fn write_all_at(file: &File, buf: &mut impl Buf, offset: u64) -> io::Result<()> {
        let fd = file.as_fd();
        super::validate_off_t_range(offset, buf.remaining())?;
        super::write_all_at_loop(buf, offset, |buf, offset| {
            let mut slices = [IoSlice::new(&[]); MAX_IO_SLICES];
            let n = buf.chunks_vectored(&mut slices);
            let offset = libc::off_t::try_from(offset)
                .expect("validated Unix file offset must fit in off_t");
            nix::sys::uio::pwritev(fd, &slices[..n], offset).map_err(io::Error::from)
        })
    }

    #[cfg(target_os = "linux")]
    pub(super) fn preallocate(file: &File, len: u64) -> io::Result<()> {
        if len == 0 {
            return file.set_len(0);
        }
        let len = libc::off_t::try_from(len).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "file length exceeds the platform limit",
            )
        })?;
        nix::fcntl::posix_fallocate(file.as_fd(), 0, len).map_err(io::Error::from)
    }

    #[cfg(not(target_os = "linux"))]
    pub(super) fn preallocate(file: &File, len: u64) -> io::Result<()> {
        file.set_len(len)
    }

    /// Reports whether the descriptor's status flags include `O_APPEND`.
    pub(super) fn is_append_only(file: &File) -> io::Result<bool> {
        use nix::fcntl::{fcntl, FcntlArg, OFlag};

        let flags = fcntl(file.as_fd(), FcntlArg::F_GETFL).map_err(io::Error::from)?;
        Ok(OFlag::from_bits_truncate(flags).contains(OFlag::O_APPEND))
    }
}

#[cfg(all(unix, miri))]
mod sys {
    //! Miri-compatible Unix operations.
    //!
    //! Scalar positioned writes replace unsupported `pwritev` FFI while
    //! retaining the same buffer advancement and offset behavior.

    use bytes::Buf;
    use std::fs::File;
    use std::io;
    use std::os::unix::fs::FileExt;

    pub(super) use super::read_exact_at_unix as read_exact_at;

    pub(super) fn write_all_at(file: &File, buf: &mut impl Buf, offset: u64) -> io::Result<()> {
        super::validate_off_t_range(offset, buf.remaining())?;
        super::write_all_at_loop(buf, offset, |buf, offset| {
            file.write_at(buf.chunk(), offset)
        })
    }

    pub(super) fn preallocate(file: &File, len: u64) -> io::Result<()> {
        file.set_len(len)
    }

    /// Does not inspect the handle: always `Ok(false)`.
    pub(super) fn is_append_only(_file: &File) -> io::Result<bool> {
        Ok(false)
    }
}

#[cfg(windows)]
mod sys {
    //! Windows positioned I/O.
    //!
    //! `seek_read` and `seek_write` read and write at explicit offsets; unlike
    //! Unix `pread`/`pwrite`, they leave the file cursor after the bytes
    //! transferred.

    use bytes::Buf;
    use std::fs::File;
    use std::io;
    use std::mem::MaybeUninit;
    use std::os::windows::fs::FileExt;

    /// Initializes every byte of `dst` from `file`, starting at `offset`.
    ///
    /// Calls `ReadFile` with the destination's raw pointer, so no `&mut [u8]`
    /// is formed over uninitialized memory. As with `seek_read`, the file
    /// cursor ends after the last byte read.
    pub(super) fn read_exact_at(
        file: &File,
        dst: &mut [MaybeUninit<u8>],
        offset: u64,
    ) -> io::Result<()> {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Foundation::ERROR_HANDLE_EOF;
        use windows_sys::Win32::Storage::FileSystem::ReadFile;
        use windows_sys::Win32::System::IO::{OVERLAPPED, OVERLAPPED_0, OVERLAPPED_0_0};

        // NTFS file sizes are stored as LARGE_INTEGER (i64); the last byte of
        // the range must not exceed i64::MAX or ReadFile hits the NTFS ceiling.
        super::validate_range(offset, dst.len(), i64::MAX as u64, usize::MAX)?;

        super::read_exact_at_loop(dst, offset, |dst, offset| {
            let count = dst.len().min(u32::MAX as usize) as u32;
            // `mut` required: ReadFile writes Internal and InternalHigh on
            // every synchronous completion.
            let mut overlapped = OVERLAPPED {
                Internal: 0,
                InternalHigh: 0,
                Anonymous: OVERLAPPED_0 {
                    Anonymous: OVERLAPPED_0_0 {
                        Offset: offset as u32,
                        OffsetHigh: (offset >> 32) as u32,
                    },
                },
                hEvent: std::ptr::null_mut(),
            };
            let mut bytes_read: u32 = 0;
            // SAFETY: `dst` is valid for writes of `count <= dst.len()` bytes,
            // and the handle is borrowed from `file` for the call. On a
            // synchronous handle, a non-null OVERLAPPED reads from its offset
            // and the call returns once the read completes.
            let ok = unsafe {
                ReadFile(
                    file.as_raw_handle(),
                    dst.as_mut_ptr().cast(),
                    count,
                    &mut bytes_read,
                    &mut overlapped,
                )
            };
            if ok == 0 {
                let err = io::Error::last_os_error();
                // On a synchronous handle with a non-null OVERLAPPED, EOF is
                // reported as FALSE + ERROR_HANDLE_EOF. Normalize to Ok(0)
                // so the loop emits UnexpectedEof like Unix.
                if err.raw_os_error() == Some(ERROR_HANDLE_EOF as i32) {
                    Ok(0)
                } else {
                    Err(err)
                }
            } else {
                Ok(bytes_read as usize)
            }
        })
    }

    pub(super) fn write_all_at(file: &File, buf: &mut impl Buf, offset: u64) -> io::Result<()> {
        super::write_all_at_loop(buf, offset, |buf, offset| {
            file.seek_write(buf.chunk(), offset)
        })
    }

    pub(super) fn preallocate(file: &File, len: u64) -> io::Result<()> {
        // Windows has no native fallocate equivalent. set_len calls
        // SetEndOfFile which extends the file logical size; matches the
        // macOS path. On both platforms preallocation is best-effort
        // length-setting without disk-space reservation; only Linux's
        // posix_fallocate guarantees ENOSPC at preallocate time.
        file.set_len(len)
    }

    /// Reports whether `file`'s handle was granted `FILE_APPEND_DATA` without
    /// `FILE_WRITE_DATA`.
    ///
    /// Windows has no `O_APPEND` flag: append mode is a property of the
    /// access a handle was granted. std's `OpenOptions::append` requests
    /// `FILE_GENERIC_WRITE & !FILE_WRITE_DATA`, which keeps
    /// `FILE_APPEND_DATA`. Every write through a handle that has
    /// `FILE_APPEND_DATA` but not `FILE_WRITE_DATA` goes to the end of the
    /// file, whatever offset it names, and resizing the file through such a
    /// handle fails with access denied. A handle that has `FILE_WRITE_DATA`
    /// writes at the offsets it names, whether or not it also has
    /// `FILE_APPEND_DATA`.
    ///
    /// The granted access is read with `NtQueryInformationFile` for
    /// `FileAccessInformation`. A query that does not return
    /// `STATUS_SUCCESS` is reported as the equivalent Win32 error.
    pub(super) fn is_append_only(file: &File) -> io::Result<bool> {
        use std::mem::MaybeUninit;
        use std::os::windows::io::AsRawHandle;

        use windows_sys::Wdk::Storage::FileSystem::{
            FileAccessInformation, NtQueryInformationFile, FILE_ACCESS_INFORMATION,
        };
        use windows_sys::Win32::Foundation::{RtlNtStatusToDosError, STATUS_SUCCESS};
        use windows_sys::Win32::Storage::FileSystem::{FILE_APPEND_DATA, FILE_WRITE_DATA};
        use windows_sys::Win32::System::IO::IO_STATUS_BLOCK;

        let mut io_status = MaybeUninit::<IO_STATUS_BLOCK>::uninit();
        let mut info = FILE_ACCESS_INFORMATION { AccessFlags: 0 };
        // SAFETY: the handle comes from `file`, which is borrowed for the
        // whole call, so it stays open and valid. `io_status` is writable
        // storage for one IO_STATUS_BLOCK. `info` is a local
        // FILE_ACCESS_INFORMATION, so it is properly sized and aligned for
        // the FileAccessInformation class, and the length passed is its size.
        let status = unsafe {
            NtQueryInformationFile(
                file.as_raw_handle(),
                io_status.as_mut_ptr(),
                std::ptr::from_mut(&mut info).cast(),
                std::mem::size_of::<FILE_ACCESS_INFORMATION>() as u32,
                FileAccessInformation,
            )
        };
        if status != STATUS_SUCCESS {
            // SAFETY: RtlNtStatusToDosError only maps its argument to a
            // Win32 error code.
            let code = unsafe { RtlNtStatusToDosError(status) };
            return Err(io::Error::from_raw_os_error(code as i32));
        }
        let access = info.AccessFlags;
        Ok((access & FILE_APPEND_DATA) != 0 && (access & FILE_WRITE_DATA) == 0)
    }
}

#[cfg(target_os = "wasi")]
mod sys {
    //! WASI positioned I/O and file identity through rustix.
    //!
    //! std's `FileExt` positioned reads and writes are unstable on WASI, and
    //! same-file supports only Unix and Windows.

    use bytes::Buf;
    use std::fs::File;
    use std::io;
    use std::mem::MaybeUninit;
    use std::path::Path;

    /// Identity of the file a path names.
    ///
    /// Opens the path, following symbolic links, and identifies the file by
    /// the device and inode `fstat` reports for the open descriptor. As with
    /// `same_file::Handle`, the descriptor stays open for the handle's
    /// lifetime, so the identity cannot be reused by another file while it is
    /// compared.
    #[derive(Debug)]
    pub(crate) struct Handle {
        _file: File,
        dev: u64,
        ino: u64,
    }

    impl PartialEq for Handle {
        fn eq(&self, other: &Self) -> bool {
            (self.dev, self.ino) == (other.dev, other.ino)
        }
    }

    impl Eq for Handle {}

    impl Handle {
        /// Opens `path` and reads the identity of the file it names.
        ///
        /// Returns the error from opening the path or from `fstat`.
        pub(crate) fn from_path(path: impl AsRef<Path>) -> io::Result<Self> {
            let file = File::open(path)?;
            let stat = rustix::fs::fstat(&file)?;
            Ok(Self {
                _file: file,
                dev: stat.st_dev,
                ino: stat.st_ino,
            })
        }
    }

    /// Initializes every byte of `dst` from `file`, starting at `offset`,
    /// without changing the file cursor.
    ///
    /// `rustix::io::pread` reads into `&mut [MaybeUninit<u8>]` and returns the
    /// initialized prefix.
    pub(super) fn read_exact_at(
        file: &File,
        dst: &mut [MaybeUninit<u8>],
        offset: u64,
    ) -> io::Result<()> {
        super::validate_off_t_range(offset, dst.len())?;
        super::read_exact_at_loop(dst, offset, |dst, offset| {
            let (initialized, _) = rustix::io::pread(file, dst, offset)?;
            Ok(initialized.len())
        })
    }

    pub(super) fn write_all_at(file: &File, buf: &mut impl Buf, offset: u64) -> io::Result<()> {
        super::validate_off_t_range(offset, buf.remaining())?;
        super::write_all_at_loop(buf, offset, |buf, offset| {
            Ok(rustix::io::pwrite(file, buf.chunk(), offset)?)
        })
    }

    pub(super) fn preallocate(file: &File, len: u64) -> io::Result<()> {
        file.set_len(len)
    }

    /// Reports whether the descriptor's status flags include `O_APPEND`.
    pub(super) fn is_append_only(file: &File) -> io::Result<bool> {
        let flags = rustix::fs::fcntl_getfl(file)?;
        Ok(flags.contains(rustix::fs::OFlags::APPEND))
    }
}

#[cfg(not(any(unix, windows, target_os = "wasi")))]
mod sys {
    //! Fallbacks for platforms without positioned filesystem operations.

    use bytes::Buf;
    use std::fs::File;
    use std::io;
    use std::mem::MaybeUninit;

    pub(super) fn read_exact_at(
        _file: &File,
        _dst: &mut [MaybeUninit<u8>],
        _offset: u64,
    ) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "positioned reads not supported on this platform",
        ))
    }

    pub(super) fn write_all_at(_file: &File, _buf: &mut impl Buf, _offset: u64) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "positioned writes not supported on this platform",
        ))
    }

    pub(super) fn preallocate(_file: &File, _len: u64) -> io::Result<()> {
        Ok(())
    }

    /// Does not inspect the handle: always `Ok(false)`.
    pub(super) fn is_append_only(_file: &File) -> io::Result<bool> {
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ByteSize;
    use std::io::IoSlice;
    use std::path::Path;
    use std::task::{Context, Waker};

    use bytes::Bytes;
    use bytes_utils::SegmentedBuf;

    use crate::config::MemoryBudgetConfig;
    use crate::io::PartBuffer;
    use crate::memory::BufferPool;

    fn test_pool() -> BufferPool {
        BufferPool::builder()
            .memory_budget(MemoryBudgetConfig::Limit(ByteSize::new(1024 * 1024)))
            .build()
            .unwrap()
    }

    /// Opens `path` as an upload source.
    fn open_handle(path: &Path) -> FileHandle {
        let file = File::open(path).unwrap();
        let metadata = file.metadata().unwrap();
        FileHandle::new(file, &metadata)
    }

    /// Sets the modification time of the file at `path` to `seconds` after the
    /// epoch.
    fn set_modified(path: &Path, seconds: u64) {
        std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(seconds))
            .unwrap();
    }

    #[test]
    fn file_handle_accepts_an_unchanged_file() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(tmp.path(), b"contents").unwrap();
        let handle = open_handle(tmp.path());
        assert_eq!(handle.len_at_open(), 8);
        handle.validate().unwrap();
    }

    #[test]
    fn file_handle_rejects_growth_and_truncation() {
        for contents in [&b"contents and more"[..], &b"cont"[..]] {
            let tmp = tempfile::NamedTempFile::new().unwrap();
            std::fs::write(tmp.path(), b"contents").unwrap();
            let handle = open_handle(tmp.path());

            std::fs::write(tmp.path(), contents).unwrap();

            let error = handle.validate().unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
            assert!(
                error
                    .to_string()
                    .contains(&format!("size changed from 8 to {} bytes", contents.len())),
                "{error}"
            );
        }
    }

    #[test]
    fn file_handle_rejects_a_same_size_rewrite() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(tmp.path(), b"original").unwrap();
        set_modified(tmp.path(), 1_000_000);
        let handle = open_handle(tmp.path());

        // The same size, with a later modification time set explicitly so the
        // test does not depend on the filesystem's timestamp resolution.
        std::fs::write(tmp.path(), b"replaced").unwrap();
        set_modified(tmp.path(), 2_000_000);

        let error = handle.validate().unwrap_err();
        assert!(
            error.to_string().contains("modification time changed"),
            "{error}"
        );
    }

    #[cfg_attr(miri, ignore)]
    #[test]
    fn file_handle_reports_a_short_read_from_a_shrunk_file_as_the_change() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(tmp.path(), b"contents").unwrap();
        let handle = open_handle(tmp.path());
        std::fs::write(tmp.path(), b"cont").unwrap();

        let pool = test_pool();
        let mut buffer = PartBuffer::new(&pool, 8);
        let mut cx = Context::from_waker(Waker::noop());
        assert!(buffer.poll_acquire(&mut cx, 8).is_ready());
        let error = handle.read_exact_at(&mut buffer, 0).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(
            error.to_string().contains("size changed from 8 to 4 bytes"),
            "{error}"
        );
    }

    #[test]
    fn source_changed_is_found_through_wrapping_errors() {
        #[derive(Debug)]
        struct Wrapper(io::Error);
        impl std::fmt::Display for Wrapper {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("dispatch failure")
            }
        }
        impl std::error::Error for Wrapper {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }

        let changed = Wrapper(source_changed_size(8, 9));
        assert!(reports_source_changed(&changed));
        let other = Wrapper(io::Error::new(io::ErrorKind::InvalidData, "other"));
        assert!(!reports_source_changed(&other));
    }

    #[test]
    #[cfg(unix)]
    fn file_handle_follows_the_open_file_when_the_path_is_replaced() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("source");
        let replacement = directory.path().join("replacement");
        std::fs::write(&path, b"original").unwrap();
        let handle = open_handle(&path);

        std::fs::write(&replacement, b"a longer replacement").unwrap();
        std::fs::rename(&replacement, &path).unwrap();

        handle.validate().unwrap();
    }

    fn buf_prefix(buf: &impl Buf, limit: usize) -> Vec<u8> {
        let mut slices = [IoSlice::new(&[]); 8];
        let count = buf.chunks_vectored(&mut slices);
        let mut remaining = limit.min(buf.remaining());
        let mut out = Vec::with_capacity(remaining);
        for slice in &slices[..count] {
            let count = remaining.min(slice.len());
            out.extend_from_slice(&slice[..count]);
            remaining -= count;
            if remaining == 0 {
                break;
            }
        }
        out
    }

    #[test]
    fn read_exact_loop_retries_interrupts_and_short_reads() {
        let source = b"0123456789";
        let mut dst = [MaybeUninit::<u8>::uninit(); 5];
        let mut calls = 0usize;
        let mut offsets = Vec::new();

        read_exact_at_loop(&mut dst, 3, |dst, offset| {
            offsets.push(offset);
            calls += 1;
            if calls == 1 {
                return Err(io::Error::from(io::ErrorKind::Interrupted));
            }
            let count = match calls {
                2 => 2,
                3 => 1,
                _ => dst.len(),
            };
            let start = offset as usize;
            for (i, byte) in dst[..count].iter_mut().enumerate() {
                byte.write(source[start + i]);
            }
            Ok(count)
        })
        .unwrap();

        // SAFETY: the loop returned `Ok`, so every byte of `dst` was written.
        let read = dst.map(|byte| unsafe { byte.assume_init() });
        assert_eq!(&read, b"34567");
        assert_eq!(offsets, [3, 3, 5, 6]);
    }

    #[test]
    fn read_exact_loop_reports_unexpected_eof_after_partial_progress() {
        let mut dst = [MaybeUninit::<u8>::uninit(); 4];
        let mut calls = 0usize;

        let error = read_exact_at_loop(&mut dst, 0, |dst, _| {
            calls += 1;
            if calls == 1 {
                dst[0].write(b'a');
                dst[1].write(b'b');
                Ok(2)
            } else {
                Ok(0)
            }
        })
        .unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
        assert_eq!(calls, 2);
        assert_eq!(unsafe { dst[0].assume_init() }, b'a');
        assert_eq!(unsafe { dst[1].assume_init() }, b'b');
    }

    #[test]
    fn write_all_loop_retries_interrupts_and_advances_segmented_input() {
        let mut input = SegmentedBuf::new();
        input.push(Bytes::from_static(b"ab"));
        input.push(Bytes::from_static(b"cdef"));
        input.push(Bytes::from_static(b"ghi"));
        let mut output = vec![0u8; 4];
        let mut calls = 0usize;
        let mut offsets = Vec::new();

        write_all_at_loop(&mut input, 4, |buf, offset| {
            offsets.push(offset);
            calls += 1;
            if calls == 1 {
                return Err(io::Error::from(io::ErrorKind::Interrupted));
            }
            let limit = match calls {
                2 => 2,
                3 => 3,
                _ => usize::MAX,
            };
            let bytes = buf_prefix(buf, limit);
            let start = offset as usize;
            output.resize(start + bytes.len(), 0);
            output[start..].copy_from_slice(&bytes);
            Ok(bytes.len())
        })
        .unwrap();

        assert_eq!(input.remaining(), 0);
        assert_eq!(&output[..4], &[0; 4]);
        assert_eq!(&output[4..], b"abcdefghi");
        assert_eq!(offsets, [4, 4, 6, 9]);
    }

    #[test]
    fn write_all_loop_preserves_partial_progress_on_error() {
        let mut input = Bytes::from_static(b"abcdef");
        let mut calls = 0usize;
        let mut offsets = Vec::new();

        let error = write_all_at_loop(&mut input, 10, |buf, offset| {
            offsets.push(offset);
            calls += 1;
            if calls == 1 {
                assert_eq!(buf_prefix(buf, 2), b"ab");
                Ok(2)
            } else {
                Err(io::Error::other("injected write failure"))
            }
        })
        .unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::Other);
        assert_eq!(input.as_ref(), b"cdef");
        assert_eq!(offsets, [10, 12]);
    }

    #[test]
    fn write_all_loop_rejects_zero_progress() {
        let mut input = Bytes::from_static(b"payload");
        let error = write_all_at_loop(&mut input, 0, |_, _| Ok(0)).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::WriteZero);
        assert_eq!(input.as_ref(), b"payload");
    }

    #[cfg(unix)]
    #[test]
    fn write_all_at_rejects_unrepresentable_unix_offset() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let mut input = Bytes::from_static(b"x");

        let error = write_all_at(tmp.as_file(), &mut input, u64::MAX).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(input.as_ref(), b"x");
        assert_eq!(tmp.as_file().metadata().unwrap().len(), 0);
    }

    #[cfg(any(unix, windows))]
    #[cfg_attr(miri, ignore)] // the Miri build does not inspect the handle
    #[test]
    fn is_append_only_detects_append_mode() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("out.bin");

        let append = File::options()
            .append(true)
            .create(true)
            .open(&path)
            .unwrap();
        assert!(is_append_only(&append).unwrap());
        // `append(true)` already implies write access, so std ignores
        // `write(true)` beside it. The pair is checked because callers write
        // it, and must still be reported as append mode.
        let mut write_append = File::options();
        write_append.write(true);
        let write_append = write_append.append(true).open(&path).unwrap();
        assert!(is_append_only(&write_append).unwrap());
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)] // the Miri build does not inspect the handle
    #[test]
    fn is_append_only_detects_append_flag_set_after_open() {
        use nix::fcntl::{fcntl, FcntlArg, OFlag};
        use std::os::unix::io::AsFd;

        let dir = tempfile::tempdir().unwrap();
        let file = File::create(dir.path().join("out.bin")).unwrap();
        assert!(!is_append_only(&file).unwrap());

        let flags = OFlag::from_bits_truncate(fcntl(file.as_fd(), FcntlArg::F_GETFL).unwrap());
        fcntl(file.as_fd(), FcntlArg::F_SETFL(flags | OFlag::O_APPEND)).unwrap();

        assert!(is_append_only(&file).unwrap());
    }

    #[cfg(any(unix, windows))]
    #[cfg_attr(miri, ignore)] // the Miri build does not inspect the handle
    #[test]
    fn is_append_only_is_false_for_positional_handles() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("out.bin");

        let created = File::create(&path).unwrap();
        assert!(!is_append_only(&created).unwrap());
        let read_write = File::options().read(true).write(true).open(&path).unwrap();
        assert!(!is_append_only(&read_write).unwrap());
        let read_only = File::open(&path).unwrap();
        assert!(!is_append_only(&read_only).unwrap());
    }

    #[test]
    fn read_exact_at_initializes_pooled_runs() {
        let pool = test_pool();
        let part_size = pool.carrier_size() * 2 + 37;
        let data = (0..part_size)
            .map(|index| (index % 251) as u8)
            .collect::<Vec<_>>();
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        std::io::Write::write_all(&mut tmp, &data).unwrap();
        let mut buffer = PartBuffer::new(&pool, part_size);
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert!(buffer.poll_acquire(&mut cx, part_size).is_ready());

        read_exact_at(tmp.as_file(), &mut buffer, 0).unwrap();
        let mut frozen = buffer.freeze();
        assert_eq!(frozen.copy_to_bytes(frozen.remaining()).as_ref(), data);
        assert_eq!(pool.metrics().in_use_bytes(), 0);
    }

    /// Reads into memory that starts uninitialized, so Miri (with recursive
    /// validation) rejects any `&mut [u8]` formed over the destination before
    /// the read. Covers a read from a nonzero offset and a range that runs past
    /// the end of the file.
    // ref: RUST-1681
    #[cfg(any(unix, windows, target_os = "wasi"))]
    #[test]
    fn positioned_read_fills_uninitialized_memory_and_reports_eof() {
        let data = (0..64u8).collect::<Vec<_>>();
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        std::io::Write::write_all(&mut tmp, &data).unwrap();

        let mut dst = [MaybeUninit::<u8>::uninit(); 40];
        sys::read_exact_at(tmp.as_file(), &mut dst, 11).unwrap();
        // SAFETY: `read_exact_at` returned `Ok`, so every byte is initialized.
        let read = dst.map(|byte| unsafe { byte.assume_init() });
        assert_eq!(&read[..], &data[11..51]);

        // `sys::read_exact_at` returns `Ok` only once every byte of `dst` has
        // been written, and `read_exact_at` relies on that to publish the run
        // to the `PartBuffer` as initialized data. A file that ends before
        // `dst` is full must therefore be an error, not a short success:
        // a short `Ok` would publish the unwritten tail as file contents.
        //
        // 40 bytes are requested at offset 29 of the 64-byte file, so only 35
        // exist. The first `pread` returns those 35, the next returns 0 at end
        // of file, and the call fails with `UnexpectedEof`. `dst` is only
        // partly written, so the test does not read it.
        let mut dst = [MaybeUninit::<u8>::uninit(); 40];
        let error = sys::read_exact_at(tmp.as_file(), &mut dst, 29).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
    }

    /// The Unix read path validates against `off64_t::MAX` before calling
    /// `pread64`. A `u64::MAX` offset exceeds that ceiling even on 64-bit
    /// targets and must be rejected without touching the file.
    #[cfg(unix)]
    #[test]
    fn read_exact_at_rejects_unrepresentable_unix_offset() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let mut dst = [MaybeUninit::<u8>::uninit(); 1];

        let error = sys::read_exact_at(tmp.as_file(), &mut dst, u64::MAX).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }

    /// The Windows read path validates against `i64::MAX` (the NTFS
    /// `LARGE_INTEGER` ceiling) before calling `ReadFile`. A `u64::MAX` offset
    /// sits above that ceiling and must be rejected.
    #[cfg(windows)]
    #[test]
    fn read_exact_at_rejects_unrepresentable_windows_offset() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let mut dst = [MaybeUninit::<u8>::uninit(); 1];

        let error = sys::read_exact_at(tmp.as_file(), &mut dst, u64::MAX).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn write_all_at_single_segment() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.bin");
        let file = File::create(&path).unwrap();

        let data = Bytes::from_static(b"hello world");
        let mut seg = SegmentedBuf::new();
        seg.push(data);

        write_all_at(&file, &mut seg, 0).unwrap();
        drop(file);

        let contents = std::fs::read(&path).unwrap();
        assert_eq!(contents, b"hello world");
    }

    #[test]
    fn write_all_at_multiple_segments() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.bin");
        let file = File::create(&path).unwrap();

        let mut seg = SegmentedBuf::new();
        seg.push(Bytes::from_static(b"aaa"));
        seg.push(Bytes::from_static(b"bbb"));
        seg.push(Bytes::from_static(b"ccc"));

        write_all_at(&file, &mut seg, 0).unwrap();
        drop(file);

        let contents = std::fs::read(&path).unwrap();
        assert_eq!(contents, b"aaabbbccc");
    }

    #[test]
    fn write_all_at_nonzero_offset() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.bin");
        let file = File::create(&path).unwrap();

        // Write at offset 0
        let mut seg0 = SegmentedBuf::new();
        seg0.push(Bytes::from_static(b"AAAA"));
        write_all_at(&file, &mut seg0, 0).unwrap();

        // Write at offset 4
        let mut seg1 = SegmentedBuf::new();
        seg1.push(Bytes::from_static(b"BBBB"));
        write_all_at(&file, &mut seg1, 4).unwrap();

        drop(file);

        let contents = std::fs::read(&path).unwrap();
        assert_eq!(contents, b"AAAABBBB");
    }

    #[test]
    fn write_all_at_out_of_order() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.bin");
        let file = File::create(&path).unwrap();

        // Write second chunk first
        let mut seg1 = SegmentedBuf::new();
        seg1.push(Bytes::from_static(b"BBBB"));
        write_all_at(&file, &mut seg1, 4).unwrap();

        // Write first chunk second
        let mut seg0 = SegmentedBuf::new();
        seg0.push(Bytes::from_static(b"AAAA"));
        write_all_at(&file, &mut seg0, 0).unwrap();

        drop(file);

        let contents = std::fs::read(&path).unwrap();
        assert_eq!(contents, b"AAAABBBB");
    }

    #[test]
    fn write_all_at_empty_buf() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.bin");
        let file = File::create(&path).unwrap();

        let mut seg = SegmentedBuf::<Bytes>::new();
        write_all_at(&file, &mut seg, 0).unwrap();
        drop(file);

        let contents = std::fs::read(&path).unwrap();
        assert!(contents.is_empty());
    }

    /// More segments than a single pwritev call can handle (128 IoSlice limit).
    /// Exercises the loop that issues multiple system calls.
    #[test]
    fn write_all_at_exceeds_io_slice_limit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.bin");
        let file = File::create(&path).unwrap();

        let num_segments = 192;
        let segment_size = 4096;
        let mut seg = SegmentedBuf::new();
        let mut expected = Vec::with_capacity(num_segments * segment_size);
        for i in 0..num_segments {
            let byte = (i % 256) as u8;
            let data = vec![byte; segment_size];
            expected.extend_from_slice(&data);
            seg.push(Bytes::from(data));
        }

        write_all_at(&file, &mut seg, 0).unwrap();
        drop(file);

        let contents = std::fs::read(&path).unwrap();
        assert_eq!(contents.len(), expected.len());
        assert_eq!(contents, expected);
    }

    /// Two 8MB writes at different offsets, each composed of many small segments.
    #[cfg_attr(miri, ignore)] // 16MB through miri's interpreter is too slow
    #[test]
    fn write_all_at_large_parts_at_offsets() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.bin");
        let file = File::create(&path).unwrap();

        let part_size: usize = 8 * 1024 * 1024;
        let segment_size: usize = 16 * 1024;
        let num_segments = part_size / segment_size;

        let mut seg0 = SegmentedBuf::new();
        for _ in 0..num_segments {
            seg0.push(Bytes::from(vec![0xAA; segment_size]));
        }
        write_all_at(&file, &mut seg0, 0).unwrap();

        let mut seg1 = SegmentedBuf::new();
        for _ in 0..num_segments {
            seg1.push(Bytes::from(vec![0xBB; segment_size]));
        }
        write_all_at(&file, &mut seg1, part_size as u64).unwrap();

        drop(file);

        let contents = std::fs::read(&path).unwrap();
        assert_eq!(contents.len(), part_size * 2);
        assert!(contents[..part_size].iter().all(|&b| b == 0xAA));
        assert!(contents[part_size..].iter().all(|&b| b == 0xBB));
    }

    #[test]
    fn preallocate_sets_file_size() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("prealloc.bin");
        let file = File::create(&path).unwrap();

        let len = 1024 * 1024; // 1 MB
        preallocate(&file, len).unwrap();

        let meta = std::fs::metadata(&path).unwrap();
        assert_eq!(meta.len(), len);
    }

    /// Writes through the returned handle and checks the bytes land at the
    /// returned path, so the handle is known to refer to that file.
    fn assert_handle_writes_path(mut file: std::fs::File, path: &Path) {
        std::io::Write::write_all(&mut file, b"object").unwrap();
        drop(file);
        assert_eq!(std::fs::read(path).unwrap(), b"object");
    }

    #[test]
    fn create_first_new_leaves_existing_file_and_uses_next_candidate() {
        let dir = tempfile::tempdir().unwrap();
        let existing = dir.path().join("taken");
        std::fs::write(&existing, b"CUSTOMER").unwrap();
        let free = dir.path().join("free");

        let (file, path) =
            create_first_new([existing.clone(), existing.clone(), free.clone()]).unwrap();

        assert_eq!(path, free);
        assert_handle_writes_path(file, &path);
        assert_eq!(std::fs::read(&existing).unwrap(), b"CUSTOMER");
    }

    #[cfg(unix)]
    #[test]
    fn create_first_new_does_not_follow_symlink_at_candidate() {
        let dir = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let target = outside.path().join("victim.txt");
        std::fs::write(&target, b"VICTIM").unwrap();
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let free = dir.path().join("free");

        let (file, path) = create_first_new([link.clone(), free.clone()]).unwrap();

        assert_eq!(path, free);
        assert_handle_writes_path(file, &path);
        assert_eq!(std::fs::read(&target).unwrap(), b"VICTIM");
        assert!(link.symlink_metadata().unwrap().file_type().is_symlink());
    }

    #[test]
    fn create_first_new_fails_when_every_candidate_exists() {
        let dir = tempfile::tempdir().unwrap();
        let taken: Vec<PathBuf> = (0u8..3)
            .map(|i| {
                let path = dir.path().join(format!("taken-{i}"));
                std::fs::write(&path, [i]).unwrap();
                path
            })
            .collect();

        let error = create_first_new(taken.clone()).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert!(error.to_string().contains("(3 tried)"), "{error}");
        for (i, path) in taken.iter().enumerate() {
            assert_eq!(std::fs::read(path).unwrap(), [i as u8]);
        }
    }
}
