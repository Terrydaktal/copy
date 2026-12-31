//! Low-level local filesystem operations used by transfer workers.
//!
//! The engine handles data movement and metadata preservation only; planning,
//! collision decisions, progress policy, and cleanup remain in their modules.

mod backup;
pub(crate) use backup::stage_backup_tree;
mod verify;
pub(crate) use verify::*;
mod data;
pub(crate) use data::*;
mod publication;
pub(crate) use publication::*;
#[cfg(test)]
mod tests;

use crate::domain::{ManifestDirTimeEntry, MediaKind};
use crate::plan::map_dir_dest_relative_path;
use crate::runtime::copy_chunk_bytes_for_file;
use filetime::FileTime;
use sha2::{Digest, Sha256};
use std::ffi::{CString, OsStr};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{symlink, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Once;
use tempfile::TempPath;

static INTERRUPTED: AtomicBool = AtomicBool::new(false);
static INSTALL_INTERRUPT_HANDLER: Once = Once::new();

#[cfg(feature = "diagnostic-hooks")]
pub(crate) fn run_test_hook(name: &str, path: &Path) {
    if std::env::var("COPY_RS_TEST_CRASH_AT").as_deref() == Ok(name) {
        // Test-only failpoint: preserve the exact on-disk state at this
        // publication boundary by deliberately skipping destructors.
        unsafe { nix::libc::_exit(86) }
    }
    let Ok(hook) = std::env::var("COPY_RS_TEST_HOOK") else {
        return;
    };
    let mut command = std::process::Command::new(hook);
    command.env("COPY_RS_TEST_HOOK_POINT", name);
    command.env("COPY_RS_TEST_HOOK_PATH", path);
    let _ = command.status();
}

#[cfg(not(feature = "diagnostic-hooks"))]
#[inline(always)]
pub(crate) fn run_test_hook(_name: &str, _path: &Path) {}

#[cfg(feature = "diagnostic-hooks")]
fn mark_test_transfer_started(destination: &Path) {
    let Some(marker) = std::env::var_os("COPY_RS_TEST_TRANSFER_MARKER") else {
        return;
    };
    let _ = fs::write(marker, destination.as_os_str().as_bytes());
    if let Some(milliseconds) = std::env::var("COPY_RS_TEST_TRANSFER_PAUSE_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
    {
        std::thread::sleep(std::time::Duration::from_millis(milliseconds));
    }
}

#[cfg(not(feature = "diagnostic-hooks"))]
#[inline(always)]
fn mark_test_transfer_started(_destination: &Path) {}

#[cfg(unix)]
extern "C" fn handle_interrupt(_: nix::libc::c_int) {
    INTERRUPTED.store(true, Ordering::Relaxed);
}

pub(crate) fn install_interrupt_handler() {
    INSTALL_INTERRUPT_HANDLER.call_once(|| {
        #[cfg(unix)]
        unsafe {
            let handler = handle_interrupt as *const () as nix::libc::sighandler_t;
            let _ = nix::libc::signal(nix::libc::SIGINT, handler);
            let _ = nix::libc::signal(nix::libc::SIGTERM, handler);
        }
    });
}

pub(crate) fn interrupted() -> bool {
    INTERRUPTED.load(Ordering::Relaxed)
}

fn cancellation() -> Option<&'static AtomicBool> {
    Some(&INTERRUPTED)
}

pub(crate) fn open_source_noatime(path: &Path) -> io::Result<File> {
    open_source_with_flags(path, nix::libc::O_NONBLOCK | nix::libc::O_NOFOLLOW)
}

pub(super) fn open_source_with_flags(path: &Path, flags: i32) -> io::Result<File> {
    match OpenOptions::new()
        .read(true)
        .custom_flags(nix::libc::O_NOATIME | flags)
        .open(path)
    {
        Ok(file) => Ok(file),
        Err(err)
            if matches!(
                err.raw_os_error(),
                Some(code)
                    if matches!(
                        code,
                        nix::libc::EPERM
                            | nix::libc::EACCES
                            | nix::libc::EINVAL
                            | nix::libc::EOPNOTSUPP
                    )
            ) =>
        {
            OpenOptions::new().read(true).custom_flags(flags).open(path)
        }
        Err(err) => Err(err),
    }
}

/// Prove that every regular source selected by the transfer plan can be opened
/// before any destination writes begin. Metadata scans alone cannot detect an
/// unreadable file because `stat(2)` does not require read access to its data.
pub(crate) fn preflight_source_file_reads(paths: &[PathBuf]) -> Vec<(PathBuf, String)> {
    paths
        .iter()
        .filter_map(|path| {
            open_source_noatime(path)
                .err()
                .map(|error| (path.clone(), error.to_string()))
        })
        .collect()
}

pub(crate) fn ensure_no_symlink_ancestors(path: &Path) -> io::Result<()> {
    let mut current = if path.is_absolute() {
        PathBuf::from("/")
    } else {
        PathBuf::from(".")
    };
    for component in path.components() {
        match component {
            std::path::Component::RootDir | std::path::Component::CurDir => continue,
            std::path::Component::ParentDir => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "parent traversal is not allowed for transfer paths",
                ));
            }
            std::path::Component::Normal(name) => current.push(name),
            std::path::Component::Prefix(_) => continue,
        }
        match fs::symlink_metadata(&current) {
            Ok(meta) if meta.file_type().is_symlink() => {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("symlink ancestor is not allowed: {}", current.display()),
                ));
            }
            Ok(meta) if !meta.is_dir() => {
                return Err(io::Error::new(
                    io::ErrorKind::NotADirectory,
                    format!("path ancestor is not a directory: {}", current.display()),
                ));
            }
            Ok(_) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "android"))]
use fsx::delete::Directory as PhysicalDirectory;

pub(crate) fn apply_file_metadata_fd(file: &File, meta: &fs::Metadata) -> io::Result<()> {
    let mode = meta.mode() & 0o7777;
    if unsafe { nix::libc::fchmod(file.as_raw_fd(), mode as nix::libc::mode_t) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let times = [
        nix::libc::timespec {
            tv_sec: meta.atime(),
            tv_nsec: meta.atime_nsec(),
        },
        nix::libc::timespec {
            tv_sec: meta.mtime(),
            tv_nsec: meta.mtime_nsec(),
        },
    ];
    if unsafe { nix::libc::futimens(file.as_raw_fd(), times.as_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub(crate) fn copy_file_preserve_with_progress_buffer<F>(
    src: &Path,
    dst: &Path,
    media: MediaKind,
    reusable_buf: &mut Vec<u8>,
    on_bytes: F,
) -> io::Result<u64>
where
    F: FnMut(u64),
{
    copy_file_preserve_with_progress_buffer_inner(
        src,
        dst,
        media,
        reusable_buf,
        None,
        cancellation(),
        on_bytes,
    )
}

/// Identity of the inode we created, not a lookup of its name after publication.
pub(crate) type PublishedId = (u64, u64);

pub(crate) fn copy_file_preserve_atomic_with_progress_buffer<F>(
    src: &Path,
    dst: &Path,
    media: MediaKind,
    buffer: &mut Vec<u8>,
    follow_link: bool,
    verification: Option<&mut VerificationBuffers>,
    on_bytes: F,
) -> io::Result<Option<PublishedId>>
where
    F: FnMut(u64),
{
    if follow_link {
        copy_file_preserve_with_progress_buffer(src, dst, media, buffer, on_bytes)?;
        if let Some(buffers) = verification {
            verify_regular_file_pair_with_buffers(src, dst, buffers)?;
        }
        return Ok(None);
    }
    let parent = dst.parent().unwrap_or_else(|| Path::new("."));
    let prior = destination_state(dst)?;
    let (staged_file, mut staged) = create_staged_file(parent)?;
    let expected = staged_file.metadata()?;
    let copied = copy_file_preserve_with_progress_buffer_inner(
        src,
        staged.as_ref(),
        media,
        buffer,
        Some(staged_file),
        cancellation(),
        on_bytes,
    );
    run_test_hook("before-publication", dst);
    check_staged_name(&mut staged, &expected)?;
    copied?;
    if let Some(buffers) = verification {
        verify_regular_file_pair_with_buffers(src, staged.as_ref(), buffers)?;
    }
    publish_staged(staged, dst, prior)?;
    Ok(Some((expected.dev(), expected.ino())))
}

/// Keep the exclusive creation descriptor through the data and metadata writes.
/// On Linux/Android create relative to the checked parent capability, so a
/// swapped ancestor cannot redirect that creation to a different directory.
fn create_staged_file(parent: &Path) -> io::Result<(File, TempPath)> {
    let mut builder = tempfile::Builder::new();
    builder.prefix(".copy-rs-partial-");
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        use nix::fcntl::{openat, OFlag};
        use nix::sys::stat::Mode;
        let directory = match PhysicalDirectory::open_handle(parent) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                ensure_no_symlink_ancestors(parent)?;
                fs::create_dir_all(parent)?;
                PhysicalDirectory::open_handle(parent)?
            }
            result => result?,
        };
        let staged = builder.make_in(parent, |path| {
            let name = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
            let fd = openat(
                Some(directory.as_raw_fd()),
                Path::new(name),
                OFlag::O_RDWR
                    | OFlag::O_CREAT
                    | OFlag::O_EXCL
                    | OFlag::O_NOFOLLOW
                    | OFlag::O_CLOEXEC,
                Mode::S_IRUSR | Mode::S_IWUSR,
            )?;
            Ok(unsafe { File::from_raw_fd(fd) })
        })?;
        Ok(staged.into_parts())
    }
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    {
        ensure_no_symlink_ancestors(parent)?;
        fs::create_dir_all(parent)?;
        ensure_no_symlink_ancestors(parent)?;
        Ok(builder.tempfile_in(parent)?.into_parts())
    }
}

pub(crate) fn copy_file_preserve_with_progress_buffer_inner<F>(
    src: &Path,
    dst: &Path,
    media: MediaKind,
    reusable_buf: &mut Vec<u8>,
    staged_file: Option<File>,
    cancelled: Option<&AtomicBool>,
    mut on_bytes: F,
) -> io::Result<u64>
where
    F: FnMut(u64),
{
    if cancelled
        .map(|cancelled| cancelled.load(Ordering::Relaxed))
        .unwrap_or(false)
    {
        return Err(io::Error::new(io::ErrorKind::Interrupted, "copy cancelled"));
    }
    let meta = fs::symlink_metadata(src)?;
    if staged_file.is_none() {
        if let Some(parent) = dst.parent() {
            ensure_no_symlink_ancestors(parent)?;
            fs::create_dir_all(parent)?;
            ensure_no_symlink_ancestors(parent)?;
        }
    }
    let mut in_file = open_source_noatime(src)?;
    let opened = in_file.metadata()?;
    if !opened.is_file() || !super::rename::unchanged(&meta, &opened) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "source changed while opening",
        ));
    }
    let mut out_file = match staged_file {
        Some(file) => file,
        None => {
            let file = open_destination_for_update(dst)?;
            let target = file.metadata()?;
            if !target.is_file() || (target.dev(), target.ino()) == (opened.dev(), opened.ino()) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "destination is not a distinct regular file",
                ));
            }
            file.set_len(0)?;
            file
        }
    };
    mark_test_transfer_started(dst);
    advise_sequential(&in_file);

    let desired = copy_chunk_bytes_for_file(media, meta.len()).max(64 * 1024);
    let sparse = meta.blocks().saturating_mul(512) < meta.len();

    let total = if meta.len() > 0 && try_reflink(&in_file, &out_file) {
        on_bytes(meta.len());
        meta.len()
    } else if sparse {
        let buf = transfer_buffer(reusable_buf, desired);
        match copy_sparse_extents(
            &mut in_file,
            &mut out_file,
            meta.len(),
            buf,
            media,
            cancelled,
            &mut on_bytes,
        )? {
            Some(total) => total,
            None => {
                in_file.seek(SeekFrom::Start(0))?;
                out_file.set_len(0)?;
                out_file.seek(SeekFrom::Start(0))?;
                copy_buffered(
                    &mut in_file,
                    &mut out_file,
                    transfer_buffer(reusable_buf, desired),
                    media,
                    cancelled,
                    &mut on_bytes,
                )?
            }
        }
    } else {
        if meta.len() >= 64 * 1024 * 1024 {
            preallocate_keep_size(&out_file, meta.len());
        }
        match copy_file_range_all(&in_file, &out_file, meta.len(), cancelled, &mut on_bytes)? {
            Some(total) => total,
            None => {
                // copy_file_range_all permits fallback only before it copies
                // any bytes. The reservation leaves both offsets and EOF alone.
                copy_buffered(
                    &mut in_file,
                    &mut out_file,
                    transfer_buffer(reusable_buf, desired),
                    media,
                    cancelled,
                    &mut on_bytes,
                )?
            }
        }
    };

    out_file.flush()?;
    let after = in_file.metadata()?;
    if total != opened.len() || !super::rename::unchanged(&opened, &after) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "source changed during transfer",
        ));
    }
    apply_file_metadata_fd(&out_file, &meta)?;
    out_file.sync_all()?;
    advise_drop_cache(&in_file);
    Ok(total)
}

#[cfg(test)]
pub(crate) fn copy_file_preserve_with_progress_buf<F>(
    src: &Path,
    dst: &Path,
    buf_bytes: usize,
    on_bytes: F,
) -> io::Result<u64>
where
    F: FnMut(u64),
{
    let mut buf = vec![0u8; buf_bytes.max(64 * 1024)];
    copy_file_preserve_with_progress_buffer(src, dst, MediaKind::Other, &mut buf, on_bytes)
}

#[cfg(test)]
pub(crate) fn copy_file_preserve_with_progress<F>(
    src: &Path,
    dst: &Path,
    on_bytes: F,
) -> io::Result<u64>
where
    F: FnMut(u64),
{
    copy_file_preserve_with_progress_buf(src, dst, 1024 * 1024, on_bytes)
}

#[cfg(test)]
pub(crate) fn copy_file_preserve(src: &Path, dst: &Path) -> io::Result<u64> {
    copy_file_preserve_with_progress(src, dst, |_| {})
}

pub(crate) fn remove_path_local_if_exists(path: &Path) -> io::Result<()> {
    let name = path
        .file_name()
        .ok_or_else(|| io::Error::other("missing cleanup basename"))?;
    let parent = path.parent().unwrap_or(Path::new("."));
    let directory = match fsx::delete::Directory::open(parent) {
        Ok(dir) => dir,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    let leaf = directory.entry(name)?;
    match leaf.metadata() {
        Ok(meta) if meta.is_dir() => {
            directory.remove_tree(Path::new(name), fsx::delete::worker_budget(parent))
        }
        Ok(_) => leaf.unlink(),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

pub(crate) fn copy_symlink(src: &Path, dst: &Path) -> io::Result<()> {
    copy_symlink_atomic(src, dst)
}

pub(crate) fn copy_symlink_atomic(src: &Path, dst: &Path) -> io::Result<()> {
    let target = fs::read_link(src)?;
    let parent = dst.parent().unwrap_or_else(|| Path::new("."));
    ensure_no_symlink_ancestors(parent)?;
    fs::create_dir_all(parent)?;
    let prior = destination_state(dst)?;
    let mut staged = tempfile::Builder::new()
        .prefix(".copy-rs-partial-")
        .make_in(parent, |slot| symlink(&target, slot))?
        .into_temp_path();
    let expected = staged.symlink_metadata()?;
    run_test_hook("before-publication", dst);
    check_staged_name(&mut staged, &expected)?;
    publish_staged(staged, dst, prior)?;
    Ok(())
}

pub(crate) fn copy_hardlink_atomic(
    existing: &Path,
    id: PublishedId,
    dst: &Path,
    verify: Option<(&Path, &mut VerificationBuffers)>,
) -> io::Result<()> {
    let parent = dst.parent().unwrap_or_else(|| Path::new("."));
    ensure_no_symlink_ancestors(parent)?;
    fs::create_dir_all(parent)?;
    let prior = destination_state(dst)?;
    let expected = existing.symlink_metadata()?;
    if !expected.is_file() || (expected.dev(), expected.ino()) != id {
        return Err(io::Error::other(
            "hardlink anchor changed after publication",
        ));
    }
    let mut staged = tempfile::Builder::new()
        .prefix(".copy-rs-partial-")
        .make_in(parent, |slot| fs::hard_link(existing, slot))?
        .into_temp_path();
    run_test_hook("before-publication", dst);
    check_staged_name(&mut staged, &expected)?;
    if let Some((src, buffers)) = verify {
        verify_regular_file_pair_with_buffers(src, staged.as_ref(), buffers)?;
    }
    publish_staged(staged, dst, prior)?;
    Ok(())
}

pub(crate) fn ensure_directory_target(path: &Path, replace_conflict: bool) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        ensure_no_symlink_ancestors(parent)?;
    }
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_dir() => Ok(()),
        Ok(meta) if replace_conflict => {
            let rollback = reserve_existing(path, &meta, false)?;
            // create_dir_all would accept an unexpected replacement or a
            // link to a directory installed between rename and mkdir.
            if let Err(error) = fs::create_dir(path) {
                return Err(restore_or_retain(Some(&rollback), path, error));
            }
            rollback.finish(path)
        }
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "directory target is not a directory",
        )),
        Err(err) if err.kind() == io::ErrorKind::NotFound => fs::create_dir_all(path),
        Err(err) => Err(err),
    }
}

pub(crate) fn preserve_directory_times_tree<'a>(
    dst_base: &Path,
    include_root: bool,
    src_base: &OsStr,
    entries: impl IntoIterator<Item = &'a ManifestDirTimeEntry>,
) -> io::Result<()> {
    // Manifest entries are stored in postorder so child timestamps are set first.
    for entry in entries {
        let dst_dir =
            map_dir_dest_relative_path(include_root, src_base, &entry.relative_path, dst_base);
        set_directory_times_checked(&dst_dir, entry.atime, entry.mtime).map_err(|error| {
            io::Error::new(
                error.kind(),
                format!(
                    "set directory timestamps for '{}': {error}",
                    dst_dir.display()
                ),
            )
        })?;
    }
    Ok(())
}

fn set_directory_times_checked(path: &Path, atime: FileTime, mtime: FileTime) -> io::Result<()> {
    let directory = fsx::delete::Directory::open_for_sync(path)?;
    filetime::set_file_handle_times(&directory, Some(atime), Some(mtime))?;
    directory.sync_all()
}
