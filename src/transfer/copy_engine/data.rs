use super::*;

pub(crate) fn try_reflink(src: &File, dst: &File) -> bool {
    const FICLONE: nix::libc::c_ulong = 0x4004_9409;
    #[cfg(target_os = "android")]
    let request = FICLONE as nix::libc::c_int;
    #[cfg(not(target_os = "android"))]
    let request = FICLONE;
    unsafe { nix::libc::ioctl(dst.as_raw_fd(), request, src.as_raw_fd()) == 0 }
}

pub(crate) fn advise_sequential(file: &File) {
    unsafe {
        let _ = nix::libc::posix_fadvise(file.as_raw_fd(), 0, 0, nix::libc::POSIX_FADV_SEQUENTIAL);
    }
}

pub(crate) fn advise_drop_cache(file: &File) {
    unsafe {
        let _ = nix::libc::posix_fadvise(file.as_raw_fd(), 0, 0, nix::libc::POSIX_FADV_DONTNEED);
    }
}

pub(crate) fn pace_hdd_writeback(file: &File, total: u64, next_pace_at: &mut u64) {
    const STEP: u64 = 32 * 1024 * 1024;
    const WINDOW: u64 = 96 * 1024 * 1024;
    if total < *next_pace_at {
        return;
    }
    let start = total.saturating_sub(WINDOW);
    const WAIT_BEFORE: u32 = 1;
    const WRITE: u32 = 2;
    unsafe {
        #[cfg(target_os = "android")]
        {
            let _ = nix::libc::syscall(
                nix::libc::SYS_sync_file_range,
                file.as_raw_fd(),
                start as nix::libc::off_t,
                STEP as nix::libc::off_t,
                WAIT_BEFORE | WRITE,
            );
        }
        #[cfg(not(target_os = "android"))]
        {
            let _ = nix::libc::sync_file_range(
                file.as_raw_fd(),
                start as nix::libc::off64_t,
                STEP as nix::libc::off64_t,
                WAIT_BEFORE | WRITE,
            );
        }
    }
    *next_pace_at = total.saturating_add(STEP);
}

pub(crate) fn copy_sparse_extents<F>(
    src: &mut File,
    dst: &mut File,
    size: u64,
    buf: &mut [u8],
    media: MediaKind,
    cancelled: Option<&AtomicBool>,
    on_bytes: &mut F,
) -> io::Result<Option<u64>>
where
    F: FnMut(u64),
{
    if size == 0 {
        dst.set_len(0)?;
        return Ok(Some(0));
    }
    let first_data = unsafe { nix::libc::lseek(src.as_raw_fd(), 0, nix::libc::SEEK_DATA) };
    if first_data < 0 {
        return match io::Error::last_os_error().raw_os_error() {
            Some(nix::libc::ENXIO) => {
                dst.set_len(size)?;
                Ok(Some(size))
            }
            Some(nix::libc::EINVAL | nix::libc::ENOTSUP) => Ok(None),
            _ => Err(io::Error::last_os_error()),
        };
    }

    dst.set_len(size)?;
    let mut data = first_data as u64;
    let mut logical_done = data;
    if data > 0 {
        on_bytes(data);
    }
    let mut next_pace_at = 32 * 1024 * 1024;
    while data < size {
        let hole = unsafe {
            nix::libc::lseek(
                src.as_raw_fd(),
                data as nix::libc::off_t,
                nix::libc::SEEK_HOLE,
            )
        };
        if hole < 0 {
            return Err(io::Error::last_os_error());
        }
        let hole = (hole as u64).min(size);
        src.seek(SeekFrom::Start(data))?;
        dst.seek(SeekFrom::Start(data))?;
        let mut remaining = hole.saturating_sub(data);
        while remaining > 0 {
            if cancelled
                .map(|cancelled| cancelled.load(Ordering::Relaxed))
                .unwrap_or(false)
            {
                return Err(io::Error::new(io::ErrorKind::Interrupted, "copy cancelled"));
            }
            let want = remaining.min(buf.len() as u64) as usize;
            let n = src.read(&mut buf[..want])?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "sparse extent ended early",
                ));
            }
            dst.write_all(&buf[..n])?;
            let n = n as u64;
            remaining -= n;
            logical_done = logical_done.saturating_add(n);
            on_bytes(n);
            if media == MediaKind::Hdd {
                pace_hdd_writeback(dst, logical_done, &mut next_pace_at);
            }
        }
        if hole >= size {
            break;
        }
        let next_data = unsafe {
            nix::libc::lseek(
                src.as_raw_fd(),
                hole as nix::libc::off_t,
                nix::libc::SEEK_DATA,
            )
        };
        if next_data < 0 {
            if io::Error::last_os_error().raw_os_error() == Some(nix::libc::ENXIO) {
                let tail = size.saturating_sub(hole);
                on_bytes(tail);
                logical_done = logical_done.saturating_add(tail);
                break;
            }
            return Err(io::Error::last_os_error());
        }
        let next_data = next_data as u64;
        let hole_bytes = next_data.saturating_sub(hole);
        on_bytes(hole_bytes);
        logical_done = logical_done.saturating_add(hole_bytes);
        data = next_data;
    }
    Ok(Some(logical_done.min(size)))
}

pub(crate) fn copy_file_range_all<F>(
    src: &File,
    dst: &File,
    size: u64,
    cancelled: Option<&AtomicBool>,
    on_bytes: &mut F,
) -> io::Result<Option<u64>>
where
    F: FnMut(u64),
{
    let mut total = 0u64;
    while total < size {
        if cancelled
            .map(|cancelled| cancelled.load(Ordering::Relaxed))
            .unwrap_or(false)
        {
            return Err(io::Error::new(io::ErrorKind::Interrupted, "copy cancelled"));
        }
        let count = (size - total).min(16 * 1024 * 1024) as usize;
        let copied = unsafe {
            #[cfg(target_os = "android")]
            {
                nix::libc::syscall(
                    nix::libc::SYS_copy_file_range,
                    src.as_raw_fd(),
                    std::ptr::null_mut::<nix::libc::off_t>(),
                    dst.as_raw_fd(),
                    std::ptr::null_mut::<nix::libc::off_t>(),
                    count,
                    0,
                )
            }
            #[cfg(not(target_os = "android"))]
            {
                nix::libc::copy_file_range(
                    src.as_raw_fd(),
                    std::ptr::null_mut(),
                    dst.as_raw_fd(),
                    std::ptr::null_mut(),
                    count,
                    0,
                )
            }
        };
        if copied < 0 {
            let err = io::Error::last_os_error();
            if total == 0 && copy_file_range_should_fallback(err.raw_os_error()) {
                return Ok(None);
            }
            return Err(err);
        }
        if copied == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "copy_file_range ended before the planned file size",
            ));
        }
        let copied = copied as u64;
        total += copied;
        on_bytes(copied);
    }
    Ok(Some(total))
}

fn copy_file_range_should_fallback(errno: Option<i32>) -> bool {
    copy_file_range_should_fallback_for_platform(errno, cfg!(target_os = "android"))
}

pub(super) fn copy_file_range_should_fallback_for_platform(
    errno: Option<i32>,
    is_android: bool,
) -> bool {
    // Android's seccomp/FUSE path can reject copy_file_range even though both
    // descriptors opened successfully, while ordinary buffered I/O remains valid.
    matches!(
        errno,
        Some(nix::libc::EXDEV | nix::libc::EINVAL | nix::libc::ENOSYS | nix::libc::EOPNOTSUPP)
    ) || (is_android && matches!(errno, Some(nix::libc::EACCES | nix::libc::EPERM)))
}

pub(super) fn preallocate_keep_size(file: &File, size: u64) {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    if let Ok(size) = nix::libc::off_t::try_from(size) {
        // Best effort, as before. Unsupported mounts use ordinary writes;
        // ENOSPC, short writes and read errors still propagate from actual I/O.
        unsafe {
            nix::libc::fallocate(file.as_raw_fd(), nix::libc::FALLOC_FL_KEEP_SIZE, 0, size);
        }
    }
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    let _ = (file, size);
}

pub(super) fn transfer_buffer(buffer: &mut Vec<u8>, desired: usize) -> &mut [u8] {
    if buffer.len() < desired {
        buffer.resize(desired, 0);
    }
    &mut buffer[..desired]
}

pub(crate) fn copy_buffered<F>(
    src: &mut File,
    dst: &mut File,
    buf: &mut [u8],
    media: MediaKind,
    cancelled: Option<&AtomicBool>,
    on_bytes: &mut F,
) -> io::Result<u64>
where
    F: FnMut(u64),
{
    let mut total = 0u64;
    let mut next_pace_at = 32 * 1024 * 1024;
    loop {
        if cancelled
            .map(|cancelled| cancelled.load(Ordering::Relaxed))
            .unwrap_or(false)
        {
            return Err(io::Error::new(io::ErrorKind::Interrupted, "copy cancelled"));
        }
        let n = src.read(buf)?;
        if n == 0 {
            break;
        }
        dst.write_all(&buf[..n])?;
        let n = n as u64;
        total += n;
        on_bytes(n);
        if media == MediaKind::Hdd {
            pace_hdd_writeback(dst, total, &mut next_pace_at);
        }
    }
    Ok(total)
}
