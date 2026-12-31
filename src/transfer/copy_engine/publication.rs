use super::*;

#[cfg(any(target_os = "linux", target_os = "android"))]
pub(super) fn open_destination_for_update(destination: &Path) -> io::Result<File> {
    let parent = destination.parent().unwrap_or_else(|| Path::new("."));
    let follow_final_symlink = fs::symlink_metadata(destination)
        .map(|metadata| metadata.file_type().is_symlink())
        .unwrap_or(false);
    let parent_fd = PhysicalDirectory::open_handle(parent)?;
    let name = CString::new(
        destination
            .file_name()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "destination has no name"))?
            .as_bytes(),
    )
    .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid destination name"))?;
    let mut flags =
        nix::libc::O_WRONLY | nix::libc::O_CREAT | nix::libc::O_CLOEXEC | nix::libc::O_NONBLOCK;
    if !follow_final_symlink {
        flags |= nix::libc::O_NOFOLLOW;
    }
    let fd = unsafe { nix::libc::openat(parent_fd.as_raw_fd(), name.as_ptr(), flags, 0o600) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { File::from_raw_fd(fd) })
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
pub(super) fn open_destination_for_update(destination: &Path) -> io::Result<File> {
    OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(destination)
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn persist_temp_path(mut staged: TempPath, destination: &Path, replace: bool) -> io::Result<()> {
    let parent = destination.parent().unwrap_or_else(|| Path::new("."));
    let temp_name = staged
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "staged file has no name"))?;
    let destination_name = destination
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "destination has no name"))?;
    let directory = PhysicalDirectory::open_handle(parent)?;
    let directory_fd = directory.as_raw_fd();
    if !replace {
        crate::transfer::rename::no_replace_at(
            directory_fd,
            Path::new(temp_name),
            Path::new(destination_name),
        )?;
        staged.disable_cleanup(true);
        run_test_hook("after-publication", destination);
        return Ok(());
    }
    let temp_bytes = CString::new(temp_name.as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid staged name"))?;
    let destination_bytes = CString::new(destination_name.as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid destination name"))?;
    let result = unsafe {
        nix::libc::renameat(
            directory_fd,
            temp_bytes.as_ptr(),
            directory_fd,
            destination_bytes.as_ptr(),
        )
    };
    let error = if result == 0 {
        None
    } else {
        Some(io::Error::last_os_error())
    };
    if let Some(error) = error {
        return Err(error);
    }
    // renameat consumed the name, not the heap allocation owned by TempPath.
    // Drop that allocation without unlinking a newly reused staging name.
    staged.disable_cleanup(true);
    run_test_hook("after-publication", destination);
    Ok(())
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn persist_temp_path(staged: TempPath, destination: &Path, replace: bool) -> io::Result<()> {
    if replace {
        staged.persist(destination)
    } else {
        staged.persist_noclobber(destination)
    }
    .map_err(|error| error.error)?;
    run_test_hook("after-publication", destination);
    Ok(())
}

pub(super) fn check_staged_name(staged: &mut TempPath, expected: &fs::Metadata) -> io::Result<()> {
    let intact = staged.symlink_metadata().is_ok_and(|current| {
        current.dev() == expected.dev()
            && current.ino() == expected.ino()
            && current.file_type() == expected.file_type()
    });
    if !intact {
        // TempPath would otherwise unlink a new occupant on the error path.
        staged.disable_cleanup(true);
        return Err(io::Error::other("staging path changed before publication"));
    }
    Ok(())
}

pub(super) fn destination_state(dst: &Path) -> io::Result<Option<fs::Metadata>> {
    match dst.symlink_metadata() {
        Ok(md) => Ok(Some(md)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

pub(super) fn publish_staged(
    staged: TempPath,
    dst: &Path,
    prior: Option<fs::Metadata>,
) -> io::Result<()> {
    let mut replace = false;
    let mut rollback = None;
    if let Some(before) = prior {
        if !crate::transfer::rename::unchanged(&before, &dst.symlink_metadata()?) {
            return Err(io::Error::other("destination changed while staging"));
        }
        if before.is_dir() {
            rollback = Some(reserve_existing(dst, &before, false)?);
        } else {
            replace = true;
        }
    }
    if let Err(error) = persist_temp_path(staged, dst, replace) {
        return Err(restore_or_retain(rollback.as_ref(), dst, error));
    }
    if let Some(rollback) = rollback {
        rollback.finish(dst)?;
    }
    Ok(())
}

fn reserve_rollback_path(parent: &Path) -> io::Result<PathBuf> {
    let path = tempfile::Builder::new()
        .prefix(".copy-rs-rollback-")
        .tempdir_in(parent)?
        .keep();
    fs::remove_dir(&path)?;
    Ok(path)
}

pub(crate) struct Rollback {
    pub(crate) path: PathBuf,
    use_sudo: bool,
    original: fs::Metadata,
}

impl Rollback {
    pub(crate) fn check(&self) -> io::Result<()> {
        let now = self.path.symlink_metadata()?;
        if !crate::transfer::rename::unchanged(&self.original, &now) {
            return Err(io::Error::other(format!(
                "rollback changed: {}",
                self.path.display()
            )));
        }
        Ok(())
    }

    pub(super) fn finish(self, destination: &Path) -> io::Result<()> {
        let parent = destination.parent().unwrap_or_else(|| Path::new("."));
        crate::transfer::orchestrator::fsync_directory(parent).map_err(|err| {
            io::Error::new(
                err.kind(),
                format!(
                    "replacement not durable; retained rollback at '{}': {err}",
                    self.path.display()
                ),
            )
        })?;
        self.check()?;
        remove_path_local_if_exists(&self.path)
    }
}

pub(crate) fn reserve_existing(
    destination: &Path,
    before: &fs::Metadata,
    use_sudo: bool,
) -> io::Result<Rollback> {
    let parent = destination.parent().unwrap_or_else(|| Path::new("."));
    let path = reserve_rollback_path(parent)?;
    crate::transfer::backup::move_path_for_replace(destination, &path, use_sudo)?;
    let original = path.symlink_metadata().map_err(|err| {
        io::Error::new(
            err.kind(),
            format!("cannot inspect rollback at '{}': {err}", path.display()),
        )
    })?;
    // rename updates ctime. All other identity fields must still match.
    let approved = original.dev() == before.dev()
        && original.ino() == before.ino()
        && original.file_type() == before.file_type()
        && original.len() == before.len()
        && original.modified().ok() == before.modified().ok();
    let rollback = Rollback {
        path,
        original,
        use_sudo,
    };
    if !approved {
        return Err(restore_or_retain(
            Some(&rollback),
            destination,
            io::Error::other("destination changed while reserving rollback"),
        ));
    }
    Ok(rollback)
}

pub(crate) fn restore_or_retain(
    rollback: Option<&Rollback>,
    destination: &Path,
    cause: io::Error,
) -> io::Error {
    let Some(rollback) = rollback else {
        return cause;
    };
    if let Err(failure) = rollback.check().and_then(|()| {
        crate::transfer::backup::move_path_for_replace(
            &rollback.path,
            destination,
            rollback.use_sudo,
        )
    }) {
        return io::Error::new(
            cause.kind(),
            format!(
                "{cause}; restore failed: {failure}; inspect rollback at '{}'",
                rollback.path.display()
            ),
        );
    }
    cause
}
