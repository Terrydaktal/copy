//! Stage complete replacements beside the target. Only discard the old
//! object after both the replacement and its containing directory are durable.
use super::*;
use std::os::unix::fs::MetadataExt;

struct Stage {
    path: PathBuf,
    handle: fs::File,
    mode: TransferMode,
    privileged: bool,
    published: bool,
}

impl Stage {
    fn create(parent: &Path, mode: TransferMode, privileged: bool) -> io::Result<Self> {
        let tmp = tempfile::Builder::new()
            .prefix(&format!(".{}-stage-", mode.word()))
            .tempdir_in(parent)?;
        let handle = fsx::delete::Directory::open_for_sync(tmp.path())?;
        Ok(Self {
            path: tmp.keep(),
            handle,
            mode,
            privileged,
            published: false,
        })
    }

    fn matches(&self, path: &Path) -> bool {
        self.handle
            .metadata()
            .ok()
            .zip(path.symlink_metadata().ok())
            .is_some_and(|(expected, current)| {
                current.is_dir()
                    && current.dev() == expected.dev()
                    && current.ino() == expected.ino()
            })
    }
}

impl Drop for Stage {
    fn drop(&mut self) {
        if self.published {
            return;
        }
        if self.matches(&self.path) {
            remove_path_recursive(&self.path, self.privileged, self.mode);
        } else {
            log(
                self.mode,
                "Directory staging path changed; refusing to remove its replacement.",
                LogLevel::Error,
            );
        }
    }
}

impl execution::Job<'_> {
    pub(super) fn replace_directory(&mut self, destination: PathBuf) -> Result<(), ()> {
        let mode = self.request.requested_mode;
        let sudo = self.request.args.sudo;
        let parent = destination.parent().unwrap_or_else(|| Path::new("."));
        let fail = |message: &str| log(mode, message, LogLevel::Error);
        let before = destination
            .symlink_metadata()
            .map_err(|_| fail("Cannot inspect destination for replacement."))?;
        let mut stage = Stage::create(parent, mode, sudo)
            .map_err(|e| fail(&format!("Failed to create staging directory: {e}")))?;
        log(
            mode,
            &format!("Staging source before overwrite: {}", stage.path.display()),
            LogLevel::Info,
        );
        let transfer = self.transfer(&stage.path, true)?;
        if !destination
            .symlink_metadata()
            .is_ok_and(|m| crate::transfer::rename::unchanged(&before, &m))
        {
            fail("Destination changed while staging; refusing replacement.");
            return Err(());
        }
        let kind = if self.target.overwrite_target_kind == Some("file") {
            "file"
        } else {
            "directory"
        };
        let rollback = if self.request.args.backup {
            println!();
            log(
                mode,
                &format!("Backing up existing {kind}: {}", destination.display()),
                LogLevel::Info,
            );
            let base = self
                .target
                .planned_backup_path
                .as_deref()
                .ok_or_else(|| fail("Missing planned backup path."))?;
            let path = backup_path_with_base(&destination, sudo, base, mode).ok_or(())?;
            log(
                mode,
                &format!("Backup saved as: {}", path.display()),
                LogLevel::Info,
            );
            println!();
            None
        } else {
            log(
                mode,
                &format!("Overwriting existing {kind}: {}", destination.display()),
                LogLevel::Info,
            );
            Some(
                crate::transfer::reserve_existing(&destination, &before, sudo).map_err(|e| {
                    fail(&format!(
                        "Failed to reserve the existing destination for rollback: {e}"
                    ))
                })?,
            )
        };
        run_test_hook("before-directory-publication", &destination);
        let result = if stage.matches(&stage.path) {
            move_path_for_replace(&stage.path, &destination, sudo)
        } else {
            Err(io::Error::other("directory staging path changed"))
        };
        result.map_err(|err| {
            let err = crate::transfer::restore_or_retain(rollback.as_ref(), &destination, err);
            fail(&format!(
                "Failed to place staged directory into destination: {err}"
            ))
        })?;
        stage.published = true;
        self.flush(&destination, transfer)?;
        crate::transfer::orchestrator::fsync_directory(parent).map_err(|e| {
            fail(&format!(
                "Replacement not durable; retained rollback {:?}: {e}",
                rollback.as_ref().map(|r| &r.path)
            ))
        })?;
        if !stage.matches(&destination) {
            fail("Published destination changed; refusing cleanup.");
            return Err(());
        }
        if let Some(old) = rollback {
            old.check()
                .map_err(|e| fail(&format!("Refusing old destination cleanup: {e}")))?;
            if !remove_path_recursive(&old.path, sudo, mode) {
                fail("Replacement succeeded but old destination cleanup failed.");
                return Err(());
            }
        }
        self.finish(&destination, true)
    }
}
