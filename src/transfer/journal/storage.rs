//! Descriptor-relative, bounded access to the private journal namespace.

use std::ffi::CString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

const MAX_JOURNAL_BYTES: u64 = 1024 * 1024;

pub(super) struct JournalDirectory {
    pub(super) path: PathBuf,
    file: File,
}

fn denied(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, message)
}

pub(super) fn validate_id(id: &str) -> io::Result<()> {
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid operation ID; expected PID-NANOSECONDS",
        )
    };
    let (pid, timestamp) = id.split_once('-').ok_or_else(invalid)?;
    if pid.is_empty()
        || timestamp.is_empty()
        || pid.starts_with('0')
        || timestamp.starts_with('0')
        || !pid.bytes().all(|byte| byte.is_ascii_digit())
        || !timestamp.bytes().all(|byte| byte.is_ascii_digit())
        || pid.parse::<i32>().ok().is_none_or(|pid| pid <= 0)
        || timestamp.parse::<u128>().is_err()
    {
        return Err(invalid());
    }
    Ok(())
}

pub(super) fn try_lock(file: &File) -> io::Result<bool> {
    let result =
        unsafe { nix::libc::flock(file.as_raw_fd(), nix::libc::LOCK_EX | nix::libc::LOCK_NB) };
    if result == 0 {
        return Ok(true);
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() == Some(nix::libc::EWOULDBLOCK) {
        Ok(false)
    } else {
        Err(error)
    }
}

impl JournalDirectory {
    pub(super) fn open(path: &Path, create: bool) -> io::Result<Option<Self>> {
        if create {
            fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(path)?;
        }
        let file = match OpenOptions::new()
            .read(true)
            .custom_flags(nix::libc::O_DIRECTORY | nix::libc::O_NOFOLLOW | nix::libc::O_CLOEXEC)
            .open(path)
        {
            Ok(file) => file,
            Err(error) if !create && error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let metadata = file.metadata()?;
        if metadata.uid() != unsafe { nix::libc::geteuid() } {
            return Err(denied(
                "operation journal directory is not owned by the current user",
            ));
        }
        if create && metadata.mode() & 0o077 != 0 {
            if unsafe { nix::libc::fchmod(file.as_raw_fd(), 0o700) } != 0 {
                return Err(io::Error::last_os_error());
            }
        } else if metadata.mode() & 0o077 != 0 {
            return Err(denied(
                "operation journal directory must have private permissions (0700)",
            ));
        }
        Ok(Some(Self {
            path: path.to_path_buf(),
            file,
        }))
    }

    fn open_name(&self, name: &str, flags: i32) -> io::Result<File> {
        let name = CString::new(name)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid journal name"))?;
        let fd = unsafe {
            nix::libc::openat(
                self.file.as_raw_fd(),
                name.as_ptr(),
                flags | nix::libc::O_NOFOLLOW | nix::libc::O_CLOEXEC | nix::libc::O_NONBLOCK,
                0o600,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let file = unsafe { File::from_raw_fd(fd) };
        let metadata = file.metadata()?;
        if !metadata.is_file()
            || metadata.nlink() != 1
            || metadata.uid() != unsafe { nix::libc::geteuid() }
            || metadata.mode() & 0o022 != 0
        {
            return Err(denied("operation journal entry must be an owned, non-writable-by-others regular file without hardlinks"));
        }
        Ok(file)
    }

    pub(super) fn create_journal(&self, id: &str) -> io::Result<File> {
        validate_id(id)?;
        self.open_name(
            &format!("operation-{id}.journal"),
            nix::libc::O_WRONLY | nix::libc::O_APPEND | nix::libc::O_CREAT | nix::libc::O_EXCL,
        )
    }

    pub(super) fn read_journal(&self, id: &str) -> io::Result<File> {
        validate_id(id)?;
        self.open_name(&format!("operation-{id}.journal"), nix::libc::O_RDONLY)
    }

    pub(super) fn ids(&self) -> io::Result<impl Iterator<Item = io::Result<String>>> {
        // Stream all retained history: acknowledgement intentionally preserves
        // journals, so an arbitrary count cap would eventually hide evidence.
        Ok(fs::read_dir(&self.path)?.filter_map(|entry| {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) => return Some(Err(error)),
            };
            let name = entry.file_name();
            let id = name
                .to_str()?
                .strip_prefix("operation-")?
                .strip_suffix(".journal")?;
            validate_id(id).ok()?;
            Some(Ok(id.to_owned()))
        }))
    }

    pub(super) fn sync(&self) -> io::Result<()> {
        self.file.sync_all()
    }

    pub(super) fn remove_journal(&self, id: &str, expected: &File) -> io::Result<()> {
        let actual = self.read_journal(id)?.metadata()?;
        let expected = expected.metadata()?;
        if (actual.dev(), actual.ino()) != (expected.dev(), expected.ino()) {
            return Err(denied("operation journal identity changed before cleanup"));
        }
        let name = CString::new(format!("operation-{id}.journal")).unwrap();
        if unsafe { nix::libc::unlinkat(self.file.as_raw_fd(), name.as_ptr(), 0) } != 0 {
            return Err(io::Error::last_os_error());
        }
        self.sync()
    }

    pub(super) fn marker_exists(
        &self,
        id: &str,
        kind: &str,
        fingerprint: &str,
    ) -> io::Result<bool> {
        let name = format!("operation-{id}.{kind}-{fingerprint}");
        let file = match self.open_name(&name, nix::libc::O_RDONLY) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
        };
        let content = bounded_text(&file, 512)?;
        if content.is_empty() {
            return Ok(false);
        }
        if content != marker_content(kind, fingerprint) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid operation journal marker",
            ));
        }
        Ok(true)
    }

    /// The caller must hold the journal's exclusive lock throughout this claim.
    pub(super) fn claim_marker(&self, id: &str, kind: &str, fingerprint: &str) -> io::Result<bool> {
        let name = format!("operation-{id}.{kind}-{fingerprint}");
        let mut file = match self.open_name(
            &name,
            nix::libc::O_WRONLY | nix::libc::O_CREAT | nix::libc::O_EXCL,
        ) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                if self.marker_exists(id, kind, fingerprint)? {
                    return Ok(false);
                }
                // Recover an empty marker left by a crash between exclusive
                // creation and its first write, without replacing evidence.
                let file = self.open_name(&name, nix::libc::O_WRONLY)?;
                if file.metadata()?.len() != 0 {
                    return Err(io::Error::other("operation marker changed during recovery"));
                }
                file
            }
            Err(error) => return Err(error),
        };
        file.write_all(marker_content(kind, fingerprint).as_bytes())?;
        file.sync_all()?;
        self.sync()?;
        Ok(true)
    }
}

fn marker_content(kind: &str, fingerprint: &str) -> String {
    format!("version=1\nkind={kind}\njournal_sha256={fingerprint}\n")
}

pub(super) fn read_contents(file: &File) -> io::Result<String> {
    bounded_text(file, MAX_JOURNAL_BYTES)
}

fn bounded_text(file: &File, maximum: u64) -> io::Result<String> {
    if file.metadata()?.len() > maximum {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "operation journal entry exceeds the read limit",
        ));
    }
    let mut contents = String::new();
    file.take(maximum + 1).read_to_string(&mut contents)?;
    if contents.len() as u64 > maximum {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "operation journal entry exceeds the read limit",
        ));
    }
    Ok(contents)
}
