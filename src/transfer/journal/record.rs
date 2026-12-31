use super::storage;
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io;

pub(super) struct Record {
    pub(super) contents: String,
    pub(super) fingerprint: String,
    pub(super) state: String,
    pub(super) result: Option<i32>,
    version: Option<u32>,
    lock: bool,
    owner_boot_id: Option<String>,
    owner_starttime: Option<u64>,
    identity_valid: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Status {
    Active,
    Interrupted,
    Failed,
    Aborted,
    Complete,
    Planned,
    Unknown,
    Acknowledged,
}

impl Status {
    pub(super) fn word(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Interrupted => "interrupted",
            Self::Failed => "failed",
            Self::Aborted => "aborted",
            Self::Complete => "complete",
            Self::Planned => "planned",
            Self::Unknown => "unknown",
            Self::Acknowledged => "acknowledged",
        }
    }
}

use fsx::process::Owner;
pub(super) use fsx::process::{boot_id, starttime as process_starttime};

impl Record {
    pub(super) fn read(file: &File, id: &str) -> io::Result<Self> {
        let contents = storage::read_contents(file)?;
        if contents.lines().any(|line| line.len() > 16 * 1024) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "operation journal line exceeds the read limit",
            ));
        }
        let mut record = Self {
            fingerprint: format!("{:x}", Sha256::digest(contents.as_bytes())),
            contents,
            state: String::new(),
            result: None,
            version: None,
            lock: false,
            owner_boot_id: None,
            owner_starttime: None,
            identity_valid: true,
        };
        for line in record.contents.lines() {
            if let Some(value) = line.strip_prefix("version=") {
                record.version = value.parse().ok();
                record.identity_valid &= record.version.is_some();
            } else if let Some(value) = line.strip_prefix("operation_id=") {
                record.identity_valid &= value == id;
            } else if let Some(value) = line.strip_prefix("lock=") {
                record.lock = value == "flock";
                record.identity_valid &= record.lock;
            } else if let Some(value) = line.strip_prefix("owner_boot_id=") {
                record.identity_valid &= !value.is_empty()
                    && value.len() <= 64
                    && value
                        .bytes()
                        .all(|byte| byte.is_ascii_hexdigit() || byte == b'-');
                record.owner_boot_id = Some(value.to_owned());
            } else if let Some(value) = line.strip_prefix("owner_starttime=") {
                record.owner_starttime = value.parse().ok();
                record.identity_valid &= record.owner_starttime.is_some();
            } else if let Some(value) = line.strip_prefix("state=") {
                record.state = value.to_owned();
            } else if let Some(value) = line.strip_prefix("result=") {
                record.result = value.parse().ok();
                record.identity_valid &= record.result.is_some();
            }
        }
        Ok(record)
    }

    pub(super) fn status(&self, id: &str, lock_available: bool) -> Status {
        if !lock_available {
            return Status::Active;
        }
        if !self.identity_valid || !matches!(self.version, Some(1..=3)) {
            return Status::Unknown;
        }
        if self.version == Some(3) && !self.lock {
            return Status::Unknown;
        }
        // A v3 journal declares its FD lease. An unlocked file cannot still be
        // owned by that operation, even if its PID has since been recycled.
        if !(self.version == Some(3) && self.lock) {
            match self.owner(id) {
                Owner::Alive => return Status::Active,
                Owner::Unknown => return Status::Unknown,
                Owner::Gone => {}
            }
        }
        if self.state == "failed" || self.result.is_some_and(|result| result != 0) {
            Status::Failed
        } else if self.state.starts_with("aborted:") || self.state == "aborted" {
            Status::Aborted
        } else if self.state == "complete" {
            Status::Complete
        } else if self.result.is_some() {
            Status::Unknown
        } else if matches!(
            self.state.as_str(),
            "transferring" | "published" | "interrupted"
        ) || self.state.starts_with("interrupted:")
        {
            Status::Interrupted
        } else if self.state == "planned" {
            Status::Planned
        } else {
            Status::Unknown
        }
    }

    fn owner(&self, id: &str) -> Owner {
        let Some(pid) = id.split_once('-').and_then(|(pid, _)| pid.parse().ok()) else {
            return Owner::Unknown;
        };
        fsx::process::status(pid, self.owner_boot_id.as_deref(), self.owner_starttime)
    }
}
