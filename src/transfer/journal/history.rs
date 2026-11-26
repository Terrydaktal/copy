use super::record::{Record, Status};
use super::storage::{self, JournalDirectory};
use std::fs::File;
use std::io::{self, Write};

struct Entry {
    _lease: File,
    record: Record,
    status: Status,
}

fn entry(directory: &JournalDirectory, id: &str) -> io::Result<Entry> {
    let file = directory.read_journal(id)?;
    // Creation and flock are separate syscalls. Never steal the lease of a
    // freshly created empty inode before its writer can acquire that lease.
    // New writers write their first header only after successfully locking it.
    if file.metadata()?.len() == 0 {
        let record = Record::read(&file, id)?;
        return Ok(Entry {
            _lease: file,
            record,
            status: Status::Unknown,
        });
    }
    let available = storage::try_lock(&file)?;
    let record = Record::read(&file, id)?;
    let mut status = record.status(id, available);
    if !matches!(status, Status::Active | Status::Unknown)
        && directory.marker_exists(id, "acknowledged", &record.fingerprint)?
    {
        status = Status::Acknowledged;
    }
    Ok(Entry {
        _lease: file,
        record,
        status,
    })
}

pub(crate) fn list_operation_journals() -> io::Result<()> {
    let directory = JournalDirectory::open(&super::journal_directory(), false)?;
    write_list(directory.as_ref(), &mut io::stdout().lock())
}

fn write_list(directory: Option<&JournalDirectory>, output: &mut impl Write) -> io::Result<()> {
    let Some(directory) = directory else {
        return writeln!(output, "No retained operation journals.");
    };
    writeln!(output, "ID  STATUS  STATE  RESULT")?;
    for id in directory.ids()? {
        let id = id?;
        match entry(directory, &id) {
            Ok(entry) => writeln!(
                output,
                "{}  {}  {}  {}",
                id,
                entry.status.word(),
                escaped(&entry.record.state),
                entry
                    .record
                    .result
                    .map(|result| result.to_string())
                    .unwrap_or_else(|| "--".to_owned())
            )?,
            Err(error) => writeln!(output, "{id}  unreadable  {}", escaped(&error.to_string()))?,
        }
    }
    Ok(())
}

pub(crate) fn inspect_operation_journal(id: &str) -> io::Result<()> {
    storage::validate_id(id)?;
    let directory =
        JournalDirectory::open(&super::journal_directory(), false)?.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                "operation journal directory does not exist",
            )
        })?;
    let entry = entry(&directory, id)?;
    let mut output = io::stdout().lock();
    writeln!(output, "Operation: {id}\nStatus: {}", entry.status.word())?;
    for line in entry.record.contents.lines() {
        writeln!(output, "{}", escaped(line))?;
    }
    Ok(())
}

pub(crate) fn acknowledge_operation_journal(id: &str) -> io::Result<()> {
    storage::validate_id(id)?;
    let directory =
        JournalDirectory::open(&super::journal_directory(), false)?.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                "operation journal directory does not exist",
            )
        })?;
    acknowledge(&directory, id)?;
    writeln!(
        io::stdout().lock(),
        "Acknowledged operation {id}; journal evidence retained (not marked complete)."
    )
}

fn acknowledge(directory: &JournalDirectory, id: &str) -> io::Result<()> {
    let entry = entry(directory, id)?;
    if matches!(entry.status, Status::Active | Status::Unknown) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "cannot acknowledge an active operation or one with uncertain ownership/state",
        ));
    }
    directory.claim_marker(id, "acknowledged", &entry.record.fingerprint)?;
    Ok(())
}

pub(super) fn report_interruptions(directory: &JournalDirectory) -> io::Result<()> {
    let count = claim_interruptions(directory)?;
    if count > 0 {
        eprintln!("copy: {count} interrupted operation(s) retained; inspect with copy --history; acknowledge with copy --acknowledge ID");
    }
    Ok(())
}

fn claim_interruptions(directory: &JournalDirectory) -> io::Result<usize> {
    let mut count = 0;
    for id in directory.ids()? {
        let Ok(id) = id else { continue };
        // Unreadable/malformed or concurrently owned records are uncertain,
        // never evidence of an interruption. Explicit history exposes errors.
        let Ok(entry) = entry(directory, &id) else {
            continue;
        };
        if entry.status == Status::Interrupted
            && directory
                .claim_marker(&id, "notified", &entry.record.fingerprint)
                .unwrap_or(false)
        {
            count += 1;
        }
    }
    Ok(count)
}

fn escaped(text: &str) -> String {
    fsx::terminal::escape_terminal_text(text).into_owned()
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use std::fs;

    pub(in crate::transfer::journal) fn claim(directory: &JournalDirectory) -> io::Result<usize> {
        claim_interruptions(directory)
    }
    pub(in crate::transfer::journal) fn ack(
        directory: &JournalDirectory,
        id: &str,
    ) -> io::Result<()> {
        acknowledge(directory, id)
    }
    pub(in crate::transfer::journal) fn status(directory: &JournalDirectory, id: &str) -> Status {
        entry(directory, id).unwrap().status
    }

    #[test]
    fn list_and_inspection_format_escape_terminal_controls_without_writing_markers() {
        let temp = tempfile::tempdir().unwrap();
        let directory = JournalDirectory::open(temp.path(), true).unwrap().unwrap();
        fs::write(
            temp.path().join("operation-999999999-1.journal"),
            "version=2\nstate=transferring\nsource=bad\u{1b}[31m\r\t\u{7f}\n",
        )
        .unwrap();
        let before = fs::read_dir(temp.path()).unwrap().count();
        let mut output = Vec::new();
        write_list(Some(&directory), &mut output).unwrap();
        assert!(String::from_utf8(output).unwrap().contains("interrupted"));
        let record = entry(&directory, "999999999-1").unwrap();
        let displayed = escaped(&record.record.contents);
        assert!(!displayed.contains('\u{1b}'));
        assert!(!displayed.contains('\r'));
        assert_eq!(before, fs::read_dir(temp.path()).unwrap().count());
    }

    #[test]
    fn observing_an_empty_new_inode_cannot_steal_its_writers_lease() {
        let temp = tempfile::tempdir().unwrap();
        let directory = JournalDirectory::open(temp.path(), true).unwrap().unwrap();
        let writer = directory.create_journal("999999999-1").unwrap();
        let observer = entry(&directory, "999999999-1").unwrap();
        assert_eq!(observer.status, Status::Unknown);
        assert!(storage::try_lock(&writer).unwrap());
        assert!(acknowledge(&directory, "999999999-1").is_err());
    }
}
