use super::history::tests::{ack, claim, status};
use super::record::{self, Status};
use super::storage::{self, JournalDirectory};
use super::*;
use sha2::Digest;
use std::fs::{self, OpenOptions};
use std::os::unix::fs::{symlink, PermissionsExt};
use std::sync::{Arc, Barrier};

fn fixture(contents: &str) -> (tempfile::TempDir, JournalDirectory, String) {
    let temp = tempfile::tempdir().unwrap();
    let directory = JournalDirectory::open(temp.path(), true).unwrap().unwrap();
    let id = "999999999-1".to_owned();
    fs::write(
        temp.path().join(format!("operation-{id}.journal")),
        contents,
    )
    .unwrap();
    (temp, directory, id)
}

#[test]
fn known_terminal_failures_cancellations_and_plans_are_retained_quietly() {
    for contents in [
        "version=1\nstate=failed\n",
        "version=2\nstate=failed\nresult=1\n",
        "version=2\nstate=failed\nresult=130\n",
        "version=2\nstate=failed\nresult=143\n",
        "version=2\nstate=aborted:source-read-preflight-failed\n",
        "version=2\nstate=planned\n",
        "version=2\nstate=complete\n",
        "version=2\nstate=published\nresult=0\n",
    ] {
        let (temp, directory, id) = fixture(contents);
        assert_eq!(claim(&directory).unwrap(), 0, "{contents}");
        assert_eq!(
            fs::read_to_string(temp.path().join(format!("operation-{id}.journal"))).unwrap(),
            contents
        );
        assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 1);
    }
}

#[test]
fn interruption_notice_is_claimed_once_per_persisted_generation() {
    let (temp, directory, id) = fixture("version=2\nstate=transferring\ntransition_sequence=1\n");
    assert_eq!(claim(&directory).unwrap(), 1);
    assert_eq!(claim(&directory).unwrap(), 0);
    let path = temp.path().join(format!("operation-{id}.journal"));
    writeln!(
        OpenOptions::new().append(true).open(path).unwrap(),
        "state=published\ntransition_sequence=2"
    )
    .unwrap();
    assert_eq!(claim(&directory).unwrap(), 1);
    assert_eq!(claim(&directory).unwrap(), 0);
}

#[test]
fn one_unsafe_notice_marker_cannot_discard_other_successful_notice_claims() {
    let contents = "version=2\nstate=transferring\n";
    let (temp, directory, bad_id) = fixture(contents);
    let good_id = "999999999-2";
    fs::write(
        temp.path().join(format!("operation-{good_id}.journal")),
        contents,
    )
    .unwrap();
    let victim = temp.path().join("victim");
    fs::write(&victim, b"unchanged").unwrap();
    let fingerprint = format!("{:x}", sha2::Sha256::digest(contents.as_bytes()));
    symlink(
        &victim,
        temp.path()
            .join(format!("operation-{bad_id}.notified-{fingerprint}")),
    )
    .unwrap();
    assert_eq!(claim(&directory).unwrap(), 1);
    assert_eq!(claim(&directory).unwrap(), 0);
    assert_eq!(fs::read(victim).unwrap(), b"unchanged");
}

#[test]
fn acknowledgement_is_idempotent_retains_bytes_and_does_not_complete_new_generations() {
    let contents =
        "version=2\nsource=/same/source\ndestination=/same/destination\nstate=published\n";
    let (temp, directory, id) = fixture(contents);
    ack(&directory, &id).unwrap();
    ack(&directory, &id).unwrap();
    assert_eq!(status(&directory, &id), Status::Acknowledged);
    assert_eq!(claim(&directory).unwrap(), 0);
    let path = temp.path().join(format!("operation-{id}.journal"));
    assert_eq!(fs::read_to_string(&path).unwrap(), contents);
    writeln!(
        OpenOptions::new().append(true).open(path).unwrap(),
        "state=transferring\ntransition_sequence=3"
    )
    .unwrap();
    assert_eq!(status(&directory, &id), Status::Interrupted);
    assert_eq!(claim(&directory).unwrap(), 1);
}

#[test]
fn current_operation_lock_prevents_notices_and_acknowledgement_even_for_terminal_state() {
    let (_temp, directory, id) = fixture("version=3\nlock=flock\nstate=failed\n");
    let writer = directory.read_journal(&id).unwrap();
    assert!(storage::try_lock(&writer).unwrap());
    assert_eq!(status(&directory, &id), Status::Active);
    assert_eq!(claim(&directory).unwrap(), 0);
    assert_eq!(
        ack(&directory, &id).unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    drop(writer);
    assert_eq!(status(&directory, &id), Status::Failed);
    ack(&directory, &id).unwrap();
}

#[test]
fn an_unlocked_new_journal_cannot_be_kept_live_by_a_reused_pid() {
    let temp = tempfile::tempdir().unwrap();
    let directory = JournalDirectory::open(temp.path(), true).unwrap().unwrap();
    let id = format!("{}-1", std::process::id());
    fs::write(
        temp.path().join(format!("operation-{id}.journal")),
        "version=3\nlock=flock\nstate=transferring\n",
    )
    .unwrap();
    assert_eq!(status(&directory, &id), Status::Interrupted);
    assert_eq!(claim(&directory).unwrap(), 1);
}

#[test]
fn legacy_live_pid_without_identity_is_unknown_not_stale_or_acknowledgeable() {
    let temp = tempfile::tempdir().unwrap();
    let directory = JournalDirectory::open(temp.path(), true).unwrap().unwrap();
    let id = format!("{}-1", std::process::id());
    let path = temp.path().join(format!("operation-{id}.journal"));
    fs::write(&path, "version=2\nstate=transferring\n").unwrap();
    assert_eq!(status(&directory, &id), Status::Unknown);
    assert_eq!(claim(&directory).unwrap(), 0);
    assert!(ack(&directory, &id).is_err());
    if let (Some(boot), Some(start)) = (
        record::boot_id(),
        record::process_starttime(std::process::id()),
    ) {
        fs::write(
            &path,
            format!(
                "version=2\nowner_boot_id={boot}\nowner_starttime={start}\nstate=transferring\n"
            ),
        )
        .unwrap();
        assert_eq!(status(&directory, &id), Status::Active);
        fs::write(
            &path,
            format!(
                "version=2\nowner_boot_id={boot}\nowner_starttime={}\nstate=transferring\n",
                start + 1
            ),
        )
        .unwrap();
        assert_eq!(status(&directory, &id), Status::Interrupted);
    }
}

#[test]
fn concurrent_commands_claim_only_one_notice_without_modifying_the_journal() {
    let contents = "version=2\nstate=published\n";
    let (temp, _directory, id) = fixture(contents);
    let barrier = Arc::new(Barrier::new(8));
    let workers: Vec<_> = (0..8)
        .map(|_| {
            let barrier = Arc::clone(&barrier);
            let path = temp.path().to_owned();
            std::thread::spawn(move || {
                let directory = JournalDirectory::open(&path, false).unwrap().unwrap();
                barrier.wait();
                claim(&directory).unwrap()
            })
        })
        .collect();
    assert_eq!(
        workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .sum::<usize>(),
        1
    );
    assert_eq!(
        fs::read_to_string(temp.path().join(format!("operation-{id}.journal"))).unwrap(),
        contents
    );
}

#[test]
fn more_than_the_old_retention_limit_never_deletes_evidence() {
    let temp = tempfile::tempdir().unwrap();
    let directory = JournalDirectory::open(temp.path(), true).unwrap().unwrap();
    for timestamp in 1..=140 {
        fs::write(
            temp.path()
                .join(format!("operation-999999999-{timestamp}.journal")),
            "version=2\nstate=failed\n",
        )
        .unwrap();
    }
    assert_eq!(claim(&directory).unwrap(), 0);
    assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 140);
}

#[test]
fn ids_symlinks_hardlinks_and_nonprivate_directories_fail_closed() {
    let (temp, directory, id) = fixture("version=2\nstate=published\n");
    for invalid in [
        "",
        "../999999999-1",
        "/1-1",
        "1-1/else",
        "0-1",
        "1-0",
        "01-1",
        "1-01",
        "1-1\n",
        "2147483648-1",
    ] {
        assert!(storage::validate_id(invalid).is_err(), "{invalid:?}");
    }
    let victim = temp.path().join("victim");
    fs::write(&victim, b"never change me").unwrap();
    symlink(&victim, temp.path().join("operation-999999999-2.journal")).unwrap();
    assert!(directory.read_journal("999999999-2").is_err());
    fs::hard_link(&victim, temp.path().join("operation-999999999-3.journal")).unwrap();
    assert!(directory.read_journal("999999999-3").is_err());
    let contents = fs::read(temp.path().join(format!("operation-{id}.journal"))).unwrap();
    let fingerprint = format!("{:x}", sha2::Sha256::digest(&contents));
    symlink(
        &victim,
        temp.path()
            .join(format!("operation-{id}.acknowledged-{fingerprint}")),
    )
    .unwrap();
    assert!(ack(&directory, &id).is_err());
    assert_eq!(fs::read(&victim).unwrap(), b"never change me");
    let linked_directory = temp.path().join("alias");
    symlink(temp.path(), &linked_directory).unwrap();
    assert!(JournalDirectory::open(&linked_directory, false).is_err());
    fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o755)).unwrap();
    assert!(JournalDirectory::open(temp.path(), false).is_err());
    fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o700)).unwrap();
}

#[test]
fn oversized_malformed_and_unknown_journals_never_generate_notices() {
    for contents in [
        "version=9\nstate=transferring\n".to_owned(),
        "version=2\noperation_id=1-1\nstate=transferring\n".to_owned(),
        "version=2\nstate=published\nresult=garbage\n".to_owned(),
        "version=2\nstate=published\nowner_starttime=garbage\n".to_owned(),
        "version=3\nstate=transferring\n".to_owned(),
        format!(
            "version=2\nsource={}\nstate=transferring\n",
            "a".repeat(16 * 1024 + 1)
        ),
    ] {
        let (_temp, directory, id) = fixture(&contents);
        assert_eq!(claim(&directory).unwrap(), 0);
        assert!(ack(&directory, &id).is_err());
    }
    let (_temp, directory, id) = fixture(&"a".repeat(1024 * 1024 + 1));
    assert!(directory
        .read_journal(&id)
        .and_then(|file| storage::read_contents(&file))
        .is_err());
}

#[test]
fn history_streams_beyond_4096_entries_without_an_arbitrary_retention_cap() {
    let temp = tempfile::tempdir().unwrap();
    let directory = JournalDirectory::open(temp.path(), true).unwrap().unwrap();
    for timestamp in 1..=4097 {
        fs::write(
            temp.path()
                .join(format!("operation-999999999-{timestamp}.journal")),
            "version=2\nstate=failed\n",
        )
        .unwrap();
    }
    assert_eq!(
        directory
            .ids()
            .unwrap()
            .collect::<io::Result<Vec<_>>>()
            .unwrap()
            .len(),
        4097
    );
    assert_eq!(claim(&directory).unwrap(), 0);
    assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 4097);
}

#[test]
fn successful_and_abandoned_owned_journals_only_clear_their_own_files() {
    let (temp, directory, retained_id) = fixture("version=2\nstate=published\n");
    for complete in [true, false] {
        let id = format!(
            "{}-{}",
            std::process::id(),
            if complete { 100 } else { 101 }
        );
        let mut file = directory.create_journal(&id).unwrap();
        assert!(storage::try_lock(&file).unwrap());
        writeln!(file, "version=3\nlock=flock\nstate=transferring").unwrap();
        let journal = TransferJournal {
            file,
            completed: false,
            sequence: 0,
            directory: JournalDirectory::open(temp.path(), false).unwrap().unwrap(),
            operation_id: id.clone(),
        };
        if complete {
            journal.complete().unwrap();
        } else {
            journal.abandon("cancelled").unwrap();
        }
        assert!(!temp.path().join(format!("operation-{id}.journal")).exists());
        assert!(temp
            .path()
            .join(format!("operation-{retained_id}.journal"))
            .exists());
    }
}
