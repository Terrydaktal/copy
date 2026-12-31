use super::backup::stage_backup_tree_with_buffer;
use super::*;
use filetime::set_file_times;
use std::os::unix::fs::PermissionsExt;

#[test]
fn rollback_never_replaces_an_arrival_or_deletes_a_reused_name() {
    let root = tempfile::tempdir().unwrap();
    let dest = root.path().join("name");
    fs::write(&dest, b"original").unwrap();
    let backup = reserve_existing(&dest, &dest.symlink_metadata().unwrap(), false).unwrap();
    fs::write(&dest, b"arrival").unwrap();
    let err = restore_or_retain(Some(&backup), &dest, io::Error::other("publish failed"));
    assert!(err.to_string().contains(&*backup.path.to_string_lossy()));
    assert_eq!(fs::read(&dest).unwrap(), b"arrival");
    assert_eq!(fs::read(&backup.path).unwrap(), b"original");
    let moved = root.path().join("saved");
    let slot = backup.path.clone();
    fs::rename(&slot, &moved).unwrap();
    fs::write(&slot, b"different").unwrap();
    assert!(backup.finish(&dest).is_err());
    assert_eq!(fs::read(&slot).unwrap(), b"different");
}

#[test]
fn rollback_restores_an_unoccupied_slot() {
    let root = tempfile::tempdir().unwrap();
    let dest = root.path().join("name");
    fs::create_dir(&dest).unwrap();
    let backup = reserve_existing(&dest, &dest.symlink_metadata().unwrap(), false).unwrap();
    let err = restore_or_retain(Some(&backup), &dest, io::Error::other("publish failed"));
    assert_eq!(err.to_string(), "publish failed");
    assert!(dest.is_dir());
    assert!(!backup.path.exists());
}

#[test]
fn staged_writes_use_exclusive_fd_not_reopened_path() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    fs::write(&source, b"new bytes").unwrap();
    let (fd, mut stage) = create_staged_file(root.path()).unwrap();
    let path: &Path = stage.as_ref();
    let original = root.path().join("original");
    fs::rename(path, &original).unwrap();
    fs::write(path, b"unrelated").unwrap();
    let mut reported = 0;
    let copied = copy_file_preserve_with_progress_buffer_inner(
        &source,
        path,
        MediaKind::Other,
        &mut Vec::new(),
        Some(fd),
        None,
        |bytes| reported += bytes,
    )
    .unwrap();
    assert_eq!((copied, reported), (9, 9));
    assert_eq!(fs::read(path).unwrap(), b"unrelated");
    assert_eq!(fs::read(original).unwrap(), b"new bytes");
    stage.disable_cleanup(true);
}

#[test]
fn preallocation_for_buffered_fallback_does_not_set_eof_or_offset() {
    let root = tempfile::tempdir().unwrap();
    let src = root.path().join("source");
    fs::write(&src, b"actual data").unwrap();
    let dst = root.path().join("destination");
    let mut file = File::create(&dst).unwrap();
    preallocate_keep_size(&file, 2 * 1024 * 1024);
    assert_eq!(file.metadata().unwrap().len(), 0);
    assert_eq!(file.stream_position().unwrap(), 0);
    let mut progress = 0;
    let n = copy_buffered(
        &mut File::open(src).unwrap(),
        &mut file,
        &mut [0u8; 4],
        MediaKind::Other,
        None,
        &mut |done| progress += done,
    )
    .unwrap();
    assert_eq!((n, progress), (11, 11));
    assert_eq!(fs::read(dst).unwrap(), b"actual data");
}

#[test]
fn verification_buffers_are_size_aware_reused_and_still_detect_corruption() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    let destination = root.path().join("destination");
    let mut buffers = VerificationBuffers::default();
    fs::write(&source, b"first").unwrap();
    fs::write(&destination, b"first").unwrap();
    verify_regular_file_pair_with_buffers(&source, &destination, &mut buffers).unwrap();
    assert_eq!(buffers.source.len(), 5);
    assert_eq!(buffers.destination.len(), 5);
    let allocation = (buffers.source.as_ptr(), buffers.destination.as_ptr());
    fs::write(&source, b"two").unwrap();
    fs::write(&destination, b"two").unwrap();
    verify_regular_file_pair_with_buffers(&source, &destination, &mut buffers).unwrap();
    assert_eq!(
        allocation,
        (buffers.source.as_ptr(), buffers.destination.as_ptr())
    );
    fs::write(&destination, b"bad").unwrap();
    let error =
        verify_regular_file_pair_with_buffers(&source, &destination, &mut buffers).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert!(error.to_string().contains("SHA-256"));
    fs::write(&source, []).unwrap();
    fs::write(&destination, []).unwrap();
    verify_regular_file_pair_with_buffers(&source, &destination, &mut buffers).unwrap();
    assert_eq!(
        allocation,
        (buffers.source.as_ptr(), buffers.destination.as_ptr())
    );
    fs::write(&source, vec![0x5a; 1024 * 1024 + 1]).unwrap();
    fs::write(&destination, vec![0x5a; 1024 * 1024 + 1]).unwrap();
    verify_regular_file_pair_with_buffers(&source, &destination, &mut buffers).unwrap();
    assert_eq!(buffers.source.len(), 1024 * 1024);
    assert_eq!(buffers.destination.len(), 1024 * 1024);
}

struct ShortReader<'a> {
    bytes: &'a [u8],
    maximum: usize,
    interrupt_once: bool,
}

impl Read for ShortReader<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.interrupt_once {
            self.interrupt_once = false;
            return Err(io::ErrorKind::Interrupted.into());
        }
        let count = self.maximum.min(buffer.len()).min(self.bytes.len());
        buffer[..count].copy_from_slice(&self.bytes[..count]);
        self.bytes = &self.bytes[count..];
        Ok(count)
    }
}

#[test]
fn sha_verification_keeps_uneven_short_reads_interrupts_and_length_failures_correct() {
    let mut buffers = VerificationBuffers::default();
    let mut source = ShortReader {
        bytes: b"the complete payload",
        maximum: 3,
        interrupt_once: true,
    };
    let mut destination = ShortReader {
        bytes: b"the complete payload",
        maximum: 7,
        interrupt_once: false,
    };
    verify_streams(&mut source, &mut destination, &mut buffers, 8).unwrap();
    assert!(verify_streams(&mut &b"short"[..], &mut &b"longer"[..], &mut buffers, 8).is_err());
    struct FailedReader;
    impl Read for FailedReader {
        fn read(&mut self, _buffer: &mut [u8]) -> io::Result<usize> {
            Err(io::ErrorKind::PermissionDenied.into())
        }
    }
    let error = verify_streams(&mut FailedReader, &mut &b"data"[..], &mut buffers, 8).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
}

#[test]
fn recursive_backup_buffer_stays_lazy_and_preserves_tree_metadata_and_symlinks() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    let destination = root.path().join("destination");
    fs::create_dir_all(source.join("nested")).unwrap();
    fs::write(source.join("nested/empty"), []).unwrap();
    symlink("nested/empty", source.join("link")).unwrap();
    fs::set_permissions(source.join("nested"), fs::Permissions::from_mode(0o750)).unwrap();
    let timestamp = FileTime::from_unix_time(1_600_000_000, 123);
    set_file_times(source.join("nested"), timestamp, timestamp).unwrap();
    let mut buffer = Vec::new();
    stage_backup_tree_with_buffer(&source, &destination, &mut buffer).unwrap();
    assert_eq!(buffer.capacity(), 0);
    assert_eq!(fs::read(destination.join("nested/empty")).unwrap(), b"");
    assert_eq!(
        fs::read_link(destination.join("link")).unwrap(),
        PathBuf::from("nested/empty")
    );
    let copied_metadata = fs::metadata(destination.join("nested")).unwrap();
    assert_eq!(copied_metadata.mode() & 0o777, 0o750);
    assert_eq!(
        FileTime::from_last_modification_time(&copied_metadata),
        timestamp
    );
    fs::write(source.join("nested/one"), b"one").unwrap();
    fs::write(source.join("nested/two"), b"two").unwrap();
    stage_backup_tree_with_buffer(&source, &root.path().join("nonempty"), &mut buffer).unwrap();
    assert_eq!(
        fs::read(root.path().join("nonempty/nested/one")).unwrap(),
        b"one"
    );
    assert_eq!(
        fs::read(root.path().join("nonempty/nested/two")).unwrap(),
        b"two"
    );
}

#[test]
fn transfer_buffer_reuses_storage_and_respects_small_chunks() {
    let mut buffer = Vec::new();
    assert_eq!(transfer_buffer(&mut buffer, 256 * 1024).len(), 256 * 1024);
    let allocation = buffer.as_ptr();
    assert_eq!(transfer_buffer(&mut buffer, 64 * 1024).len(), 64 * 1024);
    assert_eq!(buffer.as_ptr(), allocation);
}

#[test]
fn atomic_empty_copy_does_not_allocate_transfer_buffer() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    let destination = root.path().join("destination");
    fs::write(&source, []).unwrap();
    fs::write(&destination, b"old content").unwrap();
    let mut buffer = Vec::new();
    copy_file_preserve_atomic_with_progress_buffer(
        &source,
        &destination,
        MediaKind::Nvme,
        &mut buffer,
        false,
        None,
        |_| {},
    )
    .unwrap();
    assert_eq!(buffer.capacity(), 0);
    assert_eq!(fs::read(destination).unwrap(), b"");
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn destination_open_traverses_searchable_non_readable_ancestor() {
    let root = tempfile::tempdir().expect("temporary directory");
    let restricted = root.path().join("search-only");
    let parent = restricted.join("destination");
    fs::create_dir_all(&parent).expect("create destination parent");
    fs::set_permissions(&restricted, fs::Permissions::from_mode(0o111))
        .expect("make ancestor search-only");

    let destination = parent.join("copied-file");
    let opened = open_destination_for_update(&destination);
    fs::set_permissions(&restricted, fs::Permissions::from_mode(0o700))
        .expect("restore ancestor permissions");

    let mut file = opened.expect("open destination through search-only ancestor");
    file.write_all(b"copied").expect("write destination");
    file.flush().expect("flush destination");
    assert_eq!(fs::read(destination).expect("read destination"), b"copied");
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn directory_capability_walk_rejects_symlink_component() {
    let root = tempfile::tempdir().expect("temporary directory");
    let actual = root.path().join("actual");
    let link = root.path().join("link");
    fs::create_dir(&actual).expect("create actual directory");
    symlink(&actual, &link).expect("create directory symlink");

    assert!(PhysicalDirectory::open_handle(&link).is_err());
}

#[test]
fn copy_file_range_permission_errors_fall_back_only_on_android() {
    for errno in [nix::libc::EACCES, nix::libc::EPERM] {
        assert!(copy_file_range_should_fallback_for_platform(
            Some(errno),
            true
        ));
        assert!(!copy_file_range_should_fallback_for_platform(
            Some(errno),
            false
        ));
    }
}

#[test]
fn copy_file_range_unsupported_errors_fall_back_on_all_platforms() {
    for errno in [
        nix::libc::EXDEV,
        nix::libc::EINVAL,
        nix::libc::ENOSYS,
        nix::libc::EOPNOTSUPP,
    ] {
        assert!(copy_file_range_should_fallback_for_platform(
            Some(errno),
            false
        ));
    }
    assert!(!copy_file_range_should_fallback_for_platform(
        Some(nix::libc::EIO),
        true
    ));
    assert!(!copy_file_range_should_fallback_for_platform(None, true));
}

#[test]
fn verification_failure_does_not_publish() {
    let fixture = tempfile::tempdir().unwrap();
    let dir = fixture.path();
    let src = dir.join("new");
    let dst = dir.join("old");
    fs::write(&src, b"good").unwrap();
    fs::write(&dst, b"kept").unwrap();
    let mut buffers = VerificationBuffers::default();
    let result = copy_file_preserve_atomic_with_progress_buffer(
        &src,
        &dst,
        MediaKind::Other,
        &mut Vec::new(),
        false,
        Some(&mut buffers),
        |_| {
            let path = fs::read_dir(dir)
                .unwrap()
                .flatten()
                .find(|entry| {
                    entry
                        .file_name()
                        .as_bytes()
                        .starts_with(b".copy-rs-partial-")
                })
                .unwrap()
                .path();
            fs::write(path, b"bad!").unwrap();
        },
    );
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidData);
    assert_eq!(fs::read(&dst).unwrap(), b"kept");
    let anchor = dir.join("anchor");
    fs::write(&anchor, b"bad!").unwrap();
    let md = anchor.symlink_metadata().unwrap();
    let id = (md.dev(), md.ino());
    assert!(copy_hardlink_atomic(&anchor, id, &dst, Some((&src, &mut buffers))).is_err());
    fs::rename(&anchor, dir.join("saved-anchor")).unwrap();
    fs::write(&anchor, b"new!").unwrap();
    assert!(copy_hardlink_atomic(&anchor, id, &dst, None).is_err());
    assert_eq!(fs::read(&dst).unwrap(), b"kept");
    assert_eq!(fs::read_dir(dir).unwrap().count(), 4);
}

#[test]
fn verification_detects_post_copy_corruption() {
    let root = tempfile::tempdir().expect("temporary directory");
    let source = root.path().join("source");
    let destination = root.path().join("destination");
    fs::write(&source, b"verified bytes").expect("write source");
    copy_file_preserve_atomic_with_progress_buffer(
        &source,
        &destination,
        MediaKind::Other,
        &mut Vec::new(),
        false,
        None,
        |_| {},
    )
    .expect("copy source");
    verify_regular_file_pair(&source, &destination).expect("matching files verify");
    fs::write(&destination, b"corrupt").expect("corrupt destination");
    assert!(verify_regular_file_pair(&source, &destination).is_err());
}

#[test]
fn sparse_copy_preserves_logical_length_and_hole_when_supported() {
    let root = tempfile::tempdir().expect("temporary directory");
    let source = root.path().join("sparse-source");
    let destination = root.path().join("sparse-destination");
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&source)
        .expect("create sparse source");
    file.seek(SeekFrom::Start(1024 * 1024))
        .expect("seek sparse hole");
    file.write_all(b"tail").expect("write sparse tail");
    file.flush().expect("flush sparse source");
    let source_blocks = source.metadata().expect("source metadata").blocks();
    if source_blocks * 512 >= source.metadata().expect("source metadata").len() {
        return;
    }
    copy_file_preserve(&source, &destination).expect("copy sparse source");
    assert_eq!(
        destination.metadata().expect("destination metadata").len(),
        1024 * 1024 + 4
    );
    assert_eq!(
        destination
            .metadata()
            .expect("destination metadata")
            .blocks(),
        source_blocks
    );
    verify_regular_file_pair(&source, &destination).expect("verify sparse copy");
}

#[test]
fn cancellation_is_observed_before_writing() {
    let root = tempfile::tempdir().expect("temporary directory");
    let source = root.path().join("source");
    let destination = root.path().join("destination");
    fs::write(&source, b"cancelled").expect("write source");
    let cancelled = AtomicBool::new(true);
    let mut buffer = vec![0u8; 4096];
    let mut callback = |_| {};
    let source_file = File::open(&source).expect("open source");
    let destination_file = File::create(&destination).expect("create destination");
    let error = copy_buffered(
        &mut source_file.try_clone().expect("clone source"),
        &mut destination_file.try_clone().expect("clone destination"),
        &mut buffer,
        MediaKind::Other,
        Some(&cancelled),
        &mut callback,
    )
    .expect_err("cancelled copy must fail");
    assert_eq!(error.kind(), io::ErrorKind::Interrupted);
    assert_eq!(
        destination.metadata().expect("destination metadata").len(),
        0
    );
}

#[test]
fn staged_backup_populates_read_only_parents_before_restoring_modes() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    let sub = source.join("documents");
    let backup = root.path().join("backup");
    fs::create_dir_all(&sub).unwrap();
    fs::write(sub.join("file"), b"data").unwrap();
    fs::hard_link(sub.join("file"), source.join("alias")).unwrap();
    fs::set_permissions(&sub, fs::Permissions::from_mode(0o555)).unwrap();
    let result = stage_backup_tree(&source, &backup);
    let copied = backup.join("documents");
    let mode = copied.metadata().map(|meta| meta.mode() & 0o777);
    // Keep the disposable fixture removable even if an assertion fails.
    fs::set_permissions(&sub, fs::Permissions::from_mode(0o755)).unwrap();
    if mode.is_ok() {
        fs::set_permissions(&copied, fs::Permissions::from_mode(0o755)).unwrap();
    }
    result.unwrap();
    assert_eq!(mode.unwrap(), 0o555);
    assert_eq!(fs::read(copied.join("file")).unwrap(), b"data");
    let file = copied.join("file").metadata().unwrap();
    assert_eq!(file.ino(), backup.join("alias").metadata().unwrap().ino());
    assert_ne!(file.ino(), sub.join("file").metadata().unwrap().ino());
}
