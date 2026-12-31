use super::*;
use crate::domain::{DstObjKind, MergeCollisionPolicy};
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::PermissionsExt;
use tempfile::tempdir;

#[test]
fn serial_and_parallel_manifests_preserve_times_exclusions_and_links() {
    let td = tempdir().unwrap();
    let root = td.path();
    for i in 0..16 {
        let dir = root.join(format!("dir{i}"));
        fs::create_dir(&dir).unwrap();
        fs::write(dir.join("file"), b"data").unwrap();
    }
    fs::hard_link(root.join("dir0/file"), root.join("alias")).unwrap();
    std::os::unix::fs::symlink("dir1", root.join("link")).unwrap();
    let stamp = FileTime::from_unix_time(1_000_000, 0);
    let run = |parallel| {
        filetime::set_file_atime(root.join("dir0"), stamp).unwrap();
        let (dirs, files, times, complete) =
            scan_source_entries(&Default::default(), root, Some("dir1"), parallel, true);
        assert!(complete);
        assert_eq!(dirs.len(), 15);
        assert_eq!(times.len(), 16);
        assert_eq!(times.iter().find(|t| t.rel == "dir0").unwrap().atime, stamp);
        assert_eq!(files.len(), 17);
        assert!(files.iter().any(|f| f.is_symlink && &*f.rel == "link"));
        assert_eq!(files.iter().filter(|f| f.nlink == 2).count(), 2);
        let mut facts: Vec<_> = files
            .into_iter()
            .map(|f| (f.relative_path, f.dev, f.ino, f.size, f.mtime))
            .collect();
        facts.sort();
        facts
    };
    assert_eq!(run(false), run(true));
}

#[test]
fn destination_index_does_not_alias_percent_escapes_and_non_utf8_names() {
    let td = tempdir().expect("tempdir");
    let literal_percent = td.path().join("%FF");
    let invalid_byte = td.path().join(std::ffi::OsString::from_vec(vec![0xff]));
    fs::write(&literal_percent, b"literal").expect("write literal percent file");
    fs::write(&invalid_byte, b"invalid").expect("write non-UTF-8 file");

    let index = build_destination_index(&Default::default(), td.path());

    assert!(index.complete);
    assert_eq!(index.entries.len(), 2);
    assert_eq!(
        index.entries.get("%25FF").map(|entry| &entry.relative_path),
        Some(&PathBuf::from("%FF"))
    );
    assert_eq!(
        index.entries.get("%FF").map(|entry| &entry.relative_path),
        Some(&PathBuf::from(std::ffi::OsString::from_vec(vec![0xff])))
    );
}

#[test]
fn parallel_source_scan_marks_unreadable_subtrees_incomplete_when_permissions_apply() {
    let td = tempdir().expect("tempdir");
    let blocked = td.path().join("blocked");
    fs::create_dir(&blocked).expect("blocked directory");
    fs::write(blocked.join("hidden"), b"payload").expect("hidden file");
    fs::set_permissions(&blocked, fs::Permissions::from_mode(0o0)).expect("remove permissions");

    if fs::read_dir(&blocked).is_ok() {
        fs::set_permissions(&blocked, fs::Permissions::from_mode(0o700))
            .expect("restore permissions");
        return;
    }

    let (_, _, _, complete) =
        scan_source_entries(&Default::default(), td.path(), None, true, false);
    fs::set_permissions(&blocked, fs::Permissions::from_mode(0o700)).expect("restore permissions");
    assert!(!complete);
}

#[test]
fn pre_scan_file_counts_uncollided_siblings_for_file_target() {
    let td = tempdir().expect("tempdir");
    let src = td.path().join("src").join("auth.json");
    let dst_dir = td.path().join("dst").join("accounts");
    let dst_file = dst_dir.join("personal2.json");
    fs::create_dir_all(src.parent().expect("src parent")).expect("mkdir src");
    fs::create_dir_all(&dst_dir).expect("mkdir dst");
    fs::write(&src, b"token\n").expect("write src");
    fs::write(dst_dir.join("other.json"), b"other\n").expect("write sibling");

    let mut src_rel_files = FxHashSet::default();
    src_rel_files.insert(OsString::from("personal2.json"));
    let uncollided = destination_uncollided_files(&Default::default(), &dst_dir, &src_rel_files);
    assert!(!uncollided.incomplete);
    assert_eq!(uncollided.files, 1);

    let ps = pre_scan_file(
        &Default::default(),
        &src,
        &dst_file,
        DstObjKind::File,
        false,
        false,
        false,
        MergeCollisionPolicy::default(),
        true,
    );
    assert_eq!(ps.uncollided_files, 1);
}

#[test]
fn linked_aliases_across_batches_share_bytes_but_not_names_or_devices() {
    let td = tempdir().unwrap();
    fs::write(td.path().join("unrelated"), b"x").unwrap();
    let devices = fsx::storage::Devices::default();
    let dest = build_destination_index(&devices, td.path());
    // Split each group across planning batches; the middle batch has
    // identical inode numbers on a separate device.
    let files = (0..1536)
        .map(|i| {
            let rel: Arc<str> = format!("file-{i}").into();
            ScannedFileEntry {
                source_path: td.path().join(&*rel),
                relative_path: PathBuf::from(&*rel),
                rel: rel.clone(),
                identity_rel: rel,
                size: 17,
                is_symlink: false,
                dev: if (512..1024).contains(&i) { 2 } else { 1 },
                ino: i % 512 + 1,
                nlink: 2,
                mtime: None,
            }
        })
        .collect();
    let plan = plan_files(
        &devices,
        MediaKind::Nvme,
        td.path(),
        Some(&dest),
        "src",
        files,
        &DirectoryOptions {
            build_manifest: true,
            ..Default::default()
        },
    );
    assert_eq!(plan.add_files, 1536);
    assert_eq!(plan.manifest_copy_files.len(), 1536);
    assert_eq!(plan.planned_bytes, 1024 * 17);
}
