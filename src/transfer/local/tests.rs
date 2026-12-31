use super::*;
use crate::domain::DstObjKind;
use crate::plan::{pre_scan_directory, pre_scan_file};
use std::ffi::OsString;
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::MetadataExt;
use tempfile::tempdir;

fn hardlink_manifest(source: &Path, destination: &Path) -> TransferManifest {
    pre_scan_directory(
        &Default::default(),
        source,
        destination,
        crate::plan::DirectoryOptions {
            build_manifest: true,

            ..Default::default()
        },
    )
    .transfer_manifest
    .unwrap()
}

#[test]
fn hardlink_publication_locks_are_shared_only_within_an_identity() {
    let root = tempdir().unwrap();
    let source = root.path().join("source");
    let destination = root.path().join("destination");
    fs::create_dir(&source).unwrap();
    fs::write(source.join("a1"), b"group-a").unwrap();
    fs::hard_link(source.join("a1"), source.join("a2")).unwrap();
    fs::write(source.join("b1"), b"group-b").unwrap();
    fs::hard_link(source.join("b1"), source.join("b2")).unwrap();
    let manifest = hardlink_manifest(&source, &destination);
    let groups = hardlink_publication_groups(&manifest);
    assert_eq!(groups.len(), 2);
    let a = fs::metadata(source.join("a1")).unwrap();
    let b = fs::metadata(source.join("b1")).unwrap();
    let group_a = &groups[&(a.dev(), a.ino())];
    let group_b = &groups[&(b.dev(), b.ino())];
    let mut unpublished = group_a.lock().unwrap();
    assert!(unpublished.is_none());
    assert!(group_a.try_lock().is_err());
    assert!(group_b.try_lock().is_ok());
    *unpublished = Some((destination.join("published-anchor"), (1, 2)));
    drop(unpublished);
    assert_eq!(
        group_a.lock().unwrap().as_ref(),
        Some(&(destination.join("published-anchor"), (1, 2)))
    );
}

#[test]
fn independent_hardlink_groups_publish_and_verify_with_multiple_workers() {
    let root = tempdir().unwrap();
    let source = root.path().join("source");
    let destination = root.path().join("destination");
    fs::create_dir(&source).unwrap();
    fs::create_dir(&destination).unwrap();
    for (group, payload) in [("a", b"group-a"), ("b", b"group-b")] {
        fs::write(source.join(format!("{group}0")), payload).unwrap();
        for index in 1..16 {
            fs::hard_link(
                source.join(format!("{group}0")),
                source.join(format!("{group}{index}")),
            )
            .unwrap();
        }
    }
    let manifest = hardlink_manifest(&source, &destination);
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(4)
        .build()
        .unwrap();
    let result = pool.install(|| {
        run_rust_transfer(
            &Default::default(),
            &source,
            &destination,
            false,
            SrcObjKind::Dir,
            TransferMode::Copy,
            32 * 7,
            Some(&manifest),
            MediaKind::Other,
            false,
            MergeCollisionPolicy::default(),
            false,
            true,
        )
    });
    assert_eq!(result.rc, 0);
    let a = fs::metadata(destination.join("a0")).unwrap();
    let b = fs::metadata(destination.join("b0")).unwrap();
    assert_ne!((a.dev(), a.ino()), (b.dev(), b.ino()));
    for (group, anchor, payload) in [("a", &a, b"group-a"), ("b", &b, b"group-b")] {
        for index in 0..16 {
            let path = destination.join(format!("{group}{index}"));
            assert_eq!(fs::read(&path).unwrap(), payload);
            let metadata = fs::metadata(path).unwrap();
            assert_eq!(
                (metadata.dev(), metadata.ino()),
                (anchor.dev(), anchor.ino())
            );
        }
    }
    assert!(!fs::read_dir(&destination).unwrap().any(|entry| {
        entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".copy-rs-partial-")
    }));
}

#[test]
fn failed_hardlink_member_preserves_its_destination_and_other_groups() {
    let root = tempdir().unwrap();
    let source = root.path().join("source");
    let destination = root.path().join("destination");
    fs::create_dir(&source).unwrap();
    fs::create_dir(&destination).unwrap();
    for group in ["a", "b"] {
        fs::write(source.join(format!("{group}1")), group.as_bytes()).unwrap();
        fs::hard_link(
            source.join(format!("{group}1")),
            source.join(format!("{group}2")),
        )
        .unwrap();
    }
    let manifest = hardlink_manifest(&source, &destination);
    fs::write(destination.join("a1"), b"previous destination").unwrap();
    fs::remove_file(source.join("a1")).unwrap();
    let result = run_rust_transfer(
        &Default::default(),
        &source,
        &destination,
        false,
        SrcObjKind::Dir,
        TransferMode::Copy,
        4,
        Some(&manifest),
        MediaKind::Other,
        false,
        MergeCollisionPolicy::default(),
        false,
        true,
    );
    assert_eq!(result.rc, 1);
    assert_eq!(
        fs::read(destination.join("a1")).unwrap(),
        b"previous destination"
    );
    assert_eq!(fs::read(destination.join("b1")).unwrap(), b"b");
    assert_eq!(fs::read(destination.join("b2")).unwrap(), b"b");
    assert_eq!(
        fs::metadata(destination.join("b1")).unwrap().ino(),
        fs::metadata(destination.join("b2")).unwrap().ino()
    );
}

#[test]
fn non_utf8_file_root_keeps_exact_basename_in_preview_and_transfer() {
    let td = tempdir().expect("tempdir");
    let source_parent = td.path().join("source-parent");
    let destination = td.path().join("destination");
    fs::create_dir(&source_parent).expect("source parent");
    fs::create_dir(&destination).expect("destination");
    let source_name = OsString::from_vec(b"file-\xff".to_vec());
    let source = source_parent.join(&source_name);
    fs::write(&source, b"payload").expect("source file");

    let scan = pre_scan_file(
        &Default::default(),
        &source,
        &destination,
        DstObjKind::DirExisting,
        true,
        true,
        false,
        MergeCollisionPolicy::default(),
        true,
    );
    assert!(scan.scan_complete);
    assert_eq!(scan.change_preview.len(), 1);
    assert_eq!(scan.change_preview[0].rel, "file-%FF");

    let outcome = run_rust_transfer(
        &Default::default(),
        &source,
        &destination,
        false,
        SrcObjKind::File,
        TransferMode::Copy,
        scan.planned_bytes,
        None,
        MediaKind::Other,
        false,
        MergeCollisionPolicy::default(),
        false,
        false,
    );
    assert_eq!(outcome.rc, 0);
    assert_eq!(
        fs::read(destination.join(&source_name)).unwrap(),
        b"payload"
    );
    assert!(!destination.join("source").exists());
    assert!(!destination.join("file-%FF").exists());
}

#[test]
fn non_utf8_directory_root_keeps_exact_basename_in_preview_and_transfer() {
    let td = tempdir().expect("tempdir");
    let source_parent = td.path().join("source-parent");
    let destination = td.path().join("destination");
    fs::create_dir(&source_parent).expect("source parent");
    fs::create_dir(&destination).expect("destination");
    let source_name = OsString::from_vec(b"dir-\xff".to_vec());
    let source = source_parent.join(&source_name);
    fs::create_dir(&source).expect("source directory");
    fs::write(source.join("payload"), b"directory payload").expect("source child");

    let scan = pre_scan_directory(
        &Default::default(),
        &source,
        &destination,
        crate::plan::DirectoryOptions {
            include_root: true,
            build_manifest: true,

            build_source_display_paths: true,
            collect_file_relation_breakdown: true,

            ..Default::default()
        },
    );
    assert!(scan.scan_complete);
    assert!(scan
        .change_preview
        .iter()
        .any(|entry| entry.rel == "dir-%FF/"));
    let manifest = scan.transfer_manifest.expect("transfer manifest");

    let outcome = run_rust_transfer(
        &Default::default(),
        &source,
        &destination,
        true,
        SrcObjKind::Dir,
        TransferMode::Copy,
        scan.planned_bytes,
        Some(&manifest),
        MediaKind::Other,
        false,
        MergeCollisionPolicy::default(),
        false,
        false,
    );
    assert_eq!(outcome.rc, 0);
    assert_eq!(
        fs::read(destination.join(&source_name).join("payload")).unwrap(),
        b"directory payload"
    );
    assert!(!destination.join("dir-%FF").exists());
}

#[test]
fn directory_transfer_requires_a_manifest_and_keeps_exact_non_utf8_descendant_paths() {
    let td = tempdir().expect("tempdir");
    let source = td.path().join("source");
    let destination = td.path().join("destination");
    let child_name = OsString::from_vec(b"child-\xff".to_vec());
    fs::create_dir(&source).expect("source directory");
    fs::create_dir(&destination).expect("destination directory");
    fs::create_dir(source.join(&child_name)).expect("non-UTF-8 child directory");
    fs::write(source.join(&child_name).join("payload"), b"payload").expect("source child");

    let outcome = run_rust_transfer(
        &Default::default(),
        &source,
        &destination,
        true,
        SrcObjKind::Dir,
        TransferMode::Copy,
        7,
        None,
        MediaKind::Other,
        false,
        MergeCollisionPolicy::default(),
        false,
        false,
    );

    assert_ne!(outcome.rc, 0);
    assert!(!destination.join("source").exists());
    let plan = hardlink_manifest(&source, &destination.join("source"));
    let outcome = run_rust_transfer(
        &Default::default(),
        &source,
        &destination,
        true,
        SrcObjKind::Dir,
        TransferMode::Copy,
        7,
        Some(&plan),
        MediaKind::Other,
        false,
        MergeCollisionPolicy::default(),
        false,
        false,
    );
    assert_eq!(outcome.rc, 0);
    assert_eq!(
        fs::read(destination.join("source").join(&child_name).join("payload")).unwrap(),
        b"payload"
    );
    assert!(!destination.join("source").join("child-%FF").exists());
}
