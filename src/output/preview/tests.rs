use super::*;

fn change(kind: ChangeKind, rel: &str) -> ChangeItem {
    ChangeItem {
        kind,
        rel: rel.to_string(),
    }
}

#[test]
fn single_depth_preview_owns_rows_and_keeps_its_directory_snapshot() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("same"), b"same").unwrap();
    let tree = build_change_tree(&[change(ChangeKind::NewFile, "new")]);
    let source = HashSet::from(["same".into()]);
    let empty = HashSet::new();
    let mut cache = PreviewCache::default();
    let expected = format!("├── {OKGREEN}new{ENDC}\n└── {LIGHT_TEAL}same{ENDC}\n");
    for iteration in 0..2 {
        if iteration == 1 {
            fs::write(root.path().join("later"), b"later").unwrap();
        }
        let rendered = render_showall_tree_to_string_with_cache(
            root.path(),
            &tree,
            &source,
            true,
            &empty,
            &empty,
            &empty,
            &empty,
            1,
            10,
            Some(25),
            &mut cache,
        )
        .unwrap();
        assert_eq!(rendered, expected);
        assert!(cache.levels.is_empty());
        let snapshot = cache.directories.get(root.path()).unwrap();
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot[0].0.as_ref(), "same");
    }
}

#[test]
fn owned_and_cached_previews_match_across_depths_selection_and_line_limits() {
    let root = tempfile::tempdir().unwrap();
    for name in ["same", "other", "changed", "replaced", "gone"] {
        fs::write(root.path().join(name), b"existing").unwrap();
    }
    fs::create_dir(root.path().join("branch")).unwrap();
    let tree = build_change_tree(&[
        change(ChangeKind::ModFile, "changed"),
        change(ChangeKind::NewDir, "branch/"),
        change(ChangeKind::NewFile, "branch/leaf"),
    ]);
    let source = HashSet::from(["same".into()]);
    let empty = HashSet::new();
    let replaced = HashSet::from(["replaced".into()]);
    let removed = HashSet::from(["gone".into()]);
    for include_unchanged in [false, true] {
        for trunc in [1, 10] {
            for max_lines in [None, Some(25), Some(2)] {
                let mut owned = PreviewCache::for_depth_retries(false);
                let mut cached = PreviewCache::for_depth_retries(true);
                for depth in [1, 2] {
                    let render = |cache| {
                        render_showall_tree_to_string_with_cache(
                            root.path(),
                            &tree,
                            &source,
                            include_unchanged,
                            &empty,
                            &empty,
                            &replaced,
                            &removed,
                            depth,
                            trunc,
                            max_lines,
                            cache,
                        )
                    };
                    assert_eq!(render(&mut owned), render(&mut cached));
                    assert!(owned.levels.is_empty());
                    assert!(owned.directories.contains_key(root.path()));
                    assert!(cached.levels.contains_key(root.path()));
                }
            }
        }
    }
}

#[test]
fn prepared_preview_preserves_exact_rows_and_reuses_selection_across_depths() {
    let root = tempfile::tempdir().unwrap();
    for name in ["same", "other", "changed", "replaced", "gone"] {
        fs::write(root.path().join(name), b"old").unwrap();
    }
    fs::create_dir(root.path().join("branch")).unwrap();
    let tree = build_change_tree(&[
        change(ChangeKind::NewFile, "add"),
        change(ChangeKind::ModFile, "changed"),
        change(ChangeKind::NewDir, "branch/"),
        change(ChangeKind::NewFile, "branch/leaf"),
    ]);
    let source_paths = HashSet::from(["same".into()]);
    let empty = HashSet::new();
    let replaced = HashSet::from(["replaced".into()]);
    let removed = HashSet::from(["gone".into()]);
    let mut cache = PreviewCache::for_depth_retries(true);
    let expected_top = format!(
        "├── {WARNING}changed{ENDC}\n├── {FAIL}replaced (old){ENDC}\n\
         ├── {OKGREEN}replaced (new){ENDC}\n├── {OKGREEN}add{ENDC}\n\
         ├── {OKGREEN}branch/{ENDC}\n├── {FAIL}gone (removed){ENDC}\n\
         ├── {LIGHT_TEAL}same{ENDC}\n└── {WHITE}other{ENDC}\n"
    );
    let top = render_showall_tree_to_string_with_cache(
        root.path(),
        &tree,
        &source_paths,
        true,
        &empty,
        &empty,
        &replaced,
        &removed,
        1,
        10,
        Some(25),
        &mut cache,
    )
    .unwrap();
    assert_eq!(top, expected_top);
    let prepared_top = Arc::clone(cache.levels.get(root.path()).unwrap());
    let expected_deeper = expected_top.replace(
        &format!("├── {OKGREEN}branch/{ENDC}\n"),
        &format!("├── {OKGREEN}branch/{ENDC}\n│   └── {OKGREEN}leaf{ENDC}\n"),
    );
    let deeper = render_showall_tree_to_string_with_cache(
        root.path(),
        &tree,
        &source_paths,
        true,
        &empty,
        &empty,
        &replaced,
        &removed,
        2,
        10,
        Some(25),
        &mut cache,
    )
    .unwrap();
    assert_eq!(deeper, expected_deeper);
    assert!(Arc::ptr_eq(
        &prepared_top,
        cache.levels.get(root.path()).unwrap()
    ));
    assert!(render_showall_tree_to_string_with_cache(
        root.path(),
        &tree,
        &source_paths,
        true,
        &empty,
        &empty,
        &replaced,
        &removed,
        2,
        10,
        Some(8),
        &mut cache,
    )
    .is_none());
    let mut fresh_cache = PreviewCache::for_depth_retries(true);
    assert_eq!(
        render_showall_tree_to_string_with_cache(
            root.path(),
            &tree,
            &source_paths,
            true,
            &empty,
            &empty,
            &replaced,
            &removed,
            2,
            10,
            Some(25),
            &mut fresh_cache,
        )
        .unwrap(),
        expected_deeper
    );
}

#[test]
fn prepared_preview_keeps_top_k_order_hidden_counts_and_borrowed_names() {
    let root = tempfile::tempdir().unwrap();
    let items: Vec<_> = (0..1000)
        .rev()
        .map(|index| change(ChangeKind::ModFile, &format!("entry-{index:04}")))
        .collect();
    let tree = build_change_tree(&items);
    let empty = HashSet::new();
    let mut cache = PreviewCache::for_depth_retries(true);
    let rendered = render_showall_tree_to_string_with_cache(
        root.path(),
        &tree,
        &empty,
        false,
        &empty,
        &empty,
        &empty,
        &empty,
        1,
        2,
        None,
        &mut cache,
    )
    .unwrap();
    assert_eq!(
        rendered,
        format!(
            "├── {WARNING}entry-0000{ENDC}\n├── {WARNING}entry-0001{ENDC}\n\
         └── ... and 998 more modified\n"
        )
    );
    let prepared = cache.levels.get(root.path()).unwrap();
    assert_eq!(prepared.0.len(), 2);
    assert!(prepared
        .0
        .iter()
        .all(|entry| matches!(entry.name, PreviewName::Borrowed(_))));
    let wider = render_showall_tree_to_string_with_cache(
        root.path(),
        &tree,
        &empty,
        false,
        &empty,
        &empty,
        &empty,
        &empty,
        1,
        3,
        None,
        &mut cache,
    )
    .unwrap();
    assert!(wider.contains(&format!("├── {WARNING}entry-0002{ENDC}\n")));
    assert!(wider.ends_with("└── ... and 997 more modified\n"));
}

#[test]
fn prepared_preview_shares_cached_disk_names_and_keeps_hidden_state_summary() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("same"), b"same").unwrap();
    fs::write(root.path().join("other"), b"other").unwrap();
    let tree = build_change_tree(&[change(ChangeKind::NewFile, "new")]);
    let source = HashSet::from(["same".into()]);
    let empty = HashSet::new();
    let mut cache = PreviewCache::for_depth_retries(true);
    let rendered = render_showall_tree_to_string_with_cache(
        root.path(),
        &tree,
        &source,
        false,
        &empty,
        &empty,
        &empty,
        &empty,
        1,
        10,
        None,
        &mut cache,
    )
    .unwrap();
    assert_eq!(
        rendered,
        format!("├── {OKGREEN}new{ENDC}\n└── ... and 2 more identical/uncollided\n")
    );
    let rendered_all = render_showall_tree_to_string_with_cache(
        root.path(),
        &tree,
        &source,
        true,
        &empty,
        &empty,
        &empty,
        &empty,
        1,
        10,
        None,
        &mut cache,
    )
    .unwrap();
    assert_eq!(
        rendered_all,
        format!("├── {OKGREEN}new{ENDC}\n├── {LIGHT_TEAL}same{ENDC}\n└── {WHITE}other{ENDC}\n")
    );
    let prepared = cache.levels.get(root.path()).unwrap();
    let disk = cache.directories.get(root.path()).unwrap();
    for entry in &prepared.0 {
        if let PreviewName::Shared(name) = &entry.name {
            let cached = disk
                .iter()
                .find(|(cached, _)| cached.as_ref() == name.as_ref())
                .unwrap();
            assert!(Arc::ptr_eq(name, &cached.0));
        }
    }
}

#[test]
fn fallback_top_preview_keeps_collision_colours_truncation_and_cache_byte_parity() {
    let root = tempfile::tempdir().unwrap();
    for name in ["new", "same", "other"] {
        fs::write(root.path().join(name), b"existing").unwrap();
    }
    let items = [change(ChangeKind::NewFile, "new")];
    let source = HashSet::from(["same".into()]);
    let empty = HashSet::new();
    let expected =
        format!("├── {WARNING}new{ENDC}\n└── {LIGHT_TEAL}same{ENDC}\n... and 1 more uncollided\n");
    let mut cache = PreviewCache::default();
    for cached in [false, true] {
        let rendered = render_changed_top_preview_to_string_with_cache(
            root.path(),
            &items,
            &source,
            true,
            &empty,
            &empty,
            &empty,
            &empty,
            2,
            cached.then_some(&mut cache),
        );
        assert_eq!(rendered, expected);
    }
    let empty_selection = render_changed_top_preview_to_string_with_cache(
        root.path(),
        &items,
        &source,
        true,
        &empty,
        &empty,
        &empty,
        &empty,
        0,
        Some(&mut cache),
    );
    assert_eq!(
        empty_selection,
        "(no new additions)\n... and 1 more modified 1 more identical 1 more uncollided\n"
    );
}

#[test]
fn new_directory_with_new_children_stays_added() {
    let tree = build_change_tree(&[
        change(ChangeKind::NewDir, "lancedb/"),
        change(ChangeKind::NewDir, "lancedb/collection.lance/"),
        change(ChangeKind::NewFile, "lancedb/collection.lance/data"),
    ]);

    assert_eq!(
        tree.children.get("lancedb").and_then(|node| node.state),
        Some("added")
    );
    assert_eq!(
        tree.children
            .get("lancedb")
            .and_then(|node| node.children.get("collection.lance"))
            .and_then(|node| node.state),
        Some("added")
    );
}

#[test]
fn new_directory_with_a_collision_stays_modified() {
    let tree = build_change_tree(&[
        change(ChangeKind::NewDir, "lancedb/"),
        change(ChangeKind::NewFile, "lancedb/new"),
        change(ChangeKind::ModFile, "lancedb/existing"),
    ]);

    assert_eq!(
        tree.children.get("lancedb").and_then(|node| node.state),
        Some("modified")
    );
}
