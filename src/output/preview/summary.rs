use super::*;

pub(crate) struct TopPreviewData {
    root: PathBuf,
    top_states: HashMap<String, &'static str>,
    top_is_dir: HashMap<String, bool>,
    unchanged_identical: usize,
    unchanged_uncollided: usize,
}

fn collect_top_level_preview_with_cache(
    preview_root: &Path,
    preview_items: &[ChangeItem],
    source_top_entries: &HashSet<String>,
    include_unchanged: bool,
    extra_added: &HashSet<String>,
    extra_modified: &HashSet<String>,
    extra_replaced: &HashSet<String>,
    extra_removed: &HashSet<String>,
    dir_cache: Option<&mut PreviewCache<'_>>,
) -> TopPreviewData {
    let root = preview_root.to_path_buf();

    let mut existing_entries: HashSet<String> = HashSet::new();
    if let Some(cache) = dir_cache {
        let entries = cache.directory_rows(&root);
        for (name, _) in entries.iter() {
            existing_entries.insert(name.to_string());
        }
    } else if root.is_dir() {
        if let Ok(rd) = fs::read_dir(&root) {
            for e in rd.flatten() {
                existing_entries.insert(e.file_name().to_string_lossy().to_string());
            }
        }
    }

    let mut top_states: HashMap<String, &'static str> = HashMap::new();
    let mut top_is_dir: HashMap<String, bool> = HashMap::new();
    let mut unchanged_identical = 0usize;
    let mut unchanged_uncollided = 0usize;

    for it in preview_items {
        let mut item = it.rel.trim().trim_start_matches("./");
        if item.is_empty() {
            continue;
        }
        let is_dir = item.ends_with('/');
        item = item.trim_end_matches('/');
        if item.is_empty() {
            continue;
        }
        let top = item.split('/').next().unwrap_or("").to_string();
        if top.is_empty() {
            continue;
        }

        if is_dir || item.contains('/') {
            top_is_dir.insert(top.clone(), true);
        } else {
            top_is_dir.entry(top.clone()).or_insert(false);
        }

        let state = match it.kind {
            ChangeKind::NewFile | ChangeKind::NewDir => "added",
            ChangeKind::RemovedFile | ChangeKind::RemovedDir => "removed",
            _ => "modified",
        };

        let prev = top_states.get(&top).copied();
        if prev == Some("added") {
            continue;
        }
        if state == "added" || prev.is_none() {
            top_states.insert(top, state);
        } else {
            top_states.insert(top, "modified");
        }
    }

    for n in extra_added {
        top_states.insert(n.clone(), "added");
    }
    for n in extra_modified {
        if top_states.get(n).copied() != Some("added") {
            top_states.insert(n.clone(), "modified");
        }
    }
    for n in extra_replaced {
        top_states.insert(n.clone(), "replaced");
    }
    for n in extra_removed {
        top_states.insert(n.clone(), "removed");
    }

    for (name, state) in &mut top_states {
        if *state == "added" && existing_entries.contains(name) {
            *state = "modified";
        }
    }

    if include_unchanged {
        for name in existing_entries {
            if top_states.contains_key(&name) {
                continue;
            }
            if source_top_entries.contains(name.as_str()) {
                top_states.insert(name, "identical");
            } else {
                top_states.insert(name, "uncollided");
            }
        }
    } else {
        for name in &existing_entries {
            if top_states.contains_key(name) {
                continue;
            }
            if source_top_entries.contains(name.as_str()) {
                unchanged_identical += 1;
            } else {
                unchanged_uncollided += 1;
            }
        }
    }

    TopPreviewData {
        root,
        top_states,
        top_is_dir,
        unchanged_identical,
        unchanged_uncollided,
    }
}

pub(crate) fn collect_source_top_entries(
    src_mnt: &Path,
    src_obj_kind: SrcObjKind,
    include_root: bool,
    simple_rename_dst: Option<&str>,
    rename_target_only: Option<&str>,
    rename_target_is_dir: bool,
) -> HashSet<String> {
    let mut out = HashSet::new();
    let rename_target_name = simple_rename_dst
        .or_else(|| {
            if (src_obj_kind == SrcObjKind::Dir && rename_target_is_dir)
                || src_obj_kind == SrcObjKind::File
            {
                rename_target_only
            } else {
                None
            }
        })
        .map(|s| s.trim_end_matches('/'))
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string());

    match src_obj_kind {
        SrcObjKind::File => {
            if let Some(name) = rename_target_name {
                out.insert(name);
            } else if let Some(name) = src_mnt.file_name().map(|s| s.to_string_lossy().to_string())
            {
                out.insert(name);
            }
        }
        SrcObjKind::Dir => {
            if include_root {
                if let Some(name) = rename_target_name {
                    out.insert(name);
                } else if let Some(name) =
                    src_mnt.file_name().map(|s| s.to_string_lossy().to_string())
                {
                    out.insert(name);
                }
            } else if let Ok(rd) = fs::read_dir(src_mnt) {
                for e in rd.flatten() {
                    out.insert(e.file_name().to_string_lossy().to_string());
                }
            }
        }
    }
    out
}

pub(crate) fn render_changed_top_preview_to_string_with_cache(
    preview_root: &Path,
    preview_items: &[ChangeItem],
    source_top_entries: &HashSet<String>,
    include_unchanged: bool,
    extra_added: &HashSet<String>,
    extra_modified: &HashSet<String>,
    extra_replaced: &HashSet<String>,
    extra_removed: &HashSet<String>,
    max_top_entries: usize,
    mut dir_cache: Option<&mut PreviewCache<'_>>,
) -> String {
    let d = collect_top_level_preview_with_cache(
        preview_root,
        preview_items,
        source_top_entries,
        include_unchanged,
        extra_added,
        extra_modified,
        extra_replaced,
        extra_removed,
        dir_cache.take(),
    );

    let mut visible_ordered_names: Vec<(&String, &&str)> = d.top_states.iter().collect();
    let compare_top = |(name_a, state_a): &(&String, &&str),
                       (name_b, state_b): &(&String, &&str)| {
        state_sort_priority(state_a)
            .cmp(&state_sort_priority(state_b))
            .then(name_a.cmp(name_b))
    };
    if visible_ordered_names.len() > max_top_entries {
        let (_, _, _) = visible_ordered_names.select_nth_unstable_by(max_top_entries, compare_top);
        visible_ordered_names.truncate(max_top_entries);
    }
    visible_ordered_names.sort_unstable_by(compare_top);

    let visible_names: Vec<String> = visible_ordered_names
        .iter()
        .map(|(name, _)| (*name).clone())
        .collect();
    let visible_set: HashSet<&str> = visible_names.iter().map(String::as_str).collect();

    let mut hidden_new = 0usize;
    let mut hidden_modified = 0usize;
    let mut hidden_identical = d.unchanged_identical;
    let mut hidden_uncollided = d.unchanged_uncollided;
    let mut hidden_removed = 0usize;

    for (name, state) in &d.top_states {
        if visible_set.contains(name.as_str()) {
            continue;
        }
        match *state {
            "added" => hidden_new += 1,
            "removed" => hidden_removed += 1,
            "identical" => hidden_identical += 1,
            "uncollided" => hidden_uncollided += 1,
            _ => hidden_modified += 1,
        }
    }

    if visible_names.is_empty() {
        let mut out = String::new();
        let _ = writeln!(out, "(no new additions)");
        if let Some(summary) = format_hidden_top_summary(
            hidden_new,
            hidden_modified,
            hidden_identical,
            hidden_uncollided,
            hidden_removed,
            !include_unchanged,
        ) {
            let _ = writeln!(out, "... and {summary}");
        }
        out
    } else {
        let mut out = String::new();
        let mut rows: Vec<(String, String, bool)> = Vec::new();
        for name in visible_names {
            let full = d.root.join(&name);
            let is_dir = d
                .top_is_dir
                .get(&name)
                .copied()
                .unwrap_or_else(|| full.is_dir());
            let state = d.top_states.get(&name).copied().unwrap_or("modified");
            if state == "replaced" {
                rows.push(("replaced_old".to_string(), name.clone(), is_dir));
                rows.push(("replaced_new".to_string(), name.clone(), is_dir));
            } else {
                rows.push(("single".to_string(), name.clone(), is_dir));
            }
        }

        for (idx, (kind, name, is_dir)) in rows.iter().enumerate() {
            let last = idx + 1 == rows.len();
            let branch = if last { "└── " } else { "├── " };
            let suffix = if *is_dir { "/" } else { "" };
            let state = d.top_states.get(name).copied().unwrap_or("modified");
            let (color, label) = if kind == "replaced_old" {
                (FAIL, " (old)")
            } else if kind == "replaced_new" {
                (OKGREEN, " (new)")
            } else if state == "removed" {
                (FAIL, " (removed)")
            } else if state == "added" {
                (OKGREEN, "")
            } else if state == "identical" {
                (LIGHT_TEAL, "")
            } else if state == "uncollided" {
                (WHITE, "")
            } else {
                (WARNING, "")
            };
            let _ = writeln!(out, "{branch}{color}{name}{suffix}{label}{ENDC}");
        }
        if let Some(summary) = format_hidden_top_summary(
            hidden_new,
            hidden_modified,
            hidden_identical,
            hidden_uncollided,
            hidden_removed,
            !include_unchanged,
        ) {
            let _ = writeln!(out, "... and {summary}");
        }
        out
    }
}

pub(crate) fn print_changed_top_preview(
    preview_root: &Path,
    preview_items: &[ChangeItem],
    source_top_entries: &HashSet<String>,
    include_unchanged: bool,
    extra_added: &HashSet<String>,
    extra_modified: &HashSet<String>,
    extra_replaced: &HashSet<String>,
    extra_removed: &HashSet<String>,
    max_top_entries: usize,
) {
    print_changed_top_preview_with_cache(
        preview_root,
        preview_items,
        source_top_entries,
        include_unchanged,
        extra_added,
        extra_modified,
        extra_replaced,
        extra_removed,
        max_top_entries,
        None,
    );
}

pub(crate) fn print_changed_top_preview_with_cache(
    preview_root: &Path,
    preview_items: &[ChangeItem],
    source_top_entries: &HashSet<String>,
    include_unchanged: bool,
    extra_added: &HashSet<String>,
    extra_modified: &HashSet<String>,
    extra_replaced: &HashSet<String>,
    extra_removed: &HashSet<String>,
    max_top_entries: usize,
    dir_cache: Option<&mut PreviewCache<'_>>,
) {
    let out = render_changed_top_preview_to_string_with_cache(
        preview_root,
        preview_items,
        source_top_entries,
        include_unchanged,
        extra_added,
        extra_modified,
        extra_replaced,
        extra_removed,
        max_top_entries,
        dir_cache,
    );
    print!("{out}");
    println!();
}

pub(crate) fn format_hidden_top_summary(
    hidden_new: usize,
    hidden_modified: usize,
    hidden_identical: usize,
    hidden_uncollided: usize,
    hidden_deleted: usize,
    combine_unchanged: bool,
) -> Option<String> {
    let mut parts: Vec<String> = Vec::new();
    if hidden_new > 0 {
        parts.push(format!("{hidden_new} more new"));
    }
    if hidden_modified > 0 {
        parts.push(format!("{hidden_modified} more modified"));
    }
    if combine_unchanged {
        let combined = hidden_identical + hidden_uncollided;
        if combined > 0 {
            parts.push(format!("{combined} more identical/uncollided"));
        }
    } else {
        if hidden_identical > 0 {
            parts.push(format!("{hidden_identical} more identical"));
        }
        if hidden_uncollided > 0 {
            parts.push(format!("{hidden_uncollided} more uncollided"));
        }
    }
    if hidden_deleted > 0 {
        parts.push(format!("{hidden_deleted} more deleted"));
    }
    if !parts.is_empty() {
        Some(parts.join(" "))
    } else {
        None
    }
}
