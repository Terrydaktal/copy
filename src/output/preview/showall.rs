use super::*;

pub(crate) fn render_showall_level<'a>(
    abs_dir: &Path,
    node: Option<&'a TreeNode>,
    prefix: &str,
    extras: &HashMap<&'a str, &'static str>,
    source_display_paths: &'a HashSet<String>,
    rel_prefix: &str,
    include_unchanged: bool,
    depth: usize,
    max_depth: usize,
    trunc: usize,
    dir_cache: &mut PreviewCache<'a>,
    out: &mut String,
    max_lines: Option<usize>,
    line_count: &mut usize,
) -> bool {
    enum PreparedRows<'a> {
        Owned((Vec<LevelEntry<'a>>, HiddenStateCounts)),
        Cached(PreparedLevel<'a>),
    }

    let cached = if dir_cache.retain_prepared_levels {
        dir_cache.levels.get(abs_dir).map(Arc::clone)
    } else {
        None
    };
    let prepared = if let Some(prepared) = cached {
        PreparedRows::Cached(prepared)
    } else {
        let entries = collect_level_entries(
            abs_dir,
            node,
            extras,
            source_display_paths,
            rel_prefix,
            dir_cache,
        );
        let selected = select_level_entries(&entries, trunc, include_unchanged);
        if dir_cache.retain_prepared_levels {
            let prepared = Arc::new(selected);
            dir_cache
                .levels
                .insert(abs_dir.to_path_buf(), Arc::clone(&prepared));
            PreparedRows::Cached(prepared)
        } else {
            PreparedRows::Owned(selected)
        }
    };
    let (selected, hidden) = match &prepared {
        PreparedRows::Owned(rows) => rows,
        PreparedRows::Cached(rows) => rows.as_ref(),
    };

    enum Unit<'entry, 'tree> {
        Entry(&'entry LevelEntry<'tree>, Option<&'static str>),
        Summary(HiddenStateCounts),
    }

    let mut units: Vec<Unit> = Vec::new();
    for entry in selected {
        if entry.state == "replaced" {
            units.push(Unit::Entry(entry, Some("replaced_old")));
            units.push(Unit::Entry(entry, Some("replaced_new")));
        } else {
            units.push(Unit::Entry(entry, None));
        }
    }

    if hidden.total() > 0 {
        units.push(Unit::Summary(*hidden));
    }

    for (idx, unit) in units.iter().enumerate() {
        let last = idx + 1 == units.len();
        let branch = if last { "└── " } else { "├── " };

        match unit {
            Unit::Summary(hidden) => {
                if max_lines.map(|m| *line_count >= m).unwrap_or(false) {
                    return false;
                }
                if let Some(summary) = format_hidden_top_summary(
                    hidden.new_count,
                    hidden.modified_count,
                    hidden.identical_count,
                    hidden.uncollided_count,
                    hidden.deleted_count,
                    !include_unchanged,
                ) {
                    let _ = writeln!(out, "{prefix}{branch}... and {summary}");
                    *line_count += 1;
                }
            }
            Unit::Entry(entry, row_kind) => {
                if max_lines.map(|m| *line_count >= m).unwrap_or(false) {
                    return false;
                }
                let _ = writeln!(out, "{prefix}{branch}{}", format_entry(entry, *row_kind));
                *line_count += 1;
                let should_expand = row_kind.is_none()
                    && entry.is_dir
                    && depth + 1 < max_depth
                    && entry.state != "removed";
                if should_expand {
                    let child_prefix = format!("{prefix}{}", if last { "    " } else { "│   " });
                    let child_rel = join_rel(rel_prefix, entry.name.as_str());
                    let empty = HashMap::new();
                    if !render_showall_level(
                        &abs_dir.join(entry.name.as_str()),
                        entry.node,
                        &child_prefix,
                        &empty,
                        source_display_paths,
                        &child_rel,
                        include_unchanged,
                        depth + 1,
                        max_depth,
                        trunc,
                        dir_cache,
                        out,
                        max_lines,
                        line_count,
                    ) {
                        return false;
                    }
                }
            }
        }
    }
    true
}

pub(crate) fn render_showall_tree_to_string_with_cache<'a>(
    preview_root: &Path,
    tree: &'a TreeNode,
    source_display_paths: &'a HashSet<String>,
    include_unchanged: bool,
    extra_added: &'a HashSet<String>,
    extra_modified: &'a HashSet<String>,
    extra_replaced: &'a HashSet<String>,
    extra_removed: &'a HashSet<String>,
    max_depth: usize,
    trunc: usize,
    max_lines: Option<usize>,
    dir_cache: &mut PreviewCache<'a>,
) -> Option<String> {
    let configuration = (
        [
            tree as *const _ as usize,
            source_display_paths as *const _ as usize,
            extra_added as *const _ as usize,
            extra_modified as *const _ as usize,
            extra_replaced as *const _ as usize,
            extra_removed as *const _ as usize,
        ],
        include_unchanged,
        trunc,
    );
    if dir_cache.configuration != Some(configuration) {
        dir_cache.levels.clear();
        dir_cache.configuration = Some(configuration);
    }
    let mut root_extra: HashMap<&str, &'static str> = HashMap::new();
    for n in extra_added {
        root_extra.insert(n.as_str(), "added");
    }
    for n in extra_modified {
        if root_extra.get(n.as_str()).copied() != Some("added") {
            root_extra.insert(n.as_str(), "modified");
        }
    }
    for n in extra_replaced {
        root_extra.insert(n.as_str(), "replaced");
    }
    for n in extra_removed {
        root_extra.insert(n.as_str(), "removed");
    }

    let mut out = String::new();
    let mut line_count = 0usize;
    let ok = render_showall_level(
        preview_root,
        Some(tree),
        "",
        &root_extra,
        source_display_paths,
        "",
        include_unchanged,
        0,
        max_depth,
        trunc,
        dir_cache,
        &mut out,
        max_lines,
        &mut line_count,
    );
    if !ok {
        return None;
    }
    Some(out)
}
