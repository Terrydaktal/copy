//! Preview trees, change summaries, and terminal tree rendering.
#![allow(clippy::too_many_arguments)]

use crate::domain::{ChangeItem, ChangeKind, SrcObjKind};
use crate::output::{ENDC, FAIL, LIGHT_TEAL, OKGREEN, WARNING, WHITE};
use rustc_hash::FxHashMap;
use std::collections::{HashMap, HashSet};
use std::fmt::Write as FmtWrite;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[derive(Default, Clone)]
pub(crate) struct TreeNode {
    children: FxHashMap<String, TreeNode>,
    state: Option<&'static str>,
    is_dir: bool,
    explicit_added_dir: bool,
}

pub(crate) fn build_change_tree(items: &[ChangeItem]) -> TreeNode {
    let mut root = TreeNode {
        children: FxHashMap::default(),
        state: None,
        is_dir: true,
        explicit_added_dir: false,
    };

    for it in items {
        let mut p = it.rel.trim().trim_start_matches("./");
        if p.is_empty() {
            continue;
        }
        let leaf_is_dir = p.ends_with('/');
        p = p.trim_end_matches('/');
        if p.is_empty() {
            continue;
        }
        let mut parts = p.split('/').peekable();

        let leaf_state = match it.kind {
            ChangeKind::NewFile | ChangeKind::NewDir => "added",
            ChangeKind::RemovedFile | ChangeKind::RemovedDir => "removed",
            _ => "modified",
        };

        let mut node = &mut root;
        while let Some(part) = parts.next() {
            let is_leaf = parts.peek().is_none();
            node = node
                .children
                .entry(part.to_string())
                .or_insert_with(|| TreeNode {
                    children: FxHashMap::default(),
                    state: None,
                    is_dir: true,
                    explicit_added_dir: false,
                });

            if is_leaf {
                node.is_dir = leaf_is_dir;
                if it.kind == ChangeKind::NewDir {
                    node.explicit_added_dir = true;
                }
                match leaf_state {
                    "added" => {
                        if node.state.is_none() {
                            node.state = Some("added");
                        }
                    }
                    "removed" => node.state = Some("removed"),
                    _ => {
                        if node.state != Some("added") {
                            node.state = Some("modified");
                        }
                    }
                }
            } else {
                node.is_dir = true;
                if node.state != Some("added") {
                    node.state = Some("modified");
                }
            }
        }
    }

    fn normalize_new_directory_states(node: &mut TreeNode) {
        for child in node.children.values_mut() {
            normalize_new_directory_states(child);
        }
        if node.explicit_added_dir {
            let all_children_added = node
                .children
                .values()
                .all(|child| child.state == Some("added"));
            node.state = Some(if all_children_added {
                "added"
            } else {
                "modified"
            });
        }
    }

    normalize_new_directory_states(&mut root);
    root
}

#[derive(Clone)]
enum PreviewName<'a> {
    Borrowed(&'a str),
    Shared(Arc<str>),
}

impl PreviewName<'_> {
    fn as_str(&self) -> &str {
        match self {
            Self::Borrowed(name) => name,
            Self::Shared(name) => name,
        }
    }
}

#[derive(Clone)]
pub(crate) struct LevelEntry<'a> {
    name: PreviewName<'a>,
    state: &'a str,
    is_dir: bool,
    node: Option<&'a TreeNode>,
}

type DirectoryRows = Arc<[(Arc<str>, bool)]>;
type PreparedLevel<'a> = Arc<(Vec<LevelEntry<'a>>, HiddenStateCounts)>;

#[derive(Default)]
pub(crate) struct PreviewCache<'a> {
    directories: HashMap<PathBuf, DirectoryRows>,
    levels: HashMap<PathBuf, PreparedLevel<'a>>,
    configuration: Option<([usize; 6], bool, usize)>,
    retain_prepared_levels: bool,
}

impl PreviewCache<'_> {
    pub(crate) fn for_depth_retries(may_retry: bool) -> Self {
        Self {
            retain_prepared_levels: may_retry,
            ..Self::default()
        }
    }

    fn directory_rows(&mut self, directory: &Path) -> DirectoryRows {
        Arc::clone(
            self.directories
                .entry(directory.to_path_buf())
                .or_insert_with(|| {
                    let mut rows = Vec::new();
                    if directory.is_dir() {
                        if let Ok(entries) = fs::read_dir(directory) {
                            for entry in entries.flatten() {
                                let name: Arc<str> =
                                    entry.file_name().to_string_lossy().as_ref().into();
                                let is_dir =
                                    entry.file_type().map(|ty| ty.is_dir()).unwrap_or(false);
                                rows.push((name, is_dir));
                            }
                        }
                    }
                    rows.into()
                }),
        )
    }
}

#[derive(Default, Clone, Copy)]
pub(crate) struct HiddenStateCounts {
    new_count: usize,
    modified_count: usize,
    identical_count: usize,
    uncollided_count: usize,
    deleted_count: usize,
}

impl HiddenStateCounts {
    fn total(self) -> usize {
        self.new_count
            + self.modified_count
            + self.identical_count
            + self.uncollided_count
            + self.deleted_count
    }
}

pub(crate) fn join_rel(parent: &str, name: &str) -> String {
    if parent.is_empty() {
        name.to_string()
    } else {
        format!("{parent}/{name}")
    }
}

pub(crate) fn remap_item_under_prefix(item: &str, prefix: &str) -> String {
    if item.is_empty() {
        return format!("{prefix}/");
    }
    if item == prefix || item.starts_with(&format!("{prefix}/")) {
        item.to_string()
    } else {
        format!("{prefix}/{item}")
    }
}

pub(crate) fn remap_path_set_under_prefix(
    paths: &HashSet<String>,
    prefix: &str,
) -> HashSet<String> {
    paths
        .iter()
        .map(|item| {
            remap_item_under_prefix(item, prefix)
                .trim_end_matches('/')
                .to_string()
        })
        .collect()
}

pub(crate) fn state_sort_priority(state: &str) -> u8 {
    match state {
        "modified" | "replaced" => 0,
        "added" => 1,
        "removed" => 2,
        "identical" => 3,
        "uncollided" => 4,
        _ => 9,
    }
}

pub(crate) fn collect_level_entries<'a>(
    abs_dir: &Path,
    node: Option<&'a TreeNode>,
    extra: &HashMap<&'a str, &'static str>,
    source_display_paths: &'a HashSet<String>,
    rel_prefix: &str,
    dir_cache: &mut PreviewCache<'a>,
) -> Vec<LevelEntry<'a>> {
    let existing = dir_cache.directory_rows(abs_dir);
    let mut all = Vec::with_capacity(existing.len());
    let mut existing_is_dir: HashMap<&str, bool> = HashMap::new();
    let mut seen: HashSet<&str> = HashSet::with_capacity(existing.len());
    for (name, is_dir) in existing.iter() {
        seen.insert(name.as_ref());
        all.push(PreviewName::Shared(Arc::clone(name)));
        existing_is_dir.insert(name.as_ref(), *is_dir);
    }

    if let Some(n) = node {
        for k in n.children.keys() {
            if seen.insert(k.as_str()) {
                all.push(PreviewName::Borrowed(k));
            }
        }
    }
    for name in extra.keys() {
        if seen.insert(name) {
            all.push(PreviewName::Borrowed(name));
        }
    }

    let mut out = Vec::new();
    for name in all {
        let child = node.and_then(|n| n.children.get(name.as_str()));
        let mut state = extra.get(name.as_str()).copied();
        if state.is_none() {
            state = child.and_then(|c| c.state);
        }
        let mut state = state.unwrap_or("unchanged");
        if state == "unchanged" && !source_display_paths.is_empty() {
            let rel = join_rel(rel_prefix, name.as_str());
            state = if source_display_paths.contains(rel.as_str()) {
                "identical"
            } else {
                "uncollided"
            };
        }
        let full = abs_dir.join(name.as_str());
        let is_dir = child
            .map(|c| c.is_dir)
            .or_else(|| existing_is_dir.get(name.as_str()).copied())
            .unwrap_or_else(|| full.is_dir());
        out.push(LevelEntry {
            name,
            state,
            is_dir,
            node: child,
        });
    }
    out
}

pub(crate) fn select_level_entries<'a>(
    entries: &[LevelEntry<'a>],
    max_entries: usize,
    include_unchanged: bool,
) -> (Vec<LevelEntry<'a>>, HiddenStateCounts) {
    let mut ordered: Vec<&LevelEntry> = if include_unchanged {
        entries.iter().collect()
    } else {
        entries
            .iter()
            .filter(|e| matches!(e.state, "added" | "modified" | "replaced" | "removed"))
            .collect()
    };
    let compare_entries = |a: &&LevelEntry<'a>, b: &&LevelEntry<'a>| {
        let pa = state_sort_priority(a.state);
        let pb = state_sort_priority(b.state);
        pa.cmp(&pb).then(a.name.as_str().cmp(b.name.as_str()))
    };

    if ordered.len() > max_entries {
        let (_, _, _) = ordered.select_nth_unstable_by(max_entries, compare_entries);
        ordered.truncate(max_entries);
    }
    ordered.sort_unstable_by(compare_entries);
    let selected: Vec<LevelEntry<'a>> = ordered.into_iter().cloned().collect();
    let selected_names: HashSet<&str> = selected.iter().map(|e| e.name.as_str()).collect();

    let mut hidden = HiddenStateCounts::default();

    for e in entries {
        if selected_names.contains(e.name.as_str()) {
            continue;
        }
        match e.state {
            "added" => hidden.new_count += 1,
            "removed" => hidden.deleted_count += 1,
            "identical" => hidden.identical_count += 1,
            "uncollided" | "unchanged" => hidden.uncollided_count += 1,
            _ => hidden.modified_count += 1,
        }
    }

    (selected, hidden)
}

pub(crate) fn format_entry(entry: &LevelEntry, row_kind: Option<&str>) -> String {
    let name = fsx::terminal::escape_terminal_text(entry.name.as_str());
    let suffix = if entry.is_dir { "/" } else { "" };
    if row_kind == Some("replaced_old") {
        return format!("{FAIL}{}{} (old){ENDC}", name, suffix);
    }
    if row_kind == Some("replaced_new") {
        return format!("{OKGREEN}{}{} (new){ENDC}", name, suffix);
    }
    match entry.state {
        "removed" => format!("{FAIL}{}{} (removed){ENDC}", name, suffix),
        "added" => format!("{OKGREEN}{}{}{ENDC}", name, suffix),
        "modified" => format!("{WARNING}{}{}{ENDC}", name, suffix),
        "identical" => format!("{LIGHT_TEAL}{}{}{ENDC}", name, suffix),
        "uncollided" => format!("{WHITE}{}{}{ENDC}", name, suffix),
        _ => format!("{WHITE}{}{}{ENDC}", name, suffix),
    }
}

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

#[cfg(test)]
mod tests {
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
        let expected = format!(
            "├── {WARNING}new{ENDC}\n└── {LIGHT_TEAL}same{ENDC}\n... and 1 more uncollided\n"
        );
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
}

#[cfg(test)]
mod hidden_summary_tests {
    use super::*;
    #[test]
    fn format_hidden_top_summary_uses_requested_order_with_deleted_suffix() {
        let line = format_hidden_top_summary(1, 1, 1, 1, 1, false).expect("summary");
        assert_eq!(
            line,
            "1 more new 1 more modified 1 more identical 1 more uncollided 1 more deleted"
        );
    }

    #[test]
    fn format_hidden_top_summary_omits_zero_categories() {
        let line = format_hidden_top_summary(0, 0, 0, 4, 0, false).expect("summary");
        assert_eq!(line, "4 more uncollided");
    }

    #[test]
    fn format_hidden_top_summary_combines_identical_and_unchanged_when_requested() {
        let line = format_hidden_top_summary(0, 0, 3, 4, 0, true).expect("summary");
        assert_eq!(line, "7 more identical/uncollided");
    }
}
