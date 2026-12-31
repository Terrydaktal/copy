//! Preview trees, change summaries, and terminal tree rendering.
#![allow(clippy::too_many_arguments)]

mod showall;
pub(crate) use showall::*;
mod summary;
pub(crate) use summary::*;
#[cfg(test)]
mod tests;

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
