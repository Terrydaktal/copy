use super::*;

pub(crate) fn top_level_rel_component(rel: &str) -> Option<&str> {
    let trimmed = rel.trim_start_matches("./").trim_start_matches('/');
    let first = trimmed.split('/').next().unwrap_or("");
    if first.is_empty() {
        None
    } else {
        Some(first)
    }
}

pub(crate) fn rel_matches_prefix(rel: &str, prefix: &str) -> bool {
    rel == prefix
        || rel
            .strip_prefix(prefix)
            .map(|suffix| suffix.starts_with('/'))
            .unwrap_or(false)
}

pub(crate) fn add_parent_dir_chain(rel: &str, include_root: bool, out: &mut FxHashSet<String>) {
    if rel.is_empty() {
        return;
    }
    let mut cur = rel;
    loop {
        match cur.rfind('/') {
            Some(idx) => {
                let parent = &cur[..idx];
                if parent.is_empty() {
                    if include_root {
                        out.insert(String::new());
                    }
                    break;
                }
                out.insert(parent.to_string());
                cur = parent;
            }
            None => {
                if include_root {
                    out.insert(String::new());
                }
                break;
            }
        }
    }
}

pub(crate) fn normalize_rel(path: &Path) -> String {
    // Join actual path components so a literal backslash in a Unix filename
    // is preserved instead of being mistaken for a directory separator.
    path.iter()
        .map(|component| component.to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}

fn path_components_are_utf8(path: &Path) -> bool {
    path.iter().all(|component| component.to_str().is_some())
}

pub(super) fn lossless_rel(path: &Path) -> String {
    fsx::encode_lossless_path(path)
}

pub(super) fn display_rel_path(path: &Path) -> String {
    if path_components_are_utf8(path) {
        normalize_rel(path)
    } else {
        lossless_rel(path)
    }
}

pub(crate) fn map_dir_dest_path(
    include_root: bool,
    src_base: &OsStr,
    rel: &str,
    dst_base: &Path,
) -> PathBuf {
    if include_root {
        if rel.is_empty() {
            dst_base.join(src_base)
        } else {
            dst_base.join(src_base).join(rel)
        }
    } else if rel.is_empty() {
        dst_base.to_path_buf()
    } else {
        dst_base.join(rel)
    }
}

pub(crate) fn map_dir_dest_relative_path(
    include_root: bool,
    src_base: &OsStr,
    rel: &Path,
    dst_base: &Path,
) -> PathBuf {
    if include_root {
        dst_base.join(src_base).join(rel)
    } else {
        dst_base.join(rel)
    }
}

pub(crate) fn map_display_rel(include_root: bool, src_base: &str, rel: &str) -> String {
    if include_root {
        if rel.is_empty() {
            format!("{src_base}/")
        } else {
            format!("{src_base}/{rel}")
        }
    } else if rel.is_empty() {
        String::new()
    } else {
        rel.to_string()
    }
}

pub(crate) fn bounded_preview_change(
    rel: String,
    kind: ChangeKind,
    depth: Option<usize>,
) -> (String, ChangeKind) {
    let Some(depth) = depth.filter(|depth| *depth > 0) else {
        return (rel, kind);
    };
    let components: Vec<&str> = rel.trim_end_matches('/').split('/').collect();
    if components.len() <= depth {
        return (rel, kind);
    }
    let mut bounded = components[..depth].join("/");
    bounded.push('/');
    let bounded_kind = match kind {
        ChangeKind::NewFile => ChangeKind::NewDir,
        ChangeKind::RemovedFile => ChangeKind::RemovedDir,
        other => other,
    };
    (bounded, bounded_kind)
}

pub(crate) fn insert_preview_change(
    changes: &mut FxHashMap<String, ChangeKind>,
    rel: String,
    kind: ChangeKind,
    depth: Option<usize>,
) {
    let (rel, kind) = bounded_preview_change(rel, kind, depth);
    changes
        .entry(rel)
        .and_modify(|existing| {
            if matches!(kind, ChangeKind::ModFile) {
                *existing = kind;
            }
        })
        .or_insert(kind);
}
