//! Per-name classification and task-local reduction into one transfer manifest.

use super::*;
use rayon::prelude::*;

#[derive(Default)]
pub(super) struct FilePlan {
    pub(super) add_files: u64,
    pub(super) mod_files: u64,
    pub(super) regular_matches: u64,
    pub(super) displaced_dirs: FxHashSet<Arc<str>>,
    pub(super) planned_bytes: u64,
    pub(super) detailed_changes: FxHashMap<String, ChangeKind>,
    pub(super) manifest_copy_files: Vec<ManifestFileEntry>,
    pub(super) manifest_identical_files: Vec<ManifestFileEntry>,
    pub(super) changed_parent_dirs: FxHashSet<String>,
    pub(super) planned_change_count: u64,
    pub(super) file_relation_breakdown: FileRelationBreakdown,
    links: FxHashMap<(u64, u64), u64>,
}

impl FilePlan {
    fn merge(mut self, other: Self) -> Self {
        self.add_files += other.add_files;
        self.mod_files += other.mod_files;
        self.regular_matches += other.regular_matches;
        self.displaced_dirs.extend(other.displaced_dirs);
        self.planned_bytes += other.planned_bytes;
        for (rel, kind) in other.detailed_changes {
            insert_preview_change(&mut self.detailed_changes, rel, kind, None);
        }
        self.manifest_copy_files.extend(other.manifest_copy_files);
        self.manifest_identical_files
            .extend(other.manifest_identical_files);
        self.changed_parent_dirs.extend(other.changed_parent_dirs);
        self.planned_change_count += other.planned_change_count;
        self.file_relation_breakdown
            .add_assign(other.file_relation_breakdown);

        self.links.extend(other.links);
        self
    }
}

pub(super) fn plan_files(
    devices: &fsx::storage::Devices,
    source_media: MediaKind,
    destination_root: &Path,
    destination_index: Option<&DestinationIndex>,
    src_base_display: &str,
    files: Vec<ScannedFileEntry>,
    options: &DirectoryOptions<'_>,
) -> FilePlan {
    let DirectoryOptions {
        include_root,
        build_manifest,
        retain_identical_manifest,
        collect_file_relation_breakdown,
        sync_mode,
        replace_dest_symlink,
        merge_collision_policy,
        bounded_preview_depth,
        ..
    } = *options;
    let classify = |mut acc: FilePlan, entry: ScannedFileEntry| {
        let rel = &entry.rel;
        let size = entry.size;
        let is_symlink = entry.is_symlink;
        let destination =
            destination_index.and_then(|index| index.entries.get(entry.identity_rel.as_ref()));
        if let Some(dst) = destination {
            if dst.kind == DestinationKind::Directory {
                acc.displaced_dirs.insert(Arc::clone(&entry.identity_rel));
            }
            if !is_symlink && dst.kind == DestinationKind::Regular {
                acc.regular_matches += 1;
            }
        }
        let mut follow_destination_link = false;
        // Keep presentation independent from execution: relation_change always uses
        // type/size/mtime, while planned_change follows the selected collision policy.
        let (planned_change, relation_change) = match destination {
            None => (Some(ChangeKind::NewFile), Some(ChangeKind::NewFile)),
            Some(dst) if is_symlink => {
                let unchanged = dst.link_target.as_ref().is_some_and(|target| {
                    fs::read_link(&entry.source_path).is_ok_and(|src| src == *target)
                });
                let change = (!unchanged).then_some(ChangeKind::ModFile);
                (change, change)
            }
            Some(dst) => {
                let dst_path = destination_root.join(&entry.relative_path);
                let dst_is_symlink = dst.kind == DestinationKind::Symlink;
                follow_destination_link = dst_is_symlink && !sync_mode && !replace_dest_symlink;
                let (dst_size, dst_mtime) = if follow_destination_link {
                    let target = fs::metadata(&dst_path).ok();
                    (
                        target
                            .as_ref()
                            .filter(|meta| meta.is_file())
                            .map(fs::Metadata::len),
                        target.and_then(|meta| meta.modified().ok()),
                    )
                } else {
                    (
                        (dst.kind == DestinationKind::Regular).then_some(dst.size),
                        dst.mtime,
                    )
                };
                let comparable = super::super::comparison_mtime(
                    || entry.source_path.clone(),
                    &dst_path,
                    size,
                    entry.mtime,
                    dst_size,
                    dst_mtime,
                );
                if collect_file_relation_breakdown && !dst_is_symlink {
                    if let Some(breakdown) =
                        classify_file_relation(size, entry.mtime, dst_size, comparable)
                    {
                        acc.file_relation_breakdown.add_assign(breakdown);
                    }
                }
                let relation_change = regular_file_relation_change(
                    size,
                    entry.mtime,
                    dst.kind == DestinationKind::Regular,
                    dst_size,
                    comparable,
                );
                let planned_change = if sync_mode {
                    relation_change
                } else {
                    regular_file_collision_change(
                        merge_collision_policy,
                        size,
                        entry.mtime,
                        true,
                        dst_size,
                        if merge_collision_policy.predicates.newer {
                            dst_mtime
                        } else {
                            comparable
                        },
                    )
                };
                (planned_change, relation_change)
            }
        };
        if let Some(kind) = relation_change {
            if !is_symlink {
                match kind {
                    ChangeKind::NewFile => acc.add_files += 1,
                    _ => acc.mod_files += 1,
                }
            }
            let display_rel = map_display_rel(include_root, src_base_display, rel);
            insert_preview_change(
                &mut acc.detailed_changes,
                display_rel,
                kind,
                bounded_preview_depth,
            );
            add_parent_dir_chain(rel, include_root, &mut acc.changed_parent_dirs);
        }
        if planned_change.is_some() {
            acc.planned_change_count += 1;

            if !is_symlink {
                if follow_destination_link || entry.nlink <= 1 {
                    acc.planned_bytes += size;
                } else {
                    acc.links.entry((entry.dev, entry.ino)).or_insert(size);
                }
            }
        }
        if build_manifest && (planned_change.is_some() || retain_identical_manifest) {
            let items = if planned_change.is_some() {
                &mut acc.manifest_copy_files
            } else {
                &mut acc.manifest_identical_files
            };
            items.push(ManifestFileEntry {
                rel: entry.rel,
                source_path: Some(entry.source_path),
                relative_path: Some(entry.relative_path),
                size,
                dev: entry.dev,
                ino: entry.ino,
                nlink: entry.nlink,
                follow_destination_link,
                destination_new: matches!(relation_change, Some(ChangeKind::NewFile)),
                is_symlink,
                mtime: entry.mtime,
            });
        }
        acc
    };

    // Planning an empty target is just an in-memory map. For existing
    // targets comparison can involve readlink and content reads. Keep
    // the planning budget independent of the later transfer's worker pool.
    let batch = if destination_index.is_none_or(|idx| idx.entries.is_empty()) {
        4096
    } else {
        512
    };

    let workers = if files.len() >= batch * 2 {
        let media = crate::runtime::transfer_media_kind(
            source_media,
            dev_media_kind(devices, destination_root),
        );
        crate::runtime::preferred_thread_count(media).min(files.len() / batch)
    } else {
        1
    };
    let pool = if workers > 1 {
        rayon::ThreadPoolBuilder::new()
            .num_threads(workers)
            .build()
            .ok()
    } else {
        None
    };
    let mut plan = if let Some(pool) = pool {
        pool.install(|| {
            files
                .into_par_iter()
                .with_min_len(batch / 2)
                .fold(FilePlan::default, classify)
                .reduce(FilePlan::default, FilePlan::merge)
        })
    } else {
        files.into_iter().fold(FilePlan::default(), classify)
    };
    // Only transferred aliases share publications. A skipped sibling
    // or a link outside the plan cannot supply a publication anchor.
    plan.planned_bytes += std::mem::take(&mut plan.links).into_values().sum::<u64>();
    plan
}
