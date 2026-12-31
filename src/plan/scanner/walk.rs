use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum DestinationKind {
    Regular,
    Directory,
    Symlink,
}

#[derive(Clone)]
pub(crate) struct DestinationEntry {
    pub(crate) relative_path: PathBuf,
    pub(crate) kind: DestinationKind,
    pub(crate) size: u64,
    pub(crate) dev: u64,
    pub(crate) ino: u64,
    pub(crate) mtime: Option<SystemTime>,
    pub(crate) link_target: Option<PathBuf>,
}

pub(crate) struct DestinationIndex {
    pub(crate) entries: FxHashMap<String, DestinationEntry>,
    pub(crate) complete: bool,
}

impl Default for DestinationIndex {
    fn default() -> Self {
        Self {
            entries: FxHashMap::default(),
            complete: true,
        }
    }
}

// Both source and destination scans fail closed on missing identities,
// unsupported file types or partial enumeration. Publish one batch per directory.
pub(super) fn scan_plan<B: Default + Send>(
    root: &Path,
    threads: usize,
    exclude: Option<&str>,
    capture_times: bool,
    collect: impl Fn(&mut B, PathBuf, PathBuf, fsx::MetadataSnapshot) -> bool + Sync,
    merge: impl Fn(&mut B, B) -> bool + Sync,
) -> (B, Vec<ManifestDirTimeEntry>, bool) {
    use fsx::scan::walk::{read_for_metadata, Action};
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Mutex,
    };
    let output = Mutex::new((B::default(), Vec::new()));
    let complete = AtomicBool::new(true);
    fsx::discovery::adaptive_tasks(
        root.to_owned(),
        threads,
        |_| false,
        |dir, pending| {
            // Reading the directory can update atime. Capture it before enumeration.
            let times = if capture_times {
                let Ok(meta) = dir.symlink_metadata() else {
                    complete.store(false, Ordering::Relaxed);
                    return;
                };
                if !meta.is_dir() {
                    complete.store(false, Ordering::Relaxed);
                    return;
                }
                let relative_path = dir.strip_prefix(root).unwrap().to_owned();
                Some(ManifestDirTimeEntry {
                    rel: lossless_rel(&relative_path),
                    relative_path,
                    atime: FileTime::from_last_access_time(&meta),
                    mtime: FileTime::from_last_modification_time(&meta),
                })
            } else {
                None
            };
            let mut batch = B::default();
            let mut ok = true;
            let result = read_for_metadata(dir, |entry| {
                let path = entry.path();
                let relative_path = path.strip_prefix(root).unwrap().to_owned();
                if exclude.is_some_and(|prefix| {
                    rel_matches_prefix(&display_rel_path(&relative_path), prefix)
                }) {
                    return Ok(Action::Skip);
                }
                let Ok((meta, _)) = entry.metadata() else {
                    ok = false;
                    return Ok(Action::Skip);
                };
                if meta.kind == fsx::EntryKind::Other
                    || meta.device.is_none()
                    || meta.inode.is_none()
                    || meta.links.is_none()
                {
                    ok = false;
                    return Ok(Action::Skip);
                }
                if meta.kind.is_dir() {
                    pending.push(path.clone());
                }
                ok &= collect(&mut batch, path, relative_path, meta);
                Ok(Action::Visit)
            });
            if !ok || !matches!(result, Ok(true)) {
                complete.store(false, Ordering::Relaxed);
            }
            let mut out = output.lock().unwrap();
            if !merge(&mut out.0, batch) {
                complete.store(false, Ordering::Relaxed);
            }
            if let Some(time) = times {
                out.1.push(time);
            }
        },
    );
    let (batch, times) = output.into_inner().unwrap();
    (batch, times, complete.into_inner())
}

pub(crate) fn build_destination_index(
    devices: &fsx::storage::Devices,
    destination_root: &Path,
) -> DestinationIndex {
    let threads = devices.workers(fsx::storage::Workload::Metadata, destination_root);
    let (entries, _, complete) = scan_plan(
        destination_root,
        threads,
        None,
        false,
        |entries: &mut FxHashMap<String, DestinationEntry>, path, relative_path, meta| {
            let (kind, size, mtime, link_target) = match meta.kind {
                fsx::EntryKind::Directory => (DestinationKind::Directory, 0, meta.modified, None),
                fsx::EntryKind::File => (
                    DestinationKind::Regular,
                    meta.logical_size,
                    meta.modified,
                    None,
                ),
                fsx::EntryKind::Symlink => {
                    (DestinationKind::Symlink, 0, None, fs::read_link(path).ok())
                }
                fsx::EntryKind::Other => return false,
            };
            let valid = kind != DestinationKind::Symlink || link_target.is_some();
            let previous = entries.insert(
                lossless_rel(&relative_path),
                DestinationEntry {
                    relative_path,
                    kind,
                    size,
                    dev: meta.device.unwrap(),
                    ino: meta.inode.unwrap(),
                    mtime,
                    link_target,
                },
            );
            valid && previous.is_none()
        },
        |all, batch| {
            let expected = all.len() + batch.len();
            all.extend(batch);
            all.len() == expected
        },
    );
    DestinationIndex { entries, complete }
}

pub(crate) struct ScannedFileEntry {
    pub(super) rel: Arc<str>,
    pub(super) identity_rel: Arc<str>,
    pub(super) relative_path: PathBuf,
    pub(super) source_path: PathBuf,
    pub(super) size: u64,
    pub(super) is_symlink: bool,
    pub(super) dev: u64,
    pub(super) ino: u64,
    pub(super) nlink: u64,
    pub(super) mtime: Option<SystemTime>,
}

pub(crate) struct ScannedDirEntry {
    pub(super) rel: String,
    pub(super) identity_rel: String,
    pub(super) relative_path: PathBuf,
}

type SrcScanEntries = (
    Vec<ScannedDirEntry>,
    Vec<ScannedFileEntry>,
    Vec<ManifestDirTimeEntry>,
    bool,
);

pub(crate) fn scan_source_entries(
    devices: &fsx::storage::Devices,
    src_root: &Path,
    exclude_rel: Option<&str>,
    parallel_directory_walk: bool,
    collect_dir_times: bool,
) -> SrcScanEntries {
    let threads = if parallel_directory_walk {
        devices.workers(fsx::storage::Workload::Metadata, src_root)
    } else {
        1
    };
    type Batch = (Vec<ScannedDirEntry>, Vec<ScannedFileEntry>);
    let ((dirs, files), times, complete) = scan_plan(
        src_root,
        threads,
        exclude_rel,
        collect_dir_times,
        |batch: &mut Batch, path, relative_path, meta| {
            let rel = display_rel_path(&relative_path);
            let identity_rel = lossless_rel(&relative_path);
            if meta.kind.is_dir() {
                batch.0.push(ScannedDirEntry {
                    rel,
                    identity_rel,
                    relative_path,
                });
            } else {
                let is_symlink = meta.kind == fsx::EntryKind::Symlink;
                batch.1.push(ScannedFileEntry {
                    rel: rel.into(),
                    identity_rel: identity_rel.into(),
                    relative_path,
                    source_path: path,
                    size: if is_symlink { 0 } else { meta.logical_size },
                    is_symlink,
                    dev: meta.device.unwrap(),
                    ino: meta.inode.unwrap(),
                    nlink: meta.links.unwrap(),
                    mtime: if is_symlink { None } else { meta.modified },
                });
            }
            true
        },
        |all, batch| {
            all.0.extend(batch.0);
            all.1.extend(batch.1);
            true
        },
    );
    (dirs, files, times, complete)
}
