//! Populate a private staging tree for a pre-merge backup. A backup
//! describes the old destination, not the incoming transfer manifest.
use super::*;
use fsx::scan::walk::{self, Action};
use fsx::EntryKind;
use std::collections::HashMap;

pub(crate) fn stage_backup_tree(src: &Path, dst: &Path) -> io::Result<()> {
    stage_backup_tree_with_buffer(src, dst, &mut Vec::new())
}

pub(super) fn stage_backup_tree_with_buffer(
    src: &Path,
    dst: &Path,
    buffer: &mut Vec<u8>,
) -> io::Result<()> {
    // Keep only directory finalizers and possible hardlink anchors. The
    // shared iterative reader closes each directory before descending.
    let mut directories = Vec::new();
    let mut links = HashMap::<_, (PathBuf, PublishedId, fs::Metadata)>::new();
    let mut stage = |source: &Path, target: &Path, expected: Option<EntryKind>| {
        if interrupted() {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "backup cancelled",
            ));
        }
        let meta = source.symlink_metadata()?;
        let kind = EntryKind::from_file_type(meta.file_type());
        if expected.is_some_and(|entry| entry != kind) {
            return Err(io::Error::other("backup source type changed"));
        }
        match kind {
            EntryKind::Directory => {
                ensure_no_symlink_ancestors(target.parent().unwrap_or_else(|| Path::new(".")))?;
                fs::create_dir(target)?;
                directories.push((target.to_owned(), meta));
            }
            EntryKind::Symlink => copy_symlink_atomic(source, target)?,
            EntryKind::File => {
                let key = (meta.dev(), meta.ino());
                if let Some((anchor, id, before)) = links.get(&key) {
                    if !super::super::rename::unchanged(before, &meta) {
                        return Err(io::Error::other("backup hardlink changed"));
                    }
                    copy_hardlink_atomic(anchor, *id, target, None)?;
                } else {
                    let published = copy_file_preserve_atomic_with_progress_buffer(
                        source,
                        target,
                        MediaKind::Other,
                        buffer,
                        false,
                        None,
                        |_| {},
                    )?;
                    if meta.nlink() > 1 {
                        let id =
                            published.ok_or_else(|| io::Error::other("missing backup anchor"))?;
                        links.insert(key, (target.to_owned(), id, meta));
                    }
                }
            }
            EntryKind::Other => {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "unsupported backup entry",
                ));
            }
        }
        Ok(kind)
    };
    if stage(src, dst, None)? != EntryKind::Directory {
        return Ok(());
    }
    walk::serial(src, None, |dir, name, kind| {
        let parent = dir.strip_prefix(src).map_err(io::Error::other)?;
        stage(&dir.join(name), &dst.join(parent).join(name), Some(kind))?;
        Ok(Action::Visit)
    })?;

    // Finish in reverse discovery order, while parents are still writable.
    // Updating children must not change an already restored directory mtime.
    for (path, meta) in directories.into_iter().rev() {
        let directory = fsx::delete::Directory::open_for_sync(&path)?;
        apply_file_metadata_fd(&directory, &meta)?;
        directory.sync_all()?;
    }
    Ok(())
}
