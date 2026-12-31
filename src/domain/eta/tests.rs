use super::*;
use crate::domain::{ManifestDirTimeEntry, ManifestFileEntry};
use filetime::FileTime;

#[test]
fn operation_classes_do_not_count_metadata_or_directories_as_files() {
    for (is_dir, is_metadata, files, dirs, metadata) in [
        (false, false, 1, 0, 0),
        (true, false, 0, 1, 0),
        (false, true, 0, 0, 1),
        // Match mark_operation's metadata precedence if both flags are set.
        (true, true, 0, 0, 1),
    ] {
        let mut summary = EtaWorkSummary::default();
        summary.add_op(EtaWorkOp {
            bytes: 123,
            bin: 2,
            is_dir,
            is_metadata,
        });
        assert_eq!(summary.file_bins.iter().sum::<u64>(), files);
        assert_eq!(summary.file_bytes.iter().sum::<u64>(), files * 123);
        assert_eq!(summary.dirs, dirs);
        assert_eq!(summary.metadata, metadata);
    }
}

#[test]
fn manifest_with_33_files_and_37_metadata_updates_has_33_files_not_70() {
    let manifest = TransferManifest {
        dirs: (0..14)
            .map(|index| std::path::PathBuf::from(format!("dir-{index}")))
            .collect(),
        dir_times: (0..37)
            .map(|index| ManifestDirTimeEntry {
                rel: format!("dir-{index}"),
                relative_path: format!("dir-{index}").into(),
                atime: FileTime::from_unix_time(1, 0),
                mtime: FileTime::from_unix_time(1, 0),
            })
            .collect(),
        copy_files: (0..33)
            .map(|size| ManifestFileEntry {
                size,
                ..ManifestFileEntry::default()
            })
            .collect(),
        identical_files: vec![ManifestFileEntry::default(); 28],
        ..TransferManifest::default()
    };
    for include_root in [false, true] {
        let workload = EtaWorkload::from_manifest(&manifest, include_root, MediaKind::Other, 0);
        assert_eq!(workload.file_bins.iter().sum::<u64>(), 33);
        assert_eq!(workload.file_bytes.iter().sum::<u64>(), 528);
        assert_eq!(workload.dirs, 14 + u64::from(include_root));
        assert_eq!(workload.metadata, 37);

        let operation_count = 14 + usize::from(include_root) + 33 + 37;
        for index in (0..operation_count).rev() {
            workload.mark_operation(index);
        }
        let remaining = workload.remaining_ordered(EtaProgressTotals::default());
        assert_eq!(remaining.file_bins, [0; ETA_FILE_BIN_COUNT]);
        assert_eq!(remaining.file_bytes, [0; ETA_FILE_BIN_COUNT]);
        assert_eq!(remaining.dirs, 0);
        assert_eq!(remaining.metadata, 0);
    }
}

#[test]
fn mixed_operation_completion_conserves_counts_across_segments_and_duplicate_marks() {
    for count in [0_usize, 1, 255, 256, 257, 513] {
        let operations = (0..count)
            .map(|index| match index % 4 {
                0 => EtaWorkOp::default(), // An actual zero-byte file still counts.
                1 => EtaWorkOp {
                    bytes: 64_000,
                    bin: 2,
                    ..EtaWorkOp::default()
                },
                2 => EtaWorkOp {
                    is_dir: true,
                    ..EtaWorkOp::default()
                },
                _ => EtaWorkOp {
                    is_metadata: true,
                    ..EtaWorkOp::default()
                },
            })
            .collect();
        let workload = EtaWorkload::from_ops(operations, MediaKind::Other, 0);
        let mut pending = [
            count.div_ceil(4),
            (count + 2) / 4,
            (count + 1) / 4,
            count / 4,
        ];
        let check = |pending: [usize; 4]| {
            let remaining = workload.remaining_ordered(EtaProgressTotals::default());
            let mut expected_files = [0; ETA_FILE_BIN_COUNT];
            expected_files[0] = pending[0] as u64;
            expected_files[2] = pending[1] as u64;
            let mut expected_bytes = [0; ETA_FILE_BIN_COUNT];
            expected_bytes[2] = pending[1] as u64 * 64_000;
            assert_eq!(
                remaining.file_bins, expected_files,
                "operation count {count}"
            );
            assert_eq!(
                remaining.file_bytes, expected_bytes,
                "operation count {count}"
            );
            assert_eq!(remaining.dirs, pending[2] as u64);
            assert_eq!(remaining.metadata, pending[3] as u64);
        };
        check(pending);
        // Complete out of order, including duplicate and out-of-range events.
        workload.mark_operation(count);
        check(pending);
        for index in (0..count).rev() {
            workload.mark_operation(index);
            pending[index % 4] -= 1;
            check(pending);
            workload.mark_operation(index);
            check(pending);
        }
    }
}
