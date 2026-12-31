//! Content identity checks used by metadata-first collision policies.

use super::copy_engine::{interrupted, open_source_with_flags};
use std::fs;
use std::io::{self, Read};
use std::path::Path;

/// Compare regular-file bytes without retaining a content cache.
pub(crate) fn regular_file_contents_equal(source: &Path, destination: &Path) -> io::Result<bool> {
    let flags = nix::libc::O_NOFOLLOW | nix::libc::O_NONBLOCK;
    let mut source_file = open_source_with_flags(source, flags)?;
    let mut destination_file = open_source_with_flags(destination, flags)?;
    let left = source_file.metadata()?;
    let right = destination_file.metadata()?;
    if !left.is_file() || !right.is_file() || left.len() != right.len() {
        return Ok(false);
    }
    Ok(streams_equal(
        &mut source_file,
        &mut destination_file,
        left.len().clamp(1, 1024 * 1024) as usize,
    )? && super::rename::unchanged(&left, &fs::symlink_metadata(source)?)
        && super::rename::unchanged(&right, &fs::symlink_metadata(destination)?))
}

pub(crate) fn fill_chunk(reader: &mut impl Read, buffer: &mut [u8]) -> io::Result<usize> {
    fsx::content::fill_chunk(reader, buffer, &interrupted)
}

pub(super) fn streams_equal(
    source: &mut impl Read,
    destination: &mut impl Read,
    chunk: usize,
) -> io::Result<bool> {
    fsx::content::streams_equal(source, destination, chunk, interrupted)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct ShortReader<'a> {
        bytes: &'a [u8],
        max: usize,
        interrupted_once: bool,
    }
    impl Read for ShortReader<'_> {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            if !self.interrupted_once {
                self.interrupted_once = true;
                return Err(io::ErrorKind::Interrupted.into());
            }
            let length = buffer.len().min(self.max);
            self.bytes.read(&mut buffer[..length])
        }
    }

    #[test]
    fn different_short_read_boundaries_do_not_imply_different_content() {
        let bytes = b"same bytes, differently sized reads";
        let mut a = ShortReader {
            bytes,
            max: 2,
            interrupted_once: false,
        };
        let mut b = ShortReader {
            bytes,
            max: 7,
            interrupted_once: false,
        };
        assert!(streams_equal(&mut a, &mut b, 8).unwrap());
    }

    #[test]
    fn mismatch_stops_after_first_chunk_and_detects_length_changes() {
        let mut a = &b"aaaa........"[..];
        let mut b = &b"baaa........"[..];
        assert!(!streams_equal(&mut a, &mut b, 4).unwrap());
        assert_eq!(a.len(), 8);
        assert_eq!(b.len(), 8);
        assert!(!streams_equal(&mut &b"short"[..], &mut &b"shorter"[..], 4).unwrap());
        assert!(streams_equal(&mut &b""[..], &mut &b""[..], 4).unwrap());
    }

    #[test]
    fn read_errors_are_not_treated_as_identity() {
        struct Broken;
        impl Read for Broken {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                Err(io::ErrorKind::PermissionDenied.into())
            }
        }
        assert_eq!(
            streams_equal(&mut Broken, &mut &b"x"[..], 8)
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
    }
}
