use super::*;

/// Compare the logical bytes of two regular files after a transfer.
///
/// This deliberately compares the input and the output (staged when possible) rather than trusting
/// the copy primitive: reflinks, copy_file_range, sparse writes, and resumed
/// destinations all receive the same verification.
#[derive(Default)]
pub(crate) struct VerificationBuffers {
    pub(super) source: Vec<u8>,
    pub(super) destination: Vec<u8>,
}

#[cfg(test)]
pub(crate) fn verify_regular_file_pair(source: &Path, destination: &Path) -> io::Result<()> {
    verify_regular_file_pair_with_buffers(source, destination, &mut VerificationBuffers::default())
}

pub(crate) fn verify_regular_file_pair_with_buffers(
    source: &Path,
    destination: &Path,
    buffers: &mut VerificationBuffers,
) -> io::Result<()> {
    let source_meta = fs::metadata(source)?;
    let destination_meta = fs::metadata(destination)?;
    if !source_meta.is_file() || !destination_meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "verification requires regular files",
        ));
    }
    if source_meta.len() != destination_meta.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "verification failed: size differs ({} != {})",
                source_meta.len(),
                destination_meta.len()
            ),
        ));
    }

    let mut source_file = open_source_noatime(source)?;
    let mut destination_file = File::open(destination)?;
    let chunk = source_meta.len().clamp(1, 1024 * 1024) as usize;
    verify_streams(&mut source_file, &mut destination_file, buffers, chunk)
}

pub(super) fn verify_streams(
    source_file: &mut impl Read,
    destination_file: &mut impl Read,
    buffers: &mut VerificationBuffers,
    chunk: usize,
) -> io::Result<()> {
    let mut source_hash = Sha256::new();
    let mut destination_hash = Sha256::new();
    // Heap scratch belongs to the worker and grows only when needed. Read each
    // descriptor freshly, retaining independent SHA-256 verification.
    let source_buf = transfer_buffer(&mut buffers.source, chunk);
    let destination_buf = transfer_buffer(&mut buffers.destination, chunk);
    loop {
        if interrupted() {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "verification cancelled",
            ));
        }
        let source_read = crate::transfer::content::fill_chunk(source_file, source_buf)?;
        let destination_read =
            crate::transfer::content::fill_chunk(destination_file, destination_buf)?;
        if source_read != destination_read {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "verification failed: files ended at different offsets",
            ));
        }
        if source_read == 0 {
            break;
        }
        source_hash.update(&source_buf[..source_read]);
        destination_hash.update(&destination_buf[..destination_read]);
    }
    if source_hash.finalize() != destination_hash.finalize() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "verification failed: SHA-256 digest differs",
        ));
    }
    Ok(())
}
