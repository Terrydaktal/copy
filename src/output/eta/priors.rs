use super::*;
use std::io::{self, Read, Write};
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::{env, fs};

fn media_key(media: MediaKind) -> &'static str {
    match media {
        MediaKind::Hdd => "hdd",
        MediaKind::Nvme => "nvme",
        MediaKind::Other => "other",
    }
}

fn eta_prior_path() -> Option<PathBuf> {
    if env::var_os("COPY_RS_DISABLE_ETA_PRIORS").is_some() {
        return None;
    }
    if let Some(state_home) = env::var_os("XDG_STATE_HOME") {
        return Some(PathBuf::from(state_home).join("copy-rs/eta-priors.v2"));
    }
    env::var_os("HOME")
        .map(PathBuf::from)
        .map(|home| home.join(".local/state/copy-rs/eta-priors.v2"))
}

fn flatten_cost(model: EtaLinearCost, values: &mut Vec<String>) {
    values.extend(
        [
            model.theta[0],
            model.theta[1],
            model.covariance[0][0],
            model.covariance[0][1],
            model.covariance[1][0],
            model.covariance[1][1],
            model.noise_var,
            model.observations,
        ]
        .into_iter()
        .map(|value| format!("{value:.17}")),
    );
}

fn parse_cost(values: &mut impl Iterator<Item = f64>) -> Option<EtaLinearCost> {
    Some(EtaLinearCost {
        theta: [values.next()?, values.next()?],
        covariance: [
            [values.next()?, values.next()?],
            [values.next()?, values.next()?],
        ],
        noise_var: values.next()?.clamp(1e-6, 3600.0),
        observations: values.next()?.max(0.0),
    })
}

pub(super) fn load_eta_prior(
    profile_key: u64,
    media: MediaKind,
) -> Option<(EtaCostModel, Option<f64>, f64)> {
    let path = eta_prior_path()?;
    let prefix = format!("v2|{profile_key}|{}|", media_key(media));
    let contents = read_priors(&path).ok()?;
    let line = contents.lines().find(|line| line.starts_with(&prefix))?;
    let fields = line[prefix.len()..].split('|');
    if fields.clone().count() != 2 + (ETA_FILE_BIN_COUNT + 2) * 8 {
        return None;
    }
    let mut values = fields
        .map(|value| value.parse::<f64>().ok().filter(|v| v.is_finite()))
        .collect::<Option<Vec<_>>>()?
        .into_iter();
    let sequence_bps = values.next().filter(|value| *value > 0.0);
    let sequence_weight = values.next()?.max(0.0);
    let mut file = [EtaLinearCost::default(); ETA_FILE_BIN_COUNT];
    for model in &mut file {
        *model = parse_cost(&mut values)?;
    }
    let dirs = parse_cost(&mut values)?;
    let metadata = parse_cost(&mut values)?;
    Some((
        EtaCostModel {
            file,
            dirs,
            metadata,
        },
        sequence_bps,
        sequence_weight,
    ))
}

pub(super) fn save_eta_prior(
    profile_key: u64,
    media: MediaKind,
    model: EtaCostModel,
    sequence_bps: Option<f64>,
    sequence_weight: f64,
) {
    let Some(path) = eta_prior_path() else {
        return;
    };
    let prefix = format!("v2|{profile_key}|{}|", media_key(media));
    let mut values = vec![format!("{:.17}", sequence_bps.unwrap_or(0.0).max(0.0))];
    values.push(format!("{sequence_weight:.17}"));
    for file in model.file {
        flatten_cost(file, &mut values);
    }
    flatten_cost(model.dirs, &mut values);
    flatten_cost(model.metadata, &mut values);
    // The estimate is optional: skip contended or invalid state, never
    // delay or fail a transfer on account of historical data.
    let _ = store(&path, &prefix, &values.join("|"));
}

// A single profile is a few KiB. Do not accept an unbounded file or a FIFO
// from the state directory, even when saving a different profile.
const MAX_PRIOR_BYTES: usize = 4 * 1024 * 1024;

fn read_priors(path: &Path) -> io::Result<String> {
    let file = fsx::lease::open_private(path, false)?;
    let mut text = String::new();
    file.take(MAX_PRIOR_BYTES as u64 + 1)
        .read_to_string(&mut text)?;
    if text.len() > MAX_PRIOR_BYTES {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(text)
}

fn store(path: &Path, prefix: &str, values: &str) -> io::Result<()> {
    let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(parent)?;
    let lock_path = parent.join("eta-priors.v2.lock");
    let lease = fsx::lease::open_private(&lock_path, true)?;
    fsx::lease::lock_private(&lease, &lock_path)?;
    let previous = match read_priors(path) {
        Ok(data) => data,
        Err(err) if err.kind() == io::ErrorKind::NotFound => String::new(),
        Err(err) => return Err(err),
    };
    let mut temp = tempfile::NamedTempFile::new_in(parent)?;
    let mut output = io::BufWriter::new(&mut temp);
    writeln!(output, "{prefix}{values}")?;
    let mut used = prefix.len() + values.len() + 1;
    for line in previous.lines().filter(|line| !line.starts_with(prefix)) {
        used += line.len() + 1;
        if used > MAX_PRIOR_BYTES {
            break;
        }
        writeln!(output, "{line}")?;
    }
    output.flush()?;
    drop(output);
    fsx::lease::verify_private(&lease, &lock_path)?;
    temp.persist(path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn updates_are_private_bounded_and_obey_the_lease() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("eta-priors.v2");
        store(&path, "a|", "1").unwrap();
        store(&path, "b|", "2").unwrap();
        store(&path, "a|", "3").unwrap();
        let lock = root.path().join("eta-priors.v2.lock");
        let held = fsx::lease::open_private(&lock, true).unwrap();
        fsx::lease::lock_private(&held, &lock).unwrap();
        assert_eq!(
            store(&path, "b|", "4").unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        assert_eq!(read_priors(&path).unwrap(), "a|3\nb|2\n");
        fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(MAX_PRIOR_BYTES as u64 + 1)
            .unwrap();
        assert_eq!(
            read_priors(&path).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }
}
