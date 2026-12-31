//! Command-line parsing and help text.

use crate::domain::MergeCollisionPolicy;
use crate::plan::parse_merge_collision_policy;
use std::env;
use std::ffi::OsString;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum JournalCommand {
    History(Option<String>),
    Acknowledge(String),
}

#[derive(Default)]
pub(crate) struct CliArgs {
    pub(crate) journal_command: Option<JournalCommand>,
    pub(crate) source: OsString,
    pub(crate) destination: OsString,
    pub(crate) extra: Vec<OsString>,
    pub(crate) move_mode: bool,
    pub(crate) sudo: bool,
    pub(crate) overwrite: bool,
    pub(crate) contents_only: bool,
    pub(crate) create_destination_parents: bool,
    pub(crate) create_destination_directory: bool,
    pub(crate) backup: bool,
    pub(crate) sync_mode: bool,
    pub(crate) verify: bool,
    pub(crate) showall: bool,
    pub(crate) tree_depth: Option<usize>,
    pub(crate) tree_trunc: usize,
    pub(crate) preview_only: bool,
    pub(crate) preview_lite: bool,
    pub(crate) replace_dest_symlink: bool,
    pub(crate) merge_collision_policy: MergeCollisionPolicy,
    pub(crate) merge_collision_policy_explicit: bool,
}
pub(crate) fn usage() {
    eprintln!(
        "usage: copy [-h] [--build-info] [-m] [-s] [-o] [-c] [--create-destination-parents] [-b] [--sync] [--verify] [--replace-dest-symlink] [-v|--verbose|--showall] [-L depth] [-T trunc] [--preview] [--preview-lite] source... destination"
    );
    eprintln!("       copy --history [OPERATION_ID]");
    eprintln!("       copy --acknowledge OPERATION_ID");
    eprintln!("       copy --version | -V");
}

fn set_merge_collision_policy(args: &mut CliArgs, policy: MergeCollisionPolicy) -> Result<(), i32> {
    if args.merge_collision_policy_explicit && args.merge_collision_policy != policy {
        usage();
        eprintln!("copy: error: collision policy options are mutually exclusive");
        return Err(1);
    }
    args.merge_collision_policy = policy;
    args.merge_collision_policy_explicit = true;
    Ok(())
}

#[allow(clippy::print_literal)]
pub(crate) fn print_help() {
    println!(
        "usage: copy [-h] [-m] [-s] [-o] [-c] [--create-destination-parents] [-b] [--sync] [--verify] [--replace-dest-symlink] [-v|--verbose|--showall] [-L depth] [-T trunc] [--preview] [--preview-lite] source... destination"
    );
    println!();
    println!("Journal inspection (standalone; cannot be combined with transfer options):");
    println!("  --history [OPERATION_ID]");
    println!("                        List retained operation journals, or inspect one. Read-only; no transfer.");
    println!("  --acknowledge OPERATION_ID");
    println!("                        Acknowledge an inactive retained operation without deleting its journal.");
    println!("                        Refuses active/uncertain operations; applies to the current journal revision.");
    println!(
        "                        Does not resume, retry, verify, or mark the transfer successful."
    );
    println!();
    println!("Standalone copy/move with preview/progress.");
    println!("Supports local paths and one-sided remote rsync endpoints like user@host:/path or host:/path.");
    println!("Remote mode reads ~/.ssh/config for Host/User matching and uses rsync over SSH.");
    println!("Local mode preflight checks destination free space against planned transfer bytes (no sudo required).");
    println!("Local Rust copy/sync also checks every planned regular source is readable before confirmation.");
    println!();
    println!("positional arguments:");
    println!("  source                Source path (file or directory). Multiple files are supported when they all map to the same destination directory.");
    println!(
        "  destination           Destination path (directory, or file path when source is a file)"
    );
    println!();
    println!("options:");
    println!("  -h, --help            show this help message and exit");
    println!("  -V, --version         print the application version and exit (standalone)");
    println!("  --build-info          print machine-readable build identity and exit");
    println!("  -m, --move            Move mode: transfer then remove source data (equivalent to move behavior).");
    println!("  -s, --sudo            Run privileged transfer commands through sudo");
    println!(
        "  -o, --overwrite       Replace the destination target itself instead of merging it."
    );
    println!("                        This does not control file-vs-file collisions inside a merged folder.");
    println!("  -c, --contents-only   Transfer source directory children into destination (like source/*; do not nest source basename).");
    println!("                        In --move mode, source directories are removed if they become empty.");
    println!("  --create-destination-parents");
    println!("                        Create missing destination parent directories before planning the transfer.");
    println!("  --create-destination-directory");
    println!("                        Create destination and its parents as a container before planning (local only).");
    println!("                        Source keeps its basename inside it. Empty directories remain after preview/cancellation.");
    println!(
        "                        The final destination target still follows the normal path rules."
    );
    println!("  -b, --backup          Create a timestamped backup when destination data will be merged or overwritten.");
    println!("  --sync              Native exact-tree sync with destination deletions (rsync-style semantics).");
    println!("                        Local transfers use the Rust backend; remote or --sudo transfers use rsync.");
    println!("                        Uses Copy's size/mtime comparison; keeps source and deletes destination-only entries.");
    println!("                        Merge/sync semantics; not target replacement semantics like --overwrite.");
    println!("  --verify             Verify regular files with SHA-256 before atomic publication or after an in-place write.");
    println!("                        Local Rust backend only; this adds a second read pass and is disabled by default.");
    println!("  -v, --verbose, --showall");
    println!("                        Show full preview tree (new, modified, identical, uncollided, deleted).");
    println!("  --collision policy   Collision policy for file-vs-file conflicts inside local Rust merges.");
    println!("                        Syntax: winner:conditions");
    println!("                        winner: source | dest");
    println!("                        conditions: always | newer | larger | size-differs | metadata-differs");
    println!("                        Use ',' for OR and '+' for AND.");
    println!("                        Default for copy: source:metadata-differs");
    println!("                        Default for move: source:always");
    println!("                        Remote/--sudo backends use these defaults; custom policies are local Rust only.");
    println!("                        Preview identity always compares type, size, and modification time;");
    println!("                        the collision policy separately controls transfer.");
    println!("                        Examples: --collision source:size-differs");
    println!("                                  --collision source:newer,larger");
    println!("                                  --collision dest:newer+larger");
    println!("  -L depth              Max depth of preview tree (default: 1).");
    println!("  -T trunc              Max entries per folder before truncation (default: 25).");
    println!("  --replace-dest-symlink");
    println!(
        "                        Replace a destination symlink itself instead of following it."
    );
    println!("  --preview             Run preview only (no prompt, no transfer).");
    println!("  --preview-lite        Faster preview-only mode; skips exact byte scan on brand-new destination trees.");
    println!(
        "  --                    End options; paths beginning with '-' are treated as operands."
    );
    println!();
    println!("decision tree:");
    println!(
        "{}",
        r#"normal_copy(S, D, options)
  |
  v
Resolve effective target T
  |
  +-- D exists as directory?
  |       |
  |       +-- yes (directory):
  |       |       T = D/basename(S)
  |       |       D is a container destination
  |       |
  |       +-- no (either missing or a file):
  |               T = D
  |               D is an exact-path destination
  |
  v
What is S?
  +-- does not exist
  |   error
  |
  +-- existing file
  |   |
  |   v
  |   What is T?
  |     +-- missing
  |     |   create file at T
  |     +-- existing file
  |     |   apply file collision policy:
  |     |     copy default: --collision source:metadata-differs
  |     |       if type, size, or modification time differs: replace T with S
  |     |     move default: --collision source:always
  |     |       replace T with S before source cleanup
  |     |     other examples:
  |     |       --collision source:size-differs
  |     |       --collision source:newer,larger
  |     |       --collision dest:newer+larger
  |     +-- existing directory
  |         error
  |
  +-- existing directory
      |
      v
      What is T?
        +-- missing
        |   create directory T
        |   copy contents of S into T
        +-- file
        |   error
        +-- directory
            |
            v
            Is -o enabled?
              +-- no
              |   merge S into T recursively
              |   for every child: apply this same decision tree
              |   if source child file maps to existing target child file:
              |     apply file collision policy
              |   if -b is set:
              |     back up existing target directory T before merge starts
              +-- yes
                  overwrite T with S
                  if -b: back up existing directory T first
                  replace T with a copy of S"#
    );
}

fn parse_journal_command(argv: &[OsString]) -> Result<Option<JournalCommand>, &'static str> {
    let has_journal_option = argv.iter().take_while(|arg| *arg != "--").any(|arg| {
        arg.to_str().is_some_and(|arg| {
            arg == "--history"
                || arg.starts_with("--history=")
                || arg == "--acknowledge"
                || arg.starts_with("--acknowledge=")
        })
    });
    if !has_journal_option {
        return Ok(None);
    }
    let first = argv.first().and_then(|arg| arg.to_str()).unwrap_or("");
    let standalone_error = "--history and --acknowledge must be used alone, without transfer options or source/destination operands";
    let operation_id = |value: &OsString| {
        value
            .to_str()
            .filter(|value| !value.is_empty() && !value.starts_with('-'))
            .map(str::to_owned)
            .ok_or("journal commands require a valid UTF-8 OPERATION_ID")
    };
    let command = match (first, argv.len()) {
        ("--history", 1) => JournalCommand::History(None),
        ("--history", 2) => JournalCommand::History(Some(operation_id(&argv[1])?)),
        ("--acknowledge", 2) => JournalCommand::Acknowledge(operation_id(&argv[1])?),
        ("--acknowledge", 1) => return Err("--acknowledge requires an OPERATION_ID"),
        (arg, 1) if arg.starts_with("--history=") => JournalCommand::History(Some(operation_id(
            &OsString::from(arg.strip_prefix("--history=").unwrap()),
        )?)),
        (arg, 1) if arg.starts_with("--acknowledge=") => JournalCommand::Acknowledge(operation_id(
            &OsString::from(arg.strip_prefix("--acknowledge=").unwrap()),
        )?),
        _ => return Err(standalone_error),
    };
    Ok(Some(command))
}

pub(crate) fn parse_args() -> Result<CliArgs, i32> {
    let mut args = CliArgs {
        tree_trunc: 25,
        ..CliArgs::default()
    };
    let mut positional: Vec<OsString> = Vec::new();
    let argv: Vec<OsString> = env::args_os().skip(1).collect();
    match parse_journal_command(&argv) {
        Ok(Some(command)) => {
            args.journal_command = Some(command);
            return Ok(args);
        }
        Ok(None) => {}
        Err(error) => {
            usage();
            eprintln!("copy: error: {error}");
            return Err(1);
        }
    }
    if argv.iter().any(|arg| arg == "--build-info") {
        fsx::build_info::print_json(crate::build_info());
        return Err(0);
    }
    let mut i = 0usize;
    let mut options_done = false;

    while i < argv.len() {
        let raw = match argv[i].to_str() {
            Some(raw) => raw,
            None => {
                // Keep filesystem operands as OsString. Remote endpoints and
                // option values still require UTF-8, but local byte paths do
                // not need a lossy conversion on the way to syscalls.
                positional.push(argv[i].clone());
                i += 1;
                continue;
            }
        };
        if options_done {
            positional.push(argv[i].clone());
            i += 1;
            continue;
        }
        match raw {
            "--" => options_done = true,
            "-h" | "--help" => {
                print_help();
                return Err(0);
            }
            "-m" | "--move" => args.move_mode = true,
            "-s" | "--sudo" => args.sudo = true,
            "-o" | "--overwrite" => args.overwrite = true,
            "-c" | "--contents-only" => args.contents_only = true,
            "--create-destination-parents" => args.create_destination_parents = true,
            "--create-destination-directory" => args.create_destination_directory = true,
            "-b" | "--backup" => args.backup = true,
            "--sync" => args.sync_mode = true,
            "--verify" => args.verify = true,
            "-v" | "--verbose" | "--showall" => args.showall = true,
            "--replace-dest-symlink" => args.replace_dest_symlink = true,
            "--collision" => {
                i += 1;
                if i >= argv.len() {
                    usage();
                    eprintln!("copy: error: --collision requires an argument");
                    return Err(1);
                }
                let value = match argv[i].to_str() {
                    Some(value) => value,
                    None => {
                        usage();
                        eprintln!("copy: error: --collision value is not valid UTF-8");
                        return Err(1);
                    }
                };
                let policy = match parse_merge_collision_policy(value) {
                    Ok(v) => v,
                    Err(msg) => {
                        usage();
                        eprintln!("copy: error: invalid --collision value '{}': {msg}", value);
                        return Err(1);
                    }
                };
                set_merge_collision_policy(&mut args, policy)?
            }
            "-L" => {
                i += 1;
                if i >= argv.len() {
                    usage();
                    eprintln!("copy: error: -L requires an argument");
                    return Err(1);
                }
                match argv[i]
                    .to_str()
                    .and_then(|value| value.parse::<usize>().ok())
                {
                    Some(v) => args.tree_depth = Some(v),
                    None => {
                        usage();
                        eprintln!("copy: error: -L argument must be a positive integer");
                        return Err(1);
                    }
                }
            }
            "-T" => {
                i += 1;
                if i >= argv.len() {
                    usage();
                    eprintln!("copy: error: -T requires an argument");
                    return Err(1);
                }
                match argv[i]
                    .to_str()
                    .and_then(|value| value.parse::<usize>().ok())
                {
                    Some(v) => args.tree_trunc = v,
                    None => {
                        usage();
                        eprintln!("copy: error: -T argument must be a positive integer");
                        return Err(1);
                    }
                }
            }
            "--preview" => args.preview_only = true,
            "--preview-lite" => args.preview_lite = true,
            _ if raw.starts_with('-') => {
                usage();
                eprintln!("copy: error: unrecognized arguments: {raw}");
                return Err(1);
            }
            _ => positional.push(argv[i].clone()),
        }
        i += 1;
    }

    if positional.len() < 2 {
        usage();
        eprintln!("copy: error: the following arguments are required: source, destination");
        return Err(1);
    }

    args.source = positional.remove(0);
    args.destination = positional.pop().unwrap_or_default();
    args.extra = positional;
    Ok(args)
}

#[cfg(test)]
mod journal_command_tests {
    use super::*;

    fn parse(argv: &[&str]) -> Result<Option<JournalCommand>, &'static str> {
        parse_journal_command(&argv.iter().map(OsString::from).collect::<Vec<_>>())
    }

    #[test]
    fn management_commands_are_standalone_and_require_explicit_acknowledgement_id() {
        assert_eq!(
            parse(&["--history"]),
            Ok(Some(JournalCommand::History(None)))
        );
        for argv in [["--history", "123-456"].as_slice(), &["--history=123-456"]] {
            assert_eq!(
                parse(argv),
                Ok(Some(JournalCommand::History(Some("123-456".into()))))
            );
        }
        for argv in [
            ["--acknowledge", "123-456"].as_slice(),
            &["--acknowledge=123-456"],
        ] {
            assert_eq!(
                parse(argv),
                Ok(Some(JournalCommand::Acknowledge("123-456".into())))
            );
        }
        for argv in [
            vec!["--acknowledge"],
            vec!["--acknowledge="],
            vec!["--history="],
            vec!["--history", "--preview"],
            vec!["--history", "--acknowledge", "123-456"],
            vec!["--acknowledge", "123-456", "--sudo"],
            vec!["--history", "--build-info"],
            vec!["--move", "--history"],
            vec!["source", "--history"],
            vec!["--history", "source", "destination"],
        ] {
            assert!(
                parse(&argv).is_err(),
                "accepted mixed management arguments: {argv:?}"
            );
        }
    }

    #[test]
    fn end_of_options_keeps_journal_option_names_as_filesystem_operands() {
        assert_eq!(parse(&["--", "--history", "destination"]), Ok(None));
        assert_eq!(parse(&["source", "destination"]), Ok(None));
    }

    #[test]
    fn non_utf8_operation_id_is_rejected_without_a_lossy_conversion() {
        use std::os::unix::ffi::OsStringExt;
        assert!(parse_journal_command(&[
            OsString::from("--acknowledge"),
            OsString::from_vec(vec![0xff]),
        ])
        .is_err());
    }
}
