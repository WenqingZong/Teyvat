//! Bakes the commit being built into the `GIT_COMMIT_HASH` environment variable, which
//! `leyline::build::GIT_COMMIT_HASH` reads at compile time. A build outside a git checkout fails.

use std::fs::read_to_string;
use std::io::{Write, stdout};
use std::path::{Path, PathBuf};
use std::process::Command;

fn main() {
    let commit_hash = git(&["rev-parse", "HEAD"]);
    let git_directory = PathBuf::from(git(&["rev-parse", "--absolute-git-dir"]));
    let common_directory = PathBuf::from(git(&[
        "rev-parse",
        "--path-format=absolute",
        "--git-common-dir",
    ]));
    // HEAD moves when a checkout rewrites `HEAD`, when a commit updates the active branch ref
    // (including slash-containing names such as `feat/foo`), or when refs are packed. Watch only
    // existing paths so cargo does not rerun this script on every build.
    let head_path = git_directory.join("HEAD");
    let mut watched_paths = vec![head_path.clone(), common_directory.join("packed-refs")];
    if let Ok(head_contents) = read_to_string(&head_path)
        && let Some(ref_path) = head_contents.trim().strip_prefix("ref: ")
    {
        let full_ref_path = common_directory.join(ref_path.trim());
        if full_ref_path.exists() {
            watched_paths.push(full_ref_path);
        } else if let Some(ancestor) = full_ref_path.ancestors().find(|path| path.exists()) {
            watched_paths.push(ancestor.to_path_buf());
        }
    }
    let mut directives = stdout().lock();
    for path in watched_paths.iter().filter(|path| path.exists()) {
        writeln!(directives, "cargo::rerun-if-changed={}", path.display())
            .expect("cargo reads build script directives from stdout");
    }
    writeln!(directives, "cargo::rustc-env=GIT_COMMIT_HASH={commit_hash}")
        .expect("cargo reads build script directives from stdout");
}

/// Runs git in this crate's directory and returns its trimmed stdout.
fn git(arguments: &[&str]) -> String {
    let output = Command::new("git")
        .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")))
        .args(arguments)
        .output()
        .expect("git must be installed to build leyline");
    assert!(
        output.status.success(),
        "git {} failed: {}",
        arguments.join(" "),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .expect("git prints UTF-8")
        .trim()
        .to_owned()
}
