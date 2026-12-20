//! Captures build-time Git provenance for the unified `zinder` binary.

use std::{
    env, fs,
    path::{Path, PathBuf},
    process::Command,
};

#[allow(
    clippy::print_stdout,
    reason = "build scripts communicate with Cargo through stdout"
)]
fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=ZINDER_BUILD_GIT_SHA");
    println!("cargo:rerun-if-env-changed=ZINDER_BUILD_GIT_COMMIT");

    let manifest_dir = env::var_os("CARGO_MANIFEST_DIR").map(PathBuf::from);
    let git_dir = manifest_dir.as_deref().and_then(find_git_dir);
    if let Some(dir) = git_dir.as_deref() {
        emit_git_rerun_directives(dir);
    }

    let git_sha = resolve_git_sha(manifest_dir.as_deref(), git_dir.is_some());
    // Avoid a `ZINDER_` prefix on the emitted rustc-env key so Cargo does not
    // inject an unknown `ZINDER_*` variable into test subprocess environments.
    println!("cargo:rustc-env=BUILD_GIT_SHA={git_sha}");
}

fn resolve_git_sha(manifest_dir: Option<&Path>, has_git_dir: bool) -> String {
    let explicit_sha = env::var("ZINDER_BUILD_GIT_SHA").ok();
    if let Some(sha) = explicit_sha
        .as_deref()
        .map(str::trim)
        .filter(|sha| !sha.is_empty() && *sha != "unknown")
    {
        return sha.to_owned();
    }

    if let Some(commit) = env::var("ZINDER_BUILD_GIT_COMMIT")
        .ok()
        .as_deref()
        .map(str::trim)
        .filter(|commit| !commit.is_empty() && *commit != "unknown")
    {
        return commit.to_owned();
    }

    if explicit_sha.as_deref().map(str::trim) == Some("unknown") {
        return "unknown".to_owned();
    }

    if has_git_dir
        && let Some(dir) = manifest_dir
        && let Some(sha) = read_git_short_head(dir)
    {
        return sha;
    }

    "unknown".to_owned()
}

fn read_git_short_head(manifest_dir: &Path) -> Option<String> {
    let output = Command::new("git")
        .args(["rev-parse", "--short=12", "HEAD"])
        .current_dir(manifest_dir)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let sha = String::from_utf8(output.stdout).ok()?;
    let trimmed = sha.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn find_git_dir(start: &Path) -> Option<PathBuf> {
    for ancestor in start.ancestors() {
        let dot_git = ancestor.join(".git");
        if dot_git.is_dir() {
            return Some(dot_git);
        }
        if dot_git.is_file() {
            let contents = fs::read_to_string(&dot_git).ok()?;
            let raw_dir = contents.trim().strip_prefix("gitdir:")?.trim();
            let candidate = Path::new(raw_dir);
            let resolved = if candidate.is_absolute() {
                candidate.to_path_buf()
            } else {
                ancestor.join(candidate)
            };
            if resolved.is_dir() {
                return Some(resolved);
            }
        }
    }
    None
}

#[allow(
    clippy::print_stdout,
    reason = "build scripts communicate with Cargo through stdout"
)]
fn emit_git_rerun_directives(git_dir: &Path) {
    let head_path = git_dir.join("HEAD");
    if !head_path.is_file() {
        return;
    }
    println!("cargo:rerun-if-changed={}", head_path.display());

    let Ok(head_contents) = fs::read_to_string(&head_path) else {
        return;
    };
    let Some(ref_rel) = head_contents.trim().strip_prefix("ref:").map(str::trim) else {
        return;
    };

    let common_dir = read_common_dir(git_dir).unwrap_or_else(|| git_dir.to_path_buf());
    let local_ref = git_dir.join(ref_rel);
    if local_ref.is_file() {
        println!("cargo:rerun-if-changed={}", local_ref.display());
        return;
    }
    let common_ref = common_dir.join(ref_rel);
    if common_ref.is_file() {
        println!("cargo:rerun-if-changed={}", common_ref.display());
        return;
    }
    let packed_refs = common_dir.join("packed-refs");
    if packed_refs.is_file() {
        println!("cargo:rerun-if-changed={}", packed_refs.display());
    }
}

fn read_common_dir(git_dir: &Path) -> Option<PathBuf> {
    let raw = fs::read_to_string(git_dir.join("commondir")).ok()?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let candidate = Path::new(trimmed);
    let resolved = if candidate.is_absolute() {
        candidate.to_path_buf()
    } else {
        git_dir.join(candidate)
    };
    resolved.is_dir().then_some(resolved)
}
