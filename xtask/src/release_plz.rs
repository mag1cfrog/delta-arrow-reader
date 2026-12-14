use std::{env, fs, path::Path, process::Command};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

use crate::{
    Result, build::is_full_commit_sha, command::command_output, release_selection::github, run,
    validation_record::REPOSITORY,
};

fn stable_version(tag: &str) -> Option<[u64; 3]> {
    let parts: Vec<_> = tag.strip_prefix('v')?.split('.').collect();
    let [major, minor, patch]: [&str; 3] = parts.try_into().ok()?;
    let version = [
        major.parse().ok()?,
        minor.parse().ok()?,
        patch.parse().ok()?,
    ];
    (format!("v{}.{}.{}", version[0], version[1], version[2]) == tag).then_some(version)
}

pub fn prepare_config(destination: &Path) -> Result<()> {
    let mut source = fs::read_to_string("release-plz.toml")?;
    let tags = String::from_utf8(run("git", &["tag", "--list", "v*"])?)?;
    // Match release-plz 0.3.171: select the highest stable version, not the newest commit.
    let latest = tags
        .lines()
        .filter_map(|tag| stable_version(tag).map(|version| (version, tag)))
        .max();
    if let Some((_, tag)) = latest {
        let files = run(
            "git",
            &[
                "ls-tree",
                "--name-only",
                &format!("refs/tags/{tag}^{{commit}}"),
                "--",
                "crates/delta-arrow-reader-python/Cargo.toml",
            ],
        )?;
        if files.is_empty() {
            let mut config: toml::Table = source.parse()?;
            let python = config
                .get_mut("package")
                .and_then(toml::Value::as_array_mut)
                .and_then(|packages| {
                    packages.iter_mut().find(|package| {
                        package.get("name").and_then(toml::Value::as_str)
                            == Some("delta-arrow-reader-python")
                    })
                })
                .and_then(toml::Value::as_table_mut)
                .ok_or("release-plz config must contain delta-arrow-reader-python")?;
            if !run("git", &["tag", "--list", "python-bootstrap-v*"])?.is_empty() {
                return Err("the Python bootstrap tag prefix must have no existing tags".into());
            }
            // shortcut: release-plz rejects missing baseline packages; remove when upstream handles initial releases.
            python.insert(
                "git_tag_name".into(),
                "python-bootstrap-v{{ version }}".into(),
            );
            source = toml::to_string(&config)?;
            println!("{tag} predates the Python crate; plan its initial release");
        }
    }
    fs::write(destination, source)?;
    Ok(())
}

fn workspace_version(manifest: &str) -> Result<String> {
    let manifest: toml::Table = manifest.parse()?;
    let version = manifest
        .get("workspace")
        .and_then(|workspace| workspace.get("package"))
        .and_then(|package| package.get("version"))
        .and_then(toml::Value::as_str)
        .ok_or("missing workspace package version")?;
    Ok(version.to_owned())
}

// The runner has its own Cargo workspace. Keep its entire dependency resolution
// pinned and change just the path package, without checking out or running PR code.
pub fn sync_runner_lock() -> Result<()> {
    const BOT: &str = "release-plz-bot-mag1cfrog[bot]";
    const LOCK: &str = "benches/selective_read/runners/dar/Cargo.lock";
    let base = env::var("GITHUB_SHA")?;
    let release: Value = serde_json::from_str(&env::var("RELEASE_PR")?)?;
    let number = release["number"]
        .as_u64()
        .ok_or("missing release PR number")?;
    let branch = release["head_branch"]
        .as_str()
        .ok_or("missing release branch")?;
    if env::var("GITHUB_REPOSITORY")? != REPOSITORY
        || !is_full_commit_sha(&base)
        || release["base_branch"] != "main"
        || !branch.starts_with("release-plz-")
    {
        return Err("expected an upstream release-plz PR targeting main".into());
    }
    let pr: Value = github::get(&format!("pulls/{number}"))?;
    let head = pr["head"]["sha"]
        .as_str()
        .ok_or("missing release PR head")?;
    if pr["number"] != number
        || pr["state"] != "open"
        || pr["user"]["login"] != BOT
        || pr["head"]["repo"]["full_name"] != REPOSITORY
        || pr["head"]["ref"] != branch
        || pr["base"]["repo"]["full_name"] != REPOSITORY
        || pr["base"]["ref"] != "main"
        || pr["base"]["sha"] != base
        || !is_full_commit_sha(head)
    {
        return Err("release PR does not match the release-plz result and main commit".into());
    }
    let read = |path: &str| {
        command_output(
            github::request(&format!("contents/{path}?ref={head}"))
                .args(["-H", "Accept: application/vnd.github.raw+json"]),
        )
    };
    let old = workspace_version(&fs::read_to_string("Cargo.toml")?)?;
    let new = workspace_version(&read("Cargo.toml")?)?;
    let version =
        |v: &str| stable_version(&format!("v{v}")).ok_or("expected a stable release version");
    if version(&new)? <= version(&old)? {
        return Err("release PR must increase the workspace version".into());
    }
    let lock = fs::read_to_string(LOCK)?;
    let entry = |v: &str| {
        format!("[[package]]\nname = \"delta-arrow-reader\"\nversion = \"{v}\"\ndependencies = [")
    };
    let current = entry(&old);
    if lock.matches(&current).count() != 1 {
        return Err(
            "expected one local reader entry at the main version in the DAR runner lock".into(),
        );
    }
    let updated = lock.replace(&current, &entry(&new));
    let remote = read(LOCK)?;
    if remote == updated {
        return Ok(());
    }
    let commit: Value = github::get(&format!("commits/{head}"))?;
    if remote != lock
        || commit["sha"] != head
        || commit["author"]["login"] != BOT
        || commit["parents"]
            .as_array()
            .is_none_or(|parents| parents.len() != 1 || parents[0]["sha"] != base)
    {
        return Err(
            "release branch has other changes, refusing to overwrite the runner lock".into(),
        );
    }

    // Bind the write to the exact head we inspected, including on concurrent runs.
    let request = tempfile::NamedTempFile::new()?;
    // A rebase merge makes this the push's head commit. Keep the release trigger.
    let headline = format!("chore: release v{new} (sync DAR benchmark lockfile)");
    serde_json::to_writer(
        &request,
        &json!({
            "query": "mutation($input: CreateCommitOnBranchInput!) { createCommitOnBranch(input: $input) { commit { oid } } }",
            "variables": {"input": {
                "branch": {"repositoryNameWithOwner": REPOSITORY, "branchName": branch},
                "expectedHeadOid": head,
                "message": {"headline": headline},
                "fileChanges": {"additions": [{"path": LOCK, "contents": STANDARD.encode(updated)}]}
            }}
        }),
    )?;
    let response: Value = serde_json::from_str(&command_output(
        Command::new("gh")
            .args(["api", "--hostname", "github.com", "graphql", "--input"])
            .arg(request.path()),
    )?)?;
    if !response["errors"].is_null()
        || !response["data"]["createCommitOnBranch"]["commit"]["oid"]
            .as_str()
            .is_some_and(|sha| is_full_commit_sha(sha) && sha != head)
    {
        return Err("GitHub did not confirm the runner lockfile commit".into());
    }
    Ok(())
}
