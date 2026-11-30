"""Package each measured CLI with its native target's ordinary dependency notices."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile

sys.dont_write_bytecode = True
from clean import command, digest
from native import legacy_runner
from startup import save


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("protocol", "builds", "output", "tools_checkout", "pinned_tools"):
        parser.add_argument(field, type=lambda p: Path(p).resolve())
    parser.add_argument("sources", nargs=3, type=lambda p: Path(p).resolve())
    args = parser.parse_args()
    config = json.loads(args.protocol.read_text())
    sources = dict(zip(config["sources"], args.sources, strict=True))
    assert not args.tools_checkout.exists()
    args.output.mkdir()
    subprocess.run(["git", "worktree", "add", "--quiet", "--detach", str(args.tools_checkout),
                    config["sources"]["stock"]], cwd=sources["stock"], check=True)
    # This scratch caller passes the native target to the existing notice renderer.
    # The public command only accepts the two Linux release archive architectures.
    notices = args.tools_checkout / "xtask/src/notices.rs"
    original = notices.read_bytes()
    text = original.decode()
    marker = "pub(crate) fn generate(repository: &Path, args: NoticeArgs) -> Result<()> {"
    assert text.count(marker) == 1 and text.count("        args.architecture.rust_target(),") == 1
    text = text.replace(marker, marker.replace("repository:", "_repository:") +
                        "\n    let current = std::env::current_dir().expect(\"notice source\");" +
                        "\n    let repository = current.as_path();")
    text = text.replace("        args.architecture.rust_target(),", '        "aarch64-apple-darwin",')
    target = args.output / "tool-target"
    try:
        notices.write_text(text)
        subprocess.run(["cargo", "+" + config["toolchain"], "build", "--offline", "--locked",
                        "-p", "xtask", "--target-dir", str(target)], cwd=args.tools_checkout,
                       check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=1800)
    finally:
        notices.write_bytes(original)
        subprocess.run(["git", "worktree", "remove", str(args.tools_checkout)], cwd=sources["stock"], check=True)
    tool = target / "debug/xtask"
    settings = dict(os.environ)
    settings["PATH"] = str(args.pinned_tools) + os.pathsep + settings["PATH"]
    version = subprocess.check_output(["cargo", "+" + config["toolchain"], "about", "--version"],
                                      env=settings, text=True).strip()
    assert version == "cargo-about 0.9.2"
    result = {}
    with legacy_runner("footprint/licenses.py") as prior:
        for name, source in sources.items():
            assert command(source, "git", "rev-parse", "HEAD").strip() == config["sources"][name]
            folder = args.output / name
            folder.mkdir()
            dep_notice = folder / "dependencies.txt"
            completed = subprocess.run([tool, "cli", "notices", "--architecture", "amd64",
                                        "--rust-toolchain", config["toolchain"], "--output", dep_notice],
                                       cwd=source, env=settings, capture_output=True, timeout=900)
            if completed.returncode:
                raise RuntimeError(name + " native dependency notice rendering failed")
            notice = folder / "NOTICE"
            notice.write_bytes((source / "NOTICE").read_bytes() + b"\n" + dep_notice.read_bytes())
            work = args.builds / name
            receipt = json.loads((work / "receipt.json").read_text())
            original_binary = work / "dar-original"
            assert digest(original_binary) == receipt["original_sha256"]
            archive = folder / "dar-macos-arm64.tar.gz"
            members = [("dar", original_binary, 0o755), ("LICENSE", source / "LICENSE", 0o644),
                       ("NOTICE", notice, 0o644)]
            prior["write_archive"](archive, members)
            with tarfile.open(archive) as bundle:
                assert [(m.name, m.mode, m.uid, m.gid, m.mtime) for m in bundle.getmembers()] == [
                    (label, mode, 0, 0, 0) for label, _, mode in members]
            result[name] = dict(archive_bytes=archive.stat().st_size, archive_sha256=digest(archive),
                members=[dict(name=label, bytes=p.stat().st_size, sha256=digest(p)) for label,p,_ in members])
            save(folder / "receipt.json", result[name])
            print(name, result[name]["archive_bytes"], "archive bytes", flush=True)
    save(args.output / "archives.json", result)


if __name__ == "__main__":
    main()
