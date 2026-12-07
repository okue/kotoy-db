"""Stage Markdown and its cited local sources, then build or preview with Zensical."""
import argparse
import os
from pathlib import Path
import re
import subprocess
import sys

from watchfiles import watch

ROOT = Path(__file__).resolve().parents[2]
DOCS = ROOT / "docs"
INPUT = ROOT / "build/docs-input"
LINK = re.compile(r"\]\((\.\./[^()\s]+\.(?:kt|py))\)")


def stage():
    files = {}
    watch_dirs = {DOCS}
    for path in DOCS.rglob("*"):
        if not path.is_file():
            continue
        target = INPUT / path.relative_to(DOCS)

        def source_link(match):
            source = (path.parent / match[1]).resolve()
            if not source.is_file():
                # Keep serving while a cited source is renamed or deleted; the link stays broken until fixed.
                print(f"{path.relative_to(ROOT)}: missing source {match[1]}", file=sys.stderr)
                return match[0]
            asset = INPUT / "source" / (source.relative_to(ROOT).as_posix() + ".txt")
            files[asset] = source.read_bytes()
            watch_dirs.add(source.parent)
            return f"]({os.path.relpath(asset, target.parent)})"

        if path.suffix == ".md":
            files[target] = LINK.sub(source_link, path.read_text()).encode()
        else:
            files[target] = path.read_bytes()
    for target, content in files.items():
        if not target.exists() or target.read_bytes() != content:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content)
    for old in INPUT.rglob("*"):
        if old.is_file() and old not in files:
            old.unlink()
    return watch_dirs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("build", "serve"))
    args, flags = parser.parse_known_args()
    watch_dirs = stage()
    command = [sys.executable, "-m", "zensical", args.command, *flags]
    if args.command == "build":
        return subprocess.run(command, cwd=ROOT).returncode
    with subprocess.Popen(command, cwd=ROOT) as server:
        try:
            while server.poll() is None:
                for changes in watch(*watch_dirs, yield_on_timeout=True, rust_timeout=1000):
                    if server.poll() is not None:
                        return server.returncode
                    if changes:
                        updated = stage()
                        if updated != watch_dirs:
                            watch_dirs = updated
                            break
            return server.returncode
        except KeyboardInterrupt:
            pass
        finally:
            if server.poll() is None:
                server.terminate()


if __name__ == "__main__":
    sys.exit(main())
