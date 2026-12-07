#!/usr/bin/env python3
"""Fail when a source-only GPU overlay would conceal dependency or file removal changes."""

# AI-NOTICE:Schema-Version=0.1
# AI-NOTICE:License=AGPL-3.0-or-later
# AI-NOTICE:Project=Ava
# AI-NOTICE:Repository=https://github.com/pi0n00r/Ava
# AI-NOTICE:Author=Gary Bajaj

from __future__ import annotations

import subprocess
from pathlib import Path


BASE_REVISION = "7599772e013c9592ccf186e197dad771c6d7685d"
BASE_DIGEST = "sha256:3a810bf27eae1c645507332a88b5ee495b4b33e7944bede61317ab58322e1a8d"
DEPENDENCY_INPUTS = {
    "local_ai_server/Dockerfile.gpu",
    "local_ai_server/requirements.txt",
    "local_ai_server/requirements-base.txt",
}


def git(*args: str) -> str:
    return subprocess.run(
        ["git", *args],
        check=True,
        text=True,
        stdout=subprocess.PIPE,
    ).stdout


def main() -> None:
    git("merge-base", "--is-ancestor", BASE_REVISION, "HEAD")
    changes = []
    for line in git(
        "diff",
        "--name-status",
        "--find-renames",
        f"{BASE_REVISION}..HEAD",
        "--",
        "local_ai_server",
    ).splitlines():
        fields = line.split("\t")
        status = fields[0]
        paths = fields[1:]
        changes.append((status, paths))

    changed_paths = {path for _, paths in changes for path in paths}
    forbidden_inputs = sorted(changed_paths & DEPENDENCY_INPUTS)
    if forbidden_inputs:
        raise SystemExit(
            "GPU dependency inputs changed; rebuild Dockerfile.gpu and rotate the "
            f"overlay base instead: {', '.join(forbidden_inputs)}"
        )

    removals = [
        " -> ".join(paths)
        for status, paths in changes
        if status.startswith(("D", "R"))
    ]
    if removals:
        raise SystemExit(
            "GPU source removals or renames require a clean base rebuild: "
            + ", ".join(removals)
        )

    dockerfile = Path("local_ai_server/Dockerfile.gpu.overlay").read_text(
        encoding="utf-8"
    )
    for expected in (BASE_REVISION, BASE_DIGEST):
        if expected not in dockerfile:
            raise SystemExit(f"GPU overlay is not pinned to {expected}")

    print(
        f"GPU overlay qualified against {BASE_REVISION}: "
        f"{len(changes)} additive/modified source paths"
    )


if __name__ == "__main__":
    main()
