#!/usr/bin/env python3
"""Fail when a source-only GPU overlay would conceal dependency or file removal changes."""

# AI-NOTICE:Schema-Version=0.1
# AI-NOTICE:License=AGPL-3.0-or-later
# AI-NOTICE:Project=Ava
# AI-NOTICE:Repository=https://github.com/pi0n00r/Ava
# AI-NOTICE:Author=Gary Bajaj

from __future__ import annotations

import hashlib
import subprocess
from pathlib import Path


BASE_REVISION = "a63779f401e64fcfd4e4b1366992057345d0181f"
BASE_DIGEST = "sha256:8797971d7aab6cd736617d9f11159611cffae5d01adee9951d1c57ef24c667a8"
BASE_PATHS_SHA256 = "8657e66d2d61ea2ffd5462c7cec283cee8975e891ec22949c9f8d0658af64b3c"
DEPENDENCY_INPUTS = {
    "local_ai_server/Dockerfile.gpu": "ad29ba5f18d3edd256946530a2e4da6a68d71d983c365a92aa581801942626d1",
    "local_ai_server/requirements.txt": "393e67ab69cdb3a69bcf2b8534cde3d0cc5fc71ada7a16772f11ce8fdeb80543",
    "local_ai_server/requirements-base.txt": "b5ddf4361434cc1b32a39201123a6faa1d28ac44b903bb1aad8f44ba5f5aa4f6",
}


def git(*args: str) -> str:
    return subprocess.run(
        ["git", *args],
        check=True,
        text=True,
        stdout=subprocess.PIPE,
    ).stdout


def main() -> None:
    baseline = Path("scripts/gpu-base-paths.txt").read_bytes()
    if hashlib.sha256(baseline).hexdigest() != BASE_PATHS_SHA256:
        raise SystemExit("GPU baseline path manifest changed")
    base_paths = set(baseline.decode("utf-8").splitlines())
    tracked = set(git("ls-files", "--", "local_ai_server").splitlines())
    removals = sorted(base_paths - tracked)
    if removals:
        raise SystemExit(
            "GPU source removals or renames require a clean base rebuild: "
            + ", ".join(removals)
        )

    # The sole requirements change is a marker skipped by the pinned Python 3.11
    # GPU base. Keep the old dependency set as an independently checked invariant.
    requirements = Path("local_ai_server/requirements.txt").read_bytes()
    compatibility_marker = (b'# Python 3.13+ removed stdlib audioop; production stays on Python 3.11.\n'
                            b'audioop-lts==0.3.1; python_version >= "3.13"\n\n')
    if requirements.count(compatibility_marker) != 1 or hashlib.sha256(
        requirements.replace(compatibility_marker, b"")
    ).hexdigest() != "2838473a2dc763e39536c72955deda7c9b0e9d7d038a1442f8a00a6b31cfd2a4":
        raise SystemExit("GPU 3.11 requirements changed beyond inert compatibility marker")

    forbidden_inputs = sorted(
        path for path, expected in DEPENDENCY_INPUTS.items()
        if hashlib.sha256(Path(path).read_bytes()).hexdigest() != expected
    )
    if forbidden_inputs:
        raise SystemExit(
            "GPU dependency inputs changed; rebuild Dockerfile.gpu and rotate the "
            f"overlay base instead: {', '.join(forbidden_inputs)}"
        )

    dockerfile = Path("local_ai_server/Dockerfile.gpu.overlay").read_text(
        encoding="utf-8"
    )
    for expected in (BASE_REVISION, BASE_DIGEST):
        if expected not in dockerfile:
            raise SystemExit(f"GPU overlay is not pinned to {expected}")

    print(
        f"GPU overlay qualified against {BASE_REVISION}: "
        f"{len(tracked - base_paths)} additional source paths"
    )


if __name__ == "__main__":
    main()
