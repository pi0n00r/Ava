"""Isolated bounded reader for one outbound prompt."""

from __future__ import annotations

import hashlib
import json
import errno
import sys
from pathlib import Path

import remote_pbx_media


def main() -> int:
    if sys.argv[1:] == ["--fingerprints"]:
        # The parent sends the immutable snapshot through a pipe, never argv.
        # File discovery and hashing both stay in this killable child.
        try:
            payload = json.loads(sys.stdin.buffer.read(65537))
            sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
            from api import outbound
            config = outbound.remote_pbx_media.MediaConfiguration(**payload["configuration"])
            outbound.remote_pbx_media.MEDIA_ROOT = Path(payload["media_root"])
            outbound._media_dir = lambda: payload["media_dir"]
            result = outbound._media_content_revisions(payload["uris"], config)
            sys.stdout.write(json.dumps(result))
            return 0
        except Exception:
            return 4
    if len(sys.argv) != 5:
        return 2
    raw_media_root, filename, revision, raw_limit = sys.argv[1:]
    try:
        remote_pbx_media.MEDIA_ROOT = Path(raw_media_root)
        limit = int(raw_limit)
        content = remote_pbx_media.read_media_content(filename, max_bytes=limit)
    except remote_pbx_media.MediaFileTooLargeError:
        return 3
    except OSError as exc:
        return 4 if exc.errno in (None, errno.ENOENT, errno.ENOTDIR, errno.ELOOP, errno.ESTALE) else 6
    except (TypeError, ValueError):
        return 4
    if hashlib.sha256(content).hexdigest() != revision:
        return 5
    sys.stdout.buffer.write(content)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
