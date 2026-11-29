#!/usr/bin/env bash
# Record the source revision and hashes of the actual staged runtime files.
set -euo pipefail
if [[ $# != 1 || ! -d "$1" ]]; then
    echo "Usage: $0 STAGED_RUNTIME_DIRECTORY" >&2
    exit 2
fi

repo=$(cd "$(dirname "$0")/.." && pwd)
if [[ -n "$(git -C "$repo" status --porcelain)" ]]; then
    echo "Release verification requires a clean checkout. Commit the candidate changes first." >&2
    exit 1
fi

python3 - "$repo" "$1" <<'PY'
import hashlib
import pathlib
import subprocess
import sys

repo, bundle = sys.argv[1], pathlib.Path(sys.argv[2]).resolve()
files = sorted(path for path in bundle.rglob("*.jar") if path.is_file())
if not files:
    raise SystemExit("No runtime JARs in staged directory")
commit = subprocess.check_output(["git", "-C", repo, "rev-parse", "HEAD"], text=True).strip()
print(f"# checkout {commit}")
for path in files:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    print(f"{digest.hexdigest()}  {path.relative_to(bundle).as_posix()}")
PY
