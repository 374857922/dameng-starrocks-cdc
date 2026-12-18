"""Build a portable offline ZIP from an already verified runtime (no secrets or state)."""
import hashlib
from pathlib import Path
import zipfile

root = Path(__file__).resolve().parents[1]
target = root / "target"
files = [
    target / "flink-cdc-pipeline-connector-dameng-3.7.0-SNAPSHOT.jar",
    target / "flink-cdc-pipeline-connector-dameng-3.7.0-SNAPSHOT-connector.jar",
    target / "capture-worker/capture-worker.jar",
    root / "deploy/start.sh", root / "deploy/start.bat",
    root / "deploy/datasyncpilot-master.service.example",
    root / "deploy/datasyncpilot-worker.service.example",
    root / "deploy/worker-nginx.conf.example",
    root / "config/worker-nodes.example.json",
    root / "README.md",
    *sorted((root / "deploy").glob("compose*.yaml")),
    root / "deploy/Dockerfile", root / "deploy/container-entrypoint.sh",
    root / "deploy/legacy.security",
    root / "deploy/worker-container-nginx.conf",
    root / "deploy/docker-config.example.env",
    root / "deploy/container-nodes.example.json",
    root / "deploy/postgres-task-lease.sql",
]
for directory in (target / "runtime-libs", target / "capture-worker/lib"):
    jars = sorted(directory.glob("*.jar"))
    if not jars:
        raise SystemExit("Missing runtime dependencies: " + str(directory))
    files.extend(jars)
files.extend(sorted((root / "docs").glob("*.md")))
for file in files:
    if not file.is_file() or file.is_symlink():
        raise SystemExit("Missing or unsafe runtime file: " + str(file))
out = target / "dist"
out.mkdir(exist_ok=True)
archive = out / "datasyncpilot-runtime.zip"
# JARs are already compressed; avoid wasting CPU recompressing them.
with zipfile.ZipFile(archive, "w", zipfile.ZIP_STORED, allowZip64=True) as z:
    for file in files:
        z.write(file, "datasyncpilot/" + file.relative_to(root).as_posix())
digest = hashlib.sha256()
with archive.open("rb") as f:
    for block in iter(lambda: f.read(1024 * 1024), b""):
        digest.update(block)
archive.with_suffix(".zip.sha256").write_text(digest.hexdigest() + "  " + archive.name + "\n", encoding="ascii")
print(archive)
