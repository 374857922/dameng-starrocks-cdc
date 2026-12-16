"""Create an offline Windows x64 ZIP from a verified Maven build."""
import argparse
import hashlib
import os
from pathlib import Path
import re
import subprocess
import sys
import zipfile

ROOT = Path(__file__).resolve().parents[1]
DIST = ROOT / "target/dist"
VENDOR = {
    "debezium-connector-dm-1.9.7.Final.jar": "8badea63fbe9cfd184e03f6b6ec7f83e16501422",
    "debezium-connector-kingbase-1.9.7.Final.jar": "9d2c1dd7f6b6b86ce25dca926212bca3fa97d801",
}
p = argparse.ArgumentParser()
p.add_argument("--jdk", required=True, type=Path, help="Windows x64 JDK 17 directory")
p.add_argument("--include-vendor", action="store_true", help="Authorized internal distribution only")
args = p.parse_args()
jdk = args.jdk.resolve()
release = (jdk / "release").read_text(encoding="utf-8")
if not re.search(r'^JAVA_VERSION="17(?:[.+][^"]*)?"$', release, re.M):
    raise SystemExit("JDK 17 required")
if not re.search(r'^OS_ARCH="(?:amd64|x86_64)"$', release, re.M):
    raise SystemExit("Windows x64 JDK required")
with (jdk / "bin/java.exe").open("rb") as f:
    if f.read(2) != b"MZ":
        raise SystemExit("Not a Windows executable")
if not (jdk / "legal").is_dir():
    raise SystemExit("JDK legal notices missing")
vendors = []
if args.include_vendor:
    for name, expected in VENDOR.items():
        source = ROOT / "target/vendor" / name
        if not source.is_file() or source.is_symlink():
            raise SystemExit("Missing authorized connector: " + name)
        data = source.read_bytes()
        actual = hashlib.sha1(("blob %d\0" % len(data)).encode("ascii") + data).hexdigest()
        if actual != expected:
            raise SystemExit("Connector Git blob hash mismatch: " + name)
        vendors.append(source)
subprocess.run([sys.executable, str(ROOT / "deploy/package-runtime.py")], check=True)
name = "datasyncpilot-windows-x64" + ("-full" if args.include_vendor else "") + ".zip"
out = DIST / name
tmp = out.with_suffix(".zip.tmp")
try:
    with zipfile.ZipFile(DIST / "datasyncpilot-runtime.zip") as base, zipfile.ZipFile(
        tmp, "w", zipfile.ZIP_DEFLATED, compresslevel=3, allowZip64=True
    ) as z:
        for item in base.infolist():
            if "/vendor/" in item.filename:
                raise SystemExit("Unexpected vendor dependency in public base")
            z.writestr(item, base.read(item), compress_type=zipfile.ZIP_STORED)
        for f in sorted(jdk.rglob("*")):
            if f.is_symlink():
                raise SystemExit("Unexpected JDK symlink: " + str(f))
            if f.is_file():
                z.write(f, "datasyncpilot/jre/" + f.relative_to(jdk).as_posix())
        for f in sorted((ROOT / "deploy/windows").glob("*")):
            if f.is_file() and not f.is_symlink():
                z.write(f, "datasyncpilot/" + f.name)
        for f in vendors:
            z.write(f, "datasyncpilot/target/vendor/" + f.name)
    os.replace(tmp, out)
finally:
    tmp.unlink(missing_ok=True)
digest = hashlib.sha256()
with out.open("rb") as f:
    for block in iter(lambda: f.read(1024 * 1024), b""):
        digest.update(block)
out.with_suffix(".zip.sha256").write_text(digest.hexdigest() + "  " + out.name + "\n", encoding="ascii")
print(out)
