#!/usr/bin/env bash
# Isolated CI test only. No production storage endpoints or credentials.
set -euo pipefail
cd "$(dirname "$0")/.."
tmp="$(mktemp -d)"
name="dsp-minio-$(openssl rand -hex 5)"
cleanup() {
  docker rm -f "$name" >/dev/null 2>&1 || true
  rm -rf "$tmp"
}
trap cleanup EXIT
export AWS_ACCESS_KEY_ID="dsp$(openssl rand -hex 8)"
export AWS_SECRET_ACCESS_KEY="$(openssl rand -hex 24)"
export AWS_DEFAULT_REGION=us-east-1
export AWS_REGION=us-east-1
# MinIO community registries are no longer reliably public. Default to an official
# S3-compatible RustFS image; operators may explicitly choose an approved MinIO image.
backend="${DSP_S3_TEST_BACKEND:-rustfs}"
case "$backend" in
  rustfs)
    docker run -d --name "$name" -p 127.0.0.1::9000 \
      -e RUSTFS_ACCESS_KEY="$AWS_ACCESS_KEY_ID" -e RUSTFS_SECRET_KEY="$AWS_SECRET_ACCESS_KEY" \
      "${DSP_S3_TEST_IMAGE:-rustfs/rustfs:1.0.0}" >/dev/null ;;
  minio)
    docker run -d --name "$name" -p 127.0.0.1::9000 \
      -e MINIO_ROOT_USER="$AWS_ACCESS_KEY_ID" -e MINIO_ROOT_PASSWORD="$AWS_SECRET_ACCESS_KEY" \
      "${DSP_MINIO_IMAGE:?provide an approved MinIO image}" server /data >/dev/null ;;
  *) echo "Unknown S3 test backend" >&2; exit 2 ;;
esac
port="$(docker port "$name" 9000/tcp | sed -n 's/^127\.0\.0\.1://p')"
test -n "$port"
endpoint="http://127.0.0.1:$port"
python3 -m venv "$tmp/venv"
"$tmp/venv/bin/pip" -q install boto3
export DSP_IT_ENDPOINT="$endpoint"
export CDC_SHARED_CHECKPOINT_ID="it-$(openssl rand -hex 16)"
export CDC_SHARED_CHECKPOINT_URI="s3://dsp-checkpoints/fixture"
"$tmp/venv/bin/python" - <<'PY'
import os,time
import boto3
from botocore.config import Config
s3=boto3.client("s3",endpoint_url=os.environ["DSP_IT_ENDPOINT"],config=Config(s3={"addressing_style":"path"}))
for attempt in range(45):
    try:
        s3.list_buckets()
        break
    except Exception:
        if attempt == 44:
            raise
        time.sleep(1)
s3.create_bucket(Bucket="dsp-checkpoints")
s3.put_object(Bucket="dsp-checkpoints",Key="fixture/.datasyncpilot-store-id",Body=os.environ["CDC_SHARED_CHECKPOINT_ID"].encode())
PY
export FLINK_PLUGINS_DIR="$tmp/plugins"
mkdir -p "$FLINK_PLUGINS_DIR/s3-hadoop"
mvn -B -ntp dependency:copy -Dartifact=org.apache.flink:flink-s3-fs-hadoop:2.2.0 \
  "-DoutputDirectory=$FLINK_PLUGINS_DIR/s3-hadoop"
export CDC_CHECKPOINT_FS_PROPERTIES="$tmp/fs.properties"
printf 's3.endpoint=%s\ns3.path.style.access=true\ns3.connection.ssl.enabled=false\ns3.region=us-east-1\n' "$endpoint" > "$CDC_CHECKPOINT_FS_PROPERTIES"
export CDC_SHARED_STORAGE_IT=YES
mvn -B -ntp -Dtest=SharedCheckpointRemoteTest test
python3 - <<'PY'
from pathlib import Path
from xml.etree import ElementTree as ET
reports=list(Path("target/surefire-reports").glob("TEST-*SharedCheckpointRemoteTest.xml"))
assert len(reports)==1, reports
root=ET.parse(reports[0]).getroot()
assert int(root.attrib["tests"])>=2
assert all(int(root.attrib.get(x,"0"))==0 for x in ("failures","errors","skipped")),root.attrib
print("PASS: real S3-compatible filesystem and state restore tests")
PY
