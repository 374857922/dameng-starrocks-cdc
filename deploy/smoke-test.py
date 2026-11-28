"""Packaged multi-process smoke: no DB credentials or licensed binaries required."""
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
TARGET = ROOT / "target"
JAR = TARGET / "flink-cdc-pipeline-connector-dameng-3.7.0-SNAPSHOT.jar"
LIBS = TARGET / "runtime-libs"
CP = os.pathsep.join(map(str, (JAR, LIBS / "flink-cdc-runtime-3.7.0-2.2.jar", LIBS / "*")))
MAIN = "com.dm8.cdc.app.DamengToStarRocksApp"
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))

def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]

def request(p, path, token=None):
    data = b"{}" if path.startswith("/worker/") else None
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    with OPENER.open(urllib.request.Request("http://127.0.0.1:" + str(p) + path,
                                           data=data, headers=headers), timeout=3) as response:
        return json.load(response)

def ready(proc, p, path, token=None):
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError("JVM exited before readiness")
        try:
            return request(p, path, token)
        except (OSError, ValueError):
            time.sleep(.25)
    raise RuntimeError("Readiness timeout")

def stop(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=15)

def main():
    if not JAR.is_file() or not LIBS.is_dir():
        raise RuntimeError("Build complete runtime before smoke test")
    with tempfile.TemporaryDirectory(prefix="dsp-deploy-") as tmp:
        work = Path(tmp)
        processes = []
        logs = []
        def launch(mode, p, data, settings):
            env = {k: v for k, v in os.environ.items()
                   if not k.startswith("CDC_WORKER_") and k != "CDC_ADMIN_INITIAL_PASSWORD"}
            env.update(settings)
            log = work / (data.name + "-" + str(len(processes)) + ".log")
            with log.open("wb") as out:
                proc = subprocess.Popen(["java", "-Xmx512m", "-cp", CP, MAIN, mode,
                                         "--port", str(p), "--data-dir", str(data)],
                                         cwd=ROOT, env=env, stdout=out, stderr=subprocess.STDOUT)
            processes.append(proc)
            logs.append(log)
            return proc
        try:
            password = secrets.token_hex(24)
            pm = port()
            master = launch("--web", pm, work / "master", {
                "CDC_WEB_BIND": "127.0.0.1", "CDC_ADMIN_INITIAL_PASSWORD": password})
            assert ready(master, pm, "/api/health")["status"] == "UP"
            stop(master)
            p1, p2 = port(), port()
            while p1 == p2:
                p2 = port()
            t1, t2 = secrets.token_hex(32), secrets.token_hex(32)
            def worker(p, node, token):
                return launch("--worker", p, work / node, {"CDC_WORKER_ID": node,
                        "CDC_WORKER_TOKEN": token, "CDC_WORKER_CAPACITY": "2"})
            a, b = worker(p1, "a", t1), worker(p2, "b", t2)
            assert ready(a, p1, "/worker/health", t1)["nodeId"] == "a"
            assert ready(b, p2, "/worker/health", t2)["nodeId"] == "b"
            try:
                request(p1, "/worker/health", "invalid")
                raise AssertionError("Unauthorized probe unexpectedly succeeded")
            except urllib.error.HTTPError as exc:
                assert exc.code == 401
            cfg = work / "nodes.json"
            cfg.write_text(json.dumps([
                {"id": "a", "url": "http://127.0.0.1:" + str(p1), "tokenEnv": "SMOKE_A_TOKEN", "capacity": 2},
                {"id": "b", "url": "http://127.0.0.1:" + str(p2), "tokenEnv": "SMOKE_B_TOKEN", "capacity": 2}
            ]), encoding="utf-8")
            master = launch("--web", pm, work / "master", {
                "CDC_WEB_BIND": "127.0.0.1", "CDC_ADMIN_INITIAL_PASSWORD": password,
                "CDC_WORKER_NODES_FILE": str(cfg), "SMOKE_A_TOKEN": t1, "SMOKE_B_TOKEN": t2})
            assert ready(master, pm, "/api/health")["status"] == "UP"
            stop(a)
            assert request(p2, "/worker/health", t2)["active"] == 0
            a = worker(p1, "a", t1)
            assert ready(a, p1, "/worker/health", t1)["nodeId"] == "a"
            stop(master)
            assert request(p1, "/worker/health", t1)["active"] == 0
            assert request(p2, "/worker/health", t2)["active"] == 0
            print("PASS: standalone controller, two worker JVMs, authenticated health, worker and master restart/isolation")
        except Exception:
            for log in logs:
                # Only ephemeral test instances, no actual connection credentials.
                print(log.name, log.read_text(encoding="utf-8", errors="replace")[-4000:])
            raise
        finally:
            for proc in reversed(processes):
                stop(proc)

if __name__ == "__main__":
    main()
