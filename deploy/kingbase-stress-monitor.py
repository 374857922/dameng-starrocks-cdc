#!/usr/bin/env python3
"""Observer for disposable Linux CI only. No payloads or credentials in metrics."""
import csv
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import time

ROOT = pathlib.Path("target/kingbase-stress")
ROOT.mkdir(parents=True, exist_ok=True)
PHASE = ROOT / "phases.csv"
SAMPLES = ROOT / "samples.jsonl"

def run(args, timeout=8):
    try:
        p = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
        return p.stdout.strip() if p.returncode == 0 else None
    except (OSError, subprocess.TimeoutExpired):
        return None

def ksql(sql):
    return run(["docker", "exec", "-u", "kingbase", "-e",
                "PGPASSWORD=" + os.environ["CDC_E2E_SOURCE_PASSWORD"], "-e",
                "KINGBASE_PASSWORD=" + os.environ["CDC_E2E_SOURCE_PASSWORD"],
                "dsp-kingbase", "/home/kingbase/install/kingbase/bin/ksql",
                "-X", "-h", "127.0.0.1", "-p", "54321", "-U", "system", "-d", "test",
                "-At", "-v", "ON_ERROR_STOP=1", "-c", sql])

def lsn(value):
    hi, lo = value.split("/")
    return (int(hi, 16) << 32) + int(lo, 16)

WAL_QUERY = None

def wal():
    global WAL_QUERY
    candidates = [WAL_QUERY] if WAL_QUERY else [(view,current)
        for view in ("pg_replication_slots", "sys_replication_slots")
        for current in ("pg_current_wal_lsn", "sys_current_wal_lsn", "pg_current_xlog_location", "sys_current_xlog_location")]
    for view,current in candidates:
        data = ksql(f"SELECT slot_name,active,restart_lsn,confirmed_flush_lsn,{current}() FROM {view} WHERE slot_name LIKE 'dbz_kb_%'")
        if data is None:
            continue
        WAL_QUERY = (view,current)
        rows = []
        for line in data.splitlines():
            name, active, restart, confirmed, now = line.split("|")
            rows.append({"slot": name, "active": active == "t",
                         "retained_bytes": max(0, lsn(now)-lsn(restart)) if restart else None,
                         "unconfirmed_bytes": max(0, lsn(now)-lsn(confirmed)) if confirmed else None})
        return rows
    return None

def jvms():
    result = []
    for proc in pathlib.Path("/proc").iterdir():
        if not proc.name.isdigit():
            continue
        try:
            cmd = (proc / "cmdline").read_bytes().split(b"\0")
            role = ("flink" if b"com.dm8.cdc.app.DamengToStarRocksApp" in cmd else
                    "worker" if b"com.dm8.cdc.worker.DirectCaptureWorker" in cmd else None)
            if role is None:
                continue
            status = (proc / "status").read_text()
            rss = re.search(r"^VmRSS:\s+(\d+)", status, re.M)
            if not rss:
                continue
            heap = run(["jcmd", proc.name, "GC.heap_info"], 5)
            used = re.search(r"total\s+\d+K,\s+used\s+(\d+)K", heap or "")
            result.append({"role":role,"pid":int(proc.name),"rss_bytes":int(rss[1])*1024,
                           "heap_used_bytes":int(used[1])*1024 if used else None})
        except (OSError, ValueError):
            continue
    return result

def phases():
    if not PHASE.exists():
        return []
    with PHASE.open() as f:
        result = []
        for row in csv.reader(f):
            if len(row) != 4 or not all(row):
                continue
            t,p,n,s = row
            try:
                result.append(dict(ts=int(t), phase=p, events=int(n), seconds=float(s)))
            except ValueError:
                continue
        return result

def sample():
    while True:
        p = phases()
        if p:
            record = {"ts":int(time.time()*1000),"phase":p[-1]["phase"],"jvms":jvms(),
                      "wal":wal(),"disk_free_bytes":shutil.disk_usage(".").free}
            with SAMPLES.open("a") as f:
                f.write(json.dumps(record)+"\n")
            print("KINGBASE_PROGRESS "+json.dumps(record), flush=True)
        time.sleep(10)

def report():
    ps = phases()
    samples = [json.loads(x) for x in SAMPLES.read_text().splitlines()] if SAMPLES.exists() else []
    by_phase = {p["phase"]:p for p in ps}
    summary = {"rows":int(os.environ["CDC_E2E_BULK_ROWS"]), "requested_events_per_second":int(os.environ["CDC_KB_SOAK_RATE"]), "phases":by_phase,
               "checkpoint_interval_ms":int(os.environ.get("CDC_CHECKPOINT_INTERVAL_MS","10000")),
               "samples":len(samples), "minimum_disk_free_bytes":min((s["disk_free_bytes"] for s in samples),default=None)}
    errors = []
    for role in ("flink","worker"):
        group = [j for s in samples for j in s["jvms"] if j["role"]==role]
        heaps = [j["heap_used_bytes"] for j in group if j["heap_used_bytes"] is not None]
        summary[role] = {"rss_peak_bytes":max((j["rss_bytes"] for j in group),default=None),
                         "observed_heap_peak_bytes":max(heaps,default=None),"heap_samples":len(heaps),
                         "pids":sorted({j["pid"] for j in group})}
        if len(heaps)<2 or len(summary[role]["pids"])<2:
            errors.append("missing heap samples or recovered JVM for "+role)
    slots = [
        w for s in samples for w in (s["wal"] or []) if w["unconfirmed_bytes"] is not None]
    final = [w for s in samples if s["phase"]=="final_verified" for w in (s["wal"] or [])
             if w["active"] and w["unconfirmed_bytes"] is not None]
    summary["wal"] = {"observed_peak_retained_bytes":max((w["retained_bytes"] for w in slots if w["retained_bytes"] is not None),default=None),
                      "observed_peak_unconfirmed_bytes":max((w["unconfirmed_bytes"] for w in slots),default=None),
                      "final_unconfirmed_bytes":final[-1]["unconfirmed_bytes"] if final else None}
    if not final or final[-1]["unconfirmed_bytes"] > 64*1024*1024:
        errors.append("missing final active slot or unconfirmed WAL exceeds 64 MiB")
    for name in ("snapshot_verified","streaming_verified","soak_drain","soak_visible","soak_verified","recovery_verified","final_verified","done"):
        if name not in by_phase:
            errors.append("missing "+name)
    for name in ("snapshot_verified","streaming_verified","soak_drain","soak_visible","recovery_verified"):
        if name in by_phase and by_phase[name]["seconds"]>0:
            summary[name+"_events_per_second"] = by_phase[name]["events"]/by_phase[name]["seconds"]
    if by_phase.get("soak_drain",{}).get("seconds",0)<int(os.environ["CDC_KB_SOAK_SECONDS"]):
        errors.append("sustained write interval too short")
    if summary.get("soak_drain_events_per_second",0) < summary["requested_events_per_second"] * 0.90:
        errors.append("source did not generate at least 90% of requested event rate")
    if "soak_visible" in by_phase and "soak_drain" in by_phase:
        summary["catchup_seconds"] = by_phase["soak_visible"]["seconds"] - by_phase["soak_drain"]["seconds"]
    if "catchup_seconds" in summary:
        summary["sustained_rate_met"] = summary["catchup_seconds"] <= max(5, 0.05 * int(os.environ["CDC_KB_SOAK_SECONDS"]))
    summary["window_configuration"] = {key:os.environ.get(key) for key in
        ("CDC_KB_ACK_MAX_BATCHES","CDC_KB_ACK_MAX_RECORDS","CDC_KB_ACK_MAX_MIB","CDC_KB_RAW_JSON")}
    window_log = ROOT / "window.log"
    if window_log.exists():
        summary["window_samples"] = sum(line.startswith("KINGBASE_WINDOW ") for line in window_log.read_text().splitlines())
    if not summary.get("window_samples"):
        errors.append("missing window counters")
    if by_phase.get("snapshot_verified",{}).get("events") != summary["rows"]+3:
        errors.append("snapshot row count mismatch")
    summary["errors"]=errors
    (ROOT/"summary.json").write_text(json.dumps(summary,indent=2))
    print(json.dumps(summary,indent=2))
    if errors:
        raise SystemExit(1)

if __name__ == "__main__":
    {"sample":sample,"report":report}[sys.argv[1]]()
