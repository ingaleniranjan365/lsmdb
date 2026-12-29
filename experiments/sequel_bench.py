"""Measurements for the LSM-DB sequel post: the 2023 code (as-judged) against the fixed code (main).

    python3 experiments/sequel_bench.py --out RUN_DIR

Python standard library only. Needs Java 17+ and network for Gradle the first time. For each version it builds the
Vert.x jar from a clean export of that commit, runs the server with its own data folder (-Duser.home), and measures:

1. Load: the first post's taxi-trip workload, about 323k out-of-order observations of 25k trips, from 16 clients.
   Every 0.25 s it records segment files, write-ahead log bytes, index bytes and the server's resident memory, so it
   can work out write and space amplification. At the end it reads every trip back and counts stale or missing ones.
2. Restart: SIGTERM, start again, time until it answers, read every trip back again.
3. Reads: a fresh server, 84,000 distinct keys written in flushes of about 7,000. After each flush, 300 sequential
   reads each of a key in the memtable, in the newest segment, in the oldest segment, and of a missing key. The
   scheduled merge (every minute, once there are more than 10 segments) folds them back to one.
4. Read throughput: 16 clients reading existing keys for 30 s, then missing keys for 30 s.
5. Memory (main only): 300k distinct keys, resident memory every 50k keys.

Writes RESULTS.md, results.json and the time series as CSV files in RUN_DIR.
"""
from __future__ import annotations

import argparse
import csv
import http.client
import json
import os
import random
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tarfile
import io
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
VERSIONS = {"as-judged": "1f92697", "main": "origin/main"}
JAR = "build/libs/com.lsmdb-vertx-fat.jar"
PORT = 18091


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def fail(msg: str) -> None:
    log(f"FAILED: {msg}")
    sys.exit(1)


def pct(xs, p):
    if not xs:
        return None
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(p * len(xs)))], 3)


# ---------- build and run ----------

def export(rev: str, dst: Path) -> None:
    shutil.rmtree(dst, ignore_errors=True)
    dst.mkdir(parents=True)
    data = subprocess.run(["git", "-C", str(REPO), "archive", rev], check=True, capture_output=True).stdout
    with tarfile.open(fileobj=io.BytesIO(data)) as t:
        t.extractall(dst)
    conf = dst / "conf" / "config.json"
    c = json.loads(conf.read_text())
    c["http"]["port"] = PORT
    conf.write_text(json.dumps(c, indent=2))


def build(dst: Path) -> Path:
    r = subprocess.run("chmod +x gradlew && ./gradlew -q shadowJar", shell=True, cwd=dst,
                       capture_output=True, text=True, timeout=1800)
    jar = dst / JAR
    if r.returncode != 0 or not jar.exists():
        fail(f"build failed in {dst}: {r.stdout[-2000:]} {r.stderr[-2000:]}")
    return jar


class Server:
    def __init__(self, src: Path, jar: Path, home: Path, logfile: Path):
        self.src, self.jar, self.home, self.logfile = src, jar, home, logfile
        self.proc = None

    def start(self) -> float:
        self.home.mkdir(parents=True, exist_ok=True)
        t0 = time.time()
        self.proc = subprocess.Popen(["java", f"-Duser.home={self.home}", "-Xmx768m", "-jar", str(self.jar)],
                                     cwd=self.src, stdout=self.logfile.open("a"), stderr=subprocess.STDOUT)
        while time.time() - t0 < 180:
            if self.proc.poll() is not None:
                fail(f"server exited during start, see {self.logfile}")
            try:
                c = http.client.HTTPConnection("127.0.0.1", PORT, timeout=2)
                c.request("GET", "/latest/element/__probe__")
                c.getresponse().read()
                return time.time() - t0
            except OSError:
                time.sleep(0.05)
        fail("server did not answer within 180 s")

    def stop(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(30)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()

    def rss_mb(self) -> float | None:
        if not self.proc or self.proc.poll() is not None:
            return None
        out = subprocess.run(["ps", "-o", "rss=", "-p", str(self.proc.pid)], capture_output=True, text=True).stdout
        return round(int(out.strip()) / 1024, 1) if out.strip() else None


def port_free() -> bool:
    s = socket.socket()
    try:
        s.bind(("127.0.0.1", PORT))
        return True
    except OSError:
        return False
    finally:
        s.close()


# ---------- client ----------

class Client:
    def __init__(self):
        self.c = http.client.HTTPConnection("127.0.0.1", PORT, timeout=30)

    def put(self, key: str, ts: str, body: bytes) -> int:
        try:
            self.c.request("PUT", f"/element/{key}/timestamp/{ts}", body=body,
                           headers={"Content-Type": "application/json"})
            r = self.c.getresponse()
            r.read()
            return r.status
        except (OSError, http.client.HTTPException):
            self.c.close()
            self.c = http.client.HTTPConnection("127.0.0.1", PORT, timeout=30)
            return -1

    def get(self, key: str) -> tuple[int, bytes]:
        try:
            self.c.request("GET", f"/latest/element/{key}")
            r = self.c.getresponse()
            return r.status, r.read()
        except (OSError, http.client.HTTPException):
            self.c.close()
            self.c = http.client.HTTPConnection("127.0.0.1", PORT, timeout=30)
            return -1, b""


T0 = datetime(2016, 3, 14, 17, 0, tzinfo=timezone.utc)


def observation(trip: int, seq: int, rng: random.Random) -> tuple[str, bytes]:
    ts = T0 + timedelta(seconds=trip * 7 + seq * 30)
    body = {"trip_id": f"trip{trip:06d}", "seq": seq, "vendor_id": 1 + trip % 2,
            "lat": round(40.70 + rng.random() * 0.12, 6), "lon": round(-74.02 + rng.random() * 0.1, 6),
            "passenger_count": 1 + trip % 4, "observed_at": ts.isoformat().replace("+00:00", "Z")}
    return ts.isoformat().replace("+00:00", "Z"), json.dumps(body).encode()


# ---------- disk sampling ----------

class DiskSampler(threading.Thread):
    """Polls the data folder: every file's largest size seen (so deleted files still count), plus the live totals."""

    def __init__(self, home: Path, server: Server, period: float = 0.25):
        super().__init__(daemon=True)
        self.data = home / "data"
        self.server, self.period = server, period
        self.max_size: dict[str, int] = {}
        self.samples: list[dict] = []
        self.stop_ev = threading.Event()
        self.t0 = time.time()
        self.acked = lambda: (0, 0, 0)

    def run(self):
        while not self.stop_ev.is_set():
            self.sample()
            self.stop_ev.wait(self.period)
        self.sample()

    def sample(self):
        seg_bytes = idx_bytes = wal_bytes = other = 0
        segs = 0
        if self.data.exists():
            for p in self.data.rglob("*"):
                try:
                    if not p.is_file():
                        continue
                    sz = p.stat().st_size
                except OSError:
                    continue
                k = str(p)
                if sz > self.max_size.get(k, -1):
                    self.max_size[k] = sz
                name = p.name
                rel = str(p.relative_to(self.data))
                if rel.startswith("wal"):
                    wal_bytes += sz
                elif name.endswith("index") or "index" in name:
                    idx_bytes += sz
                elif rel.startswith("segments"):
                    seg_bytes += sz
                    segs += 1
                else:
                    other += sz
        n, payload, live = self.acked()
        self.samples.append({"t": round(time.time() - self.t0, 2), "acked": n, "payload_bytes": payload,
                             "live_bytes": live, "segments": segs, "segment_bytes": seg_bytes,
                             "index_bytes": idx_bytes, "wal_bytes": wal_bytes, "other_bytes": other,
                             "disk_bytes": seg_bytes + idx_bytes + wal_bytes + other,
                             "rss_mb": self.server.rss_mb()})

    def written_bytes(self) -> dict:
        tot = {"wal": 0, "segments": 0, "index": 0, "other": 0}
        for k, sz in self.max_size.items():
            rel = str(Path(k).relative_to(self.data))
            name = Path(k).name
            if rel.startswith("wal"):
                tot["wal"] += sz
            elif "index" in name:
                tot["index"] += sz
            elif rel.startswith("segments"):
                tot["segments"] += sz
            else:
                tot["other"] += sz
        return tot


# ---------- experiments ----------

def load_test(server: Server, home: Path, trips: int, per_trip: int, workers: int, seed: int):
    rng = random.Random(seed)
    work = []
    for trip in range(trips):
        for seq in range(per_trip):
            ts, body = observation(trip, seq, rng)
            work.append((f"trip{trip:06d}", seq, ts, body))
    rng.shuffle(work)  # out of order, as in the first post
    newest: dict[str, tuple[int, int]] = {}  # key -> (seq, payload size) of the newest acknowledged write
    lock = threading.Lock()
    counters = {"acked": 0, "payload": 0, "errors": 0, "live": 0}
    sampler = DiskSampler(home, server)

    def acked():
        with lock:
            return counters["acked"], counters["payload"], counters["live"]

    sampler.acked = acked
    sampler.start()
    lat: list[float] = []
    idx = {"i": 0}

    def worker():
        c = Client()
        mine = []
        while True:
            with lock:
                i = idx["i"]
                if i >= len(work):
                    break
                idx["i"] = i + 1
            key, seq, ts, body = work[i]
            t = time.perf_counter()
            st = c.put(key, ts, body)
            mine.append((time.perf_counter() - t) * 1000)
            with lock:
                if st == 200:
                    counters["acked"] += 1
                    counters["payload"] += len(body)
                    old = newest.get(key)
                    if old is None or seq > old[0]:
                        counters["live"] += len(body) - (old[1] if old else 0)
                        newest[key] = (seq, len(body))
                else:
                    counters["errors"] += 1
        with lock:
            lat.extend(mine)

    t0 = time.time()
    ths = [threading.Thread(target=worker) for _ in range(workers)]
    [t.start() for t in ths]
    [t.join() for t in ths]
    elapsed = time.time() - t0
    time.sleep(70)  # one scheduled merge window after the last write
    sampler.stop_ev.set()
    sampler.join()
    return {"work": work, "newest": newest, "counters": counters, "elapsed": elapsed, "lat": lat,
            "sampler": sampler}


def check_all(newest: dict, workers: int = 16) -> dict:
    keys = list(newest)
    res = {"ok": 0, "stale": 0, "missing": 0}
    lock = threading.Lock()
    idx = {"i": 0}

    def w():
        c = Client()
        while True:
            with lock:
                i = idx["i"]
                if i >= len(keys):
                    return
                idx["i"] = i + 1
            k = keys[i]
            st, body = c.get(k)
            if st != 200 or not body or body == b"{}":
                r = "missing"
            else:
                try:
                    r = "ok" if json.loads(body).get("seq") == newest[k][0] else "stale"
                except ValueError:
                    r = "stale"
            with lock:
                res[r] += 1

    ths = [threading.Thread(target=w) for _ in range(workers)]
    [t.start() for t in ths]
    [t.join() for t in ths]
    return res


def count_segments(segdir: Path) -> int:
    if not segdir.exists():
        return 0
    return len([p for p in segdir.iterdir() if p.is_file() and "index" not in p.name])


def probe(c: Client, keys: list[str]) -> tuple[list[float], int]:
    ms, found = [], 0
    for key in keys:
        t = time.perf_counter()
        st, body = c.get(key)
        ms.append((time.perf_counter() - t) * 1000)
        if st == 200 and body and body != b"{}":
            found += 1
    return ms, found


def read_test(server: Server, home: Path, keys_total: int = 84000, batch: int = 7000, probes: int = 300):
    c = Client()
    rng = random.Random(7)
    written: list[str] = []
    rows = []
    segdir = home / "data" / "segments"
    flush_no = 0
    k = 0
    while k < keys_total:
        first = k
        for _ in range(batch):
            key = f"key{k:07d}"
            ts, body = observation(k, 0, rng)
            if c.put(key, ts, body) == 200:
                written.append(key)
            k += 1
        flush_no += 1
        time.sleep(2.0)  # let the flush finish
        segs = count_segments(segdir)
        groups = {
            "newest flush": [f"key{rng.randrange(first, k):07d}" for _ in range(probes)],
            "oldest flush": [f"key{rng.randrange(0, batch):07d}" for _ in range(probes)],
            "missing key": [f"nokey{rng.randrange(10**9):010d}" for _ in range(probes)],
        }
        for g, ks in groups.items():
            ms, found = probe(c, ks)
            rows.append({"after_keys": k, "segments": segs, "group": g, "found": found, "p50_ms": pct(ms, .5),
                         "p95_ms": pct(ms, .95), "p99_ms": pct(ms, .99), "mean_ms": round(statistics.mean(ms), 3)})
        log(f"  reads after {k} keys, {segs} segment files: " +
            ", ".join(f"{r['group']} p50 {r['p50_ms']} ms" for r in rows[-3:]))
    # wait for the scheduled merge, then measure once more
    time.sleep(75)
    segs = count_segments(segdir)
    for g, ks in {"newest flush": [f"key{rng.randrange(k - batch, k):07d}" for _ in range(probes)],
                  "oldest flush": [f"key{rng.randrange(0, batch):07d}" for _ in range(probes)],
                  "missing key": [f"nokey{rng.randrange(10**9):010d}" for _ in range(probes)]}.items():
        ms, found = probe(c, ks)
        rows.append({"after_keys": k, "segments": segs, "group": g + " (after merge)", "found": found,
                     "p50_ms": pct(ms, .5),
                     "p95_ms": pct(ms, .95), "p99_ms": pct(ms, .99), "mean_ms": round(statistics.mean(ms), 3)})
    return rows, written


def read_throughput(keys: list[str], seconds: int = 30, workers: int = 16) -> dict:
    out = {}
    for label, pick in (("existing keys", lambda r: keys[r.randrange(len(keys))]),
                        ("missing keys", lambda r: f"nokey{r.randrange(10**9):010d}")):
        counts = []
        lats: list[float] = []
        lock = threading.Lock()
        stop = time.time() + seconds

        def w(i):
            r = random.Random(i)
            c = Client()
            n = 0
            mine = []
            while time.time() < stop:
                t = time.perf_counter()
                c.get(pick(r))
                mine.append((time.perf_counter() - t) * 1000)
                n += 1
            with lock:
                counts.append(n)
                lats.extend(mine)

        ths = [threading.Thread(target=w, args=(i,)) for i in range(workers)]
        [t.start() for t in ths]
        [t.join() for t in ths]
        out[label] = {"reads_per_s": round(sum(counts) / seconds), "p50_ms": pct(lats, .5),
                      "p95_ms": pct(lats, .95), "p99_ms": pct(lats, .99)}
        log(f"  read throughput, {label}: {out[label]}")
    return out


def memory_test(server: Server, total: int = 300000, step: int = 50000, workers: int = 16) -> list[dict]:
    rows = []
    rng = random.Random(11)
    k = {"i": 0}
    lock = threading.Lock()

    def w(limit):
        c = Client()
        while True:
            with lock:
                i = k["i"]
                if i >= limit:
                    return
                k["i"] = i + 1
            ts, body = observation(i, 0, rng)
            c.put(f"mkey{i:07d}", ts, body)

    for limit in range(step, total + 1, step):
        ths = [threading.Thread(target=w, args=(limit,)) for _ in range(workers)]
        [t.start() for t in ths]
        [t.join() for t in ths]
        time.sleep(3)
        rows.append({"keys": limit, "rss_mb": server.rss_mb()})
        log(f"  memory after {limit} keys: {rows[-1]['rss_mb']} MB")
    return rows


def write_csv(path: Path, rows: list[dict]):
    if not rows:
        return
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--trips", type=int, default=25000)
    ap.add_argument("--per-trip", type=int, default=13)
    ap.add_argument("--workers", type=int, default=16)
    ap.add_argument("--quick", action="store_true", help="small sizes, to check the pipeline")
    a = ap.parse_args()
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    if a.quick:
        a.trips, a.per_trip = 1500, 6
    if shutil.which("java") is None:
        fail("java is not installed")
    if not port_free():
        fail(f"port {PORT} is busy")
    subprocess.run(["git", "-C", str(REPO), "fetch", "-q", "origin"], check=False)
    work = Path(os.environ.get("SEQUEL_WORK", str(Path.home() / "lsmdb-sequel-work")))
    work.mkdir(parents=True, exist_ok=True)
    results = {"machine": os.uname().machine, "started": time.strftime("%Y-%m-%d %H:%M"), "versions": {}}

    for name, rev in VERSIONS.items():
        log(f"== {name} ({rev})")
        src = work / name
        export(rev, src)
        jar = build(src)
        home = work / f"{name}-home"
        shutil.rmtree(home, ignore_errors=True)
        server = Server(src, jar, home, out / f"{name}-server.log")
        r = {"commit": subprocess.run(["git", "-C", str(REPO), "rev-parse", "--short", rev], capture_output=True,
                                      text=True).stdout.strip()}
        # 1. load
        r["startup_s"] = round(server.start(), 2)
        log(f"  load: {a.trips} trips x {a.per_trip} observations, shuffled, {a.workers} clients")
        L = load_test(server, home, a.trips, a.per_trip, a.workers, seed=42)
        s = L["sampler"]
        write_csv(out / f"{name}-load-samples.csv", s.samples)
        wb = s.written_bytes()
        c = L["counters"]
        last = s.samples[-1]
        r["load"] = {
            "writes_sent": len(L["work"]), "acked": c["acked"], "errors": c["errors"],
            "seconds": round(L["elapsed"], 1), "writes_per_s": round(c["acked"] / L["elapsed"]),
            "write_p50_ms": pct(L["lat"], .5), "write_p95_ms": pct(L["lat"], .95), "write_p99_ms": pct(L["lat"], .99),
            "payload_bytes": c["payload"], "live_bytes": c["live"],
            "bytes_written": wb, "write_amplification": round(sum(wb.values()) / max(1, c["payload"]), 2),
            "disk_bytes_end": last["disk_bytes"],
            "space_amplification_end": round(last["disk_bytes"] / max(1, c["live"]), 2),
            "peak_disk_bytes": max(x["disk_bytes"] for x in s.samples),
            "peak_rss_mb": max((x["rss_mb"] or 0) for x in s.samples),
            "max_segments": max(x["segments"] for x in s.samples),
        }
        log(f"  load done: {r['load']}")
        r["after_load"] = check_all(L["newest"])
        log(f"  read-back after load: {r['after_load']}")
        # 2. restart
        server.stop()
        r["restart_s"] = round(server.start(), 2)
        r["after_restart"] = check_all(L["newest"])
        log(f"  restart {r['restart_s']} s, read-back: {r['after_restart']}")
        server.stop()
        # 3. reads on a fresh server
        shutil.rmtree(home, ignore_errors=True)
        server.start()
        log("  reads vs segments")
        rows, written = read_test(server, home)
        write_csv(out / f"{name}-reads.csv", rows)
        r["reads"] = rows
        # 4. read throughput
        r["read_throughput"] = read_throughput(written)
        server.stop()
        # 5. memory (main only)
        if name == "main":
            shutil.rmtree(home, ignore_errors=True)
            server.start()
            mem = memory_test(server, total=60000 if a.quick else 300000, step=20000 if a.quick else 50000)
            write_csv(out / "main-memory.csv", mem)
            r["memory"] = mem
            server.stop()
        shutil.rmtree(home, ignore_errors=True)
        results["versions"][name] = r
        (out / "results.json").write_text(json.dumps(results, indent=2, default=str))

    lines = [f"# LSM-DB sequel measurements ({results['started']}, {results['machine']})", ""]
    for name, r in results["versions"].items():
        L = r["load"]
        lines += [f"## {name} ({r['commit']})", "",
                  f"- load: {L['acked']:,} of {L['writes_sent']:,} writes acknowledged in {L['seconds']} s "
                  f"({L['writes_per_s']}/s), write p50/p95/p99 {L['write_p50_ms']}/{L['write_p95_ms']}/{L['write_p99_ms']} ms",
                  f"- bytes written {L['bytes_written']} for {L['payload_bytes']:,} payload bytes: write amplification "
                  f"{L['write_amplification']}",
                  f"- disk at end {L['disk_bytes_end']:,} for {L['live_bytes']:,} live bytes: space amplification "
                  f"{L['space_amplification_end']}; peak disk {L['peak_disk_bytes']:,}; peak RSS {L['peak_rss_mb']} MB; "
                  f"max segments {L['max_segments']}",
                  f"- read-back after load: {r['after_load']}; restart {r['restart_s']} s; after restart: {r['after_restart']}",
                  f"- read throughput: {r['read_throughput']}", ""]
        lines += ["| after keys | segments | group | found of 300 | p50 ms | p95 ms | p99 ms |", "|---|---|---|---|---|---|---|"]
        lines += [f"| {x['after_keys']} | {x['segments']} | {x['group']} | {x['found']} | {x['p50_ms']} | {x['p95_ms']} | {x['p99_ms']} |"
                  for x in r["reads"]]
        if "memory" in r:
            lines += ["", "| distinct keys | RSS MB |", "|---|---|"] + [f"| {m['keys']} | {m['rss_mb']} |" for m in r["memory"]]
        lines.append("")
    (out / "RESULTS.md").write_text("\n".join(lines))
    log(f"done: {out / 'RESULTS.md'}")


if __name__ == "__main__":
    main()
