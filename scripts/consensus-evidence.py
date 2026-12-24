#!/usr/bin/env python3
"""Role 2 evidence: run a fresh five-node cluster and measure a leader crash.

Run from any directory with Python 3.10+ and Java 21:
    python scripts/consensus-evidence.py
Build the current project with mvn clean package first, and stop any existing
cluster. No repository logs, data, scripts or Java files are changed.
"""
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
import re
import shutil
import socket
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
NODE_JAR = ROOT / "node" / "target" / "node.jar"
CLIENT_JAR = ROOT / "client" / "target" / "client.jar"
NODES = {f"node{i}": 9000 + i for i in range(1, 6)}
PEERS = ",".join(f"localhost:{port}" for port in NODES.values())
ELECTED = re.compile(r"^(\S+) (node[1-5]) CONSENSUS became LEADER term=(\d+)\b")
ORDER = re.compile(
    r"ORDER CHECK entries=(\d+) lamportErrors=(\d+) "
    r"wallClockRegressions=(\d+) missingTimestamps=(\d+)"
)


def utc():
    return datetime.now(timezone.utc)


def timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def log_lines(run_dir, node):
    path = run_dir / "logs" / f"{node}.log"
    return path.read_text(encoding="utf-8", errors="replace").splitlines() if path.exists() else []


def elections(run_dir):
    result = []
    for node in NODES:
        for line in log_lines(run_dir, node):
            match = ELECTED.match(line)
            if match:
                at, elected_node, term = match.groups()
                result.append((timestamp(at), elected_node, int(term), line))
    return sorted(result)


def wait_for(description, predicate, timeout=45):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(0.15)
    raise RuntimeError(f"Timed out waiting for {description}.")


def client(run_dir, node, *args):
    # Keep JVM/network diagnostics available without cluttering screenshot output.
    with (run_dir / "console" / "client-stderr.txt").open("ab") as diagnostics:
        completed = subprocess.run(
            ["java", "-jar", str(CLIENT_JAR), "--target", f"localhost:{NODES[node]}", *args],
            cwd=run_dir, stdout=subprocess.PIPE, stderr=diagnostics,
            encoding="utf-8", errors="replace", timeout=40,
        )
    print(completed.stdout.strip(), flush=True)
    if completed.returncode != 0:
        raise RuntimeError(f"Client command failed: {' '.join(args)}")
    return completed.stdout


def require(output, pattern, message):
    if not re.search(pattern, output):
        raise RuntimeError(message)


def check_ports():
    # Existing client retries use ports 9001-9005. Never kill existing nodes.
    for port in NODES.values():
        for host, family in (("127.0.0.1", socket.AF_INET), ("::1", socket.AF_INET6)):
            try:
                sock = socket.socket(family, socket.SOCK_STREAM)
            except OSError:
                if family == socket.AF_INET6:
                    continue
                raise
            with sock:
                sock.settimeout(0.5)
                try:
                    if sock.connect_ex((host, port)) == 0:
                        raise RuntimeError(f"Port {port} is in use. Stop the existing cluster first.")
                except OSError:
                    if family != socket.AF_INET6:
                        raise


def run_experiment(run_dir, processes):
    def initial_election():
        if any(p.poll() is not None for p in processes.values()):
            raise RuntimeError("A node exited during startup; see console logs.")
        events = elections(run_dir)
        if not events:
            return None
        event = max(events, key=lambda item: (item[2], item[0]))
        _, node, term, _ = event
        committed = any(
            re.search(rf"CONSENSUS leader no-op committed index=\d+ term={term}\b", line)
            for line in log_lines(run_dir, node)
        )
        return event if committed else None

    print("\n=== 1. CLEAN START: five nodes, majority = 3 ===", flush=True)
    for node, port in NODES.items():
        with (run_dir / "console" / f"{node}.txt").open("wb") as output:
            processes[node] = subprocess.Popen(
                ["java", "-jar", str(NODE_JAR), "--id", node, "--port", str(port), "--peers", PEERS],
                cwd=run_dir, stdout=output, stderr=subprocess.STDOUT,
            )
    _, old_leader, old_term, old_line = wait_for("initial committed leader", initial_election)
    print(old_line, flush=True)
    status = client(run_dir, old_leader, "status")
    require(status, rf"role = LEADER term = {old_term}\b", "Initial leader changed before the test.")
    require(client(run_dir, old_leader, "put", "consensus_before", "100"),
            r"status = OK\b", "Pre-crash write did not succeed.")
    require(client(run_dir, old_leader, "get", "consensus_before"),
            r"status = OK\s+found = true\s+value = 100\b", "Pre-crash read failed.")

    print("\n=== 2. MEASURED LEADER ELECTION ===", flush=True)
    status = client(run_dir, old_leader, "status")
    require(status, rf"role = LEADER term = {old_term}\b", "Leader changed before the crash.")
    previous = set(elections(run_dir))
    processes[old_leader].kill()
    killed_at = utc()  # Capture UTC immediately after issuing the process kill.
    processes[old_leader].wait(timeout=10)
    print(f"Killed leader: {old_leader} (term {old_term})", flush=True)
    print(f"Kill UTC:      {killed_at.isoformat()}", flush=True)

    def replacement():
        return next((event for event in elections(run_dir)
                     if event not in previous and event[0] >= killed_at
                     and event[1] != old_leader and event[2] > old_term), None)

    new_at, new_leader, new_term, new_line = wait_for("a new leader", replacement)
    print(f"Election log:  {new_line}", flush=True)
    print(f"New leader:    {new_leader} (term {new_term})", flush=True)
    print(f"Election UTC:  {new_at.isoformat()}", flush=True)
    print(f"Election time: {(new_at - killed_at).total_seconds():.3f} s", flush=True)
    require(client(run_dir, new_leader, "get", "consensus_before"),
            r"status = OK\s+found = true\s+value = 100\b", "Committed value did not survive failover.")
    require(client(run_dir, new_leader, "put", "consensus_after", "200"),
            r"status = OK\b", "Post-crash write did not succeed.")
    require(client(run_dir, new_leader, "get", "consensus_after"),
            r"status = OK\s+found = true\s+value = 200\b", "Post-crash read failed.")

    print("\n=== 3. CLEAN-START ORDERING CHECK ===", flush=True)
    print("Waiting for the scheduled ORDER CHECK on all four surviving nodes...", flush=True)

    def clean_checks():
        result = {}
        for node, process in processes.items():
            if process.poll() is not None:
                continue
            matches = [(line, ORDER.search(line)) for line in log_lines(run_dir, node)]
            valid = [(line, m) for line, m in matches if m and int(m.group(1)) >= 4]
            if valid:
                result[node] = valid[-1]
        return result if len(result) == 4 else None

    checks = wait_for("nonempty ordering reports on surviving nodes", clean_checks, timeout=80)
    for node, (line, _) in sorted(checks.items()):
        print(line, flush=True)
    if any(int(match.group(2)) or int(match.group(4)) for _, match in checks.values()):
        raise RuntimeError("Ordering check did not pass. Do not report zero errors.")

    print("\n=== 4. LEADER UNIQUENESS PER OBSERVED TERM ===", flush=True)
    by_term = defaultdict(set)
    for _, node, term, line in elections(run_dir):
        print(line, flush=True)
        by_term[term].add(node)
    for term, leaders in sorted(by_term.items()):
        print(f"Term {term}: {len(leaders)} distinct leader(s): {', '.join(sorted(leaders))}", flush=True)
    if old_term not in by_term or new_term not in by_term or any(len(v) != 1 for v in by_term.values()):
        raise RuntimeError("Expected one distinct leader per elected term; evidence failed.")
    print("PASS: exactly one distinct leader per term with an observed election in this run.", flush=True)
    print("PASS: clean-start Lamport errors = 0 on the four surviving nodes checked.", flush=True)
    print("PASS: committed data survived the leader crash; new writes succeeded.", flush=True)


def main():
    if not shutil.which("java") or not NODE_JAR.is_file() or not CLIENT_JAR.is_file():
        raise RuntimeError("Java and built node/client JARs required. Run mvn clean package first.")
    check_ports()
    run_dir = Path(tempfile.mkdtemp(prefix="kvguard-consensus-")).resolve()
    (run_dir / "console").mkdir()
    print(f"Evidence folder: {run_dir}", flush=True)
    processes = {}
    try:
        run_experiment(run_dir, processes)
    finally:
        for process in processes.values():
            if process.poll() is None:
                process.terminate()
        for process in processes.values():
            try:
                process.wait(timeout=8)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        print(f"Only this test's nodes were stopped. Logs retained in {run_dir}", flush=True)


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, OSError, subprocess.TimeoutExpired) as error:
        raise SystemExit(f"FAIL: {error}") from None
