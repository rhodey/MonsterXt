#!/usr/bin/env python3
"""Exercise the real three-owner deployment on Linux/macOS, including cleanup."""
import argparse
import json
import os
from pathlib import Path
import random
import signal
import socket
import subprocess
import tempfile
import time

ROLES = ("procA", "procB", "apply")


def processes():
    result = {}
    for line in subprocess.check_output(["ps", "-axo", "pid=,ppid=,stat=,command="], text=True).splitlines():
        fields = line.strip().split(None, 3)
        if len(fields) == 4:
            result[int(fields[0])] = (int(fields[1]), fields[2], fields[3])
    return result


def free_ports():
    for _ in range(100):
        base = random.SystemRandom().randrange(20000, 55000)
        sockets = []
        try:
            for offset in range(3):
                sock = socket.socket()
                sockets.append(sock)
                sock.bind(("127.0.0.1", base + offset))
            return base
        except OSError:
            pass
        finally:
            for sock in sockets:
                sock.close()
    raise RuntimeError("no available cluster port range")


class Smoke:
    def __init__(self, binaries, artifacts, wasm):
        self.binaries, self.artifacts, self.wasm = binaries, artifacts, wasm
        self.parents, self.logs, self.owned = {}, {}, set()
        self.base = free_ports()

    def wait(self, description, predicate, timeout=30):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            result = predicate()
            if result:
                return result
            time.sleep(.02)
        raise TimeoutError(description)

    def start(self, node):
        log = open(self.artifacts / f"node{node}.log", "ab", buffering=0)
        self.logs[node] = log
        env = dict(os.environ, MONSTERXT_BASE_PORT=str(self.base), MONSTERXT_SMOKE="1", MONSTERXT_WASM=str(self.wasm))
        process = subprocess.Popen([str(self.binaries / "example2-entry"), node], env=env, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        self.parents[node] = process
        self.owned.add(process.pid)

    def children(self, node):
        result = {}
        for pid, (parent, _, command) in processes().items():
            if parent != self.parents[node].pid:
                continue
            for role in ROLES:
                if command.startswith(str(self.binaries / f"example2-{role}") + f" {role} {node} "):
                    result[role] = pid
                    self.owned.add(pid)
        return result

    def stable(self, node):
        last, since = {}, time.monotonic()
        def check():
            nonlocal last, since
            current = self.children(node)
            if current != last:
                last, since = current, time.monotonic()
            return current if len(current) == 3 and time.monotonic() - since > 1 else None
        return self.wait(f"node {node} has three stable owners", check)

    def progress(self):
        path = self.artifacts / "node1.log"
        return path.read_text(errors="replace").count("CMD ") if path.exists() else 0

    def synced(self, node):
        return (self.artifacts / f"node{node}.log").read_text(errors="replace").count("SYNC ")

    def resumed(self, before):
        self.wait("commands continue after fault", lambda: self.progress() >= before + 5)

    def replacement(self, node, old):
        def check():
            table = processes()
            alive = set(old.values()).intersection(table)
            current = self.children(node)
            replacement = set(current.values()).difference(old.values())
            assert not (alive and replacement), "replacement started before every old owner exited"
            return current if len(current) == 3 and not alive else None
        self.wait(f"node {node} replaces its owners", check)
        return self.stable(node)

    def run(self):
        for node in ("3", "2", "1"):
            self.start(node)
        self.wait("initial commands", lambda: self.progress() >= 5)
        for node in ("1", "2", "3"):
            self.stable(node)
            self.wait(f"node {node} applies SYNC", lambda: self.synced(node) >= 5)
        target_before = self.synced("2")
        old = self.children("2")
        before = self.progress()
        os.kill(old["apply"], signal.SIGKILL)
        self.replacement("2", old)
        self.resumed(before)
        self.wait("repaired node2 applies new SYNC", lambda: self.synced("2") >= target_before + 5)
        print("Apply exit: owners reaped, replacement repaired, commands continue", flush=True)
        target_before = self.synced("3")
        old = self.children("3")
        before = self.progress()
        os.kill(old["procB"], signal.SIGSTOP)
        self.replacement("3", old)
        self.resumed(before)
        self.wait("repaired node3 applies new SYNC", lambda: self.synced("3") >= target_before + 5)
        print("Proc hang: timeout reaped every owner and resumed", flush=True)
        old = self.children("2")
        self.parents["2"].kill()
        self.parents["2"].wait(timeout=5)
        self.wait("orphan owners exit after parent loss", lambda: not set(old.values()).intersection(processes()))
        self.logs["2"].close()
        before = self.progress()
        target_before = self.synced("2")
        self.start("2")
        self.stable("2")
        self.resumed(before)
        self.wait("restarted node2 applies new SYNC", lambda: self.synced("2") >= target_before + 5)
        print("Parent loss: lifelines stopped all old owners, fresh parent rejoined", flush=True)

    def close(self):
        for process in self.parents.values():
            if process.poll() is None:
                process.terminate()
        for process in self.parents.values():
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        for log in self.logs.values():
            log.close()
        self.wait("all tracked owners reaped", lambda: not self.owned.intersection(processes()), timeout=10)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--no-build", action="store_true")
    parser.add_argument("--artifacts", type=Path)
    options = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    os.chdir(root)
    wasm = root / "target/step.wasm"
    if not options.no_build:
        wasm.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run([str(root.parent / "wasm/build.sh"), str(wasm)], check=True)
        subprocess.run(["cargo", "build", "--locked", "--examples"], check=True)
    artifacts = options.artifacts or Path(tempfile.mkdtemp(prefix="mxt-smoke-"))
    artifacts.mkdir(parents=True, exist_ok=True)
    binaries = Path(os.environ.get("CARGO_TARGET_DIR", "target")).resolve() / "debug/examples"
    print(json.dumps({"artifacts": str(artifacts), "binaries": str(binaries)}), flush=True)
    smoke = Smoke(binaries, artifacts, wasm)
    try:
        smoke.run()
    finally:
        smoke.close()


if __name__ == "__main__":
    main()
