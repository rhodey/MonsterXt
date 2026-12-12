#!/usr/bin/env python3
"""Build and benchmark three supervised MonsterXt members on this host.
On Linux, XT_IPC_POLL_US defaults to 60 for the benchmark. Set it to 0 to disable polling.
"""
import argparse
import asyncio
import json
import os
import platform
import subprocess
import sys
from pathlib import Path

CRATE = Path(__file__).resolve().parents[1]
MEMBERS = ("1", "2", "3")


def build():
    metadata = json.loads(subprocess.check_output(
        ["cargo", "metadata", "--locked", "--no-deps", "--format-version", "1"], cwd=CRATE))
    target = Path(metadata["target_directory"])
    examples = ("monsterxt-bench", "example2-procA", "example2-procB", "example2-apply")
    subprocess.run(["cargo", "build", "--locked", "--release",
                    *(arg for name in examples for arg in ("--example", name))], cwd=CRATE, check=True)
    return target / "release/examples/monsterxt-bench"


async def receive(process):
    line = await process.stdout.readline()
    if not line:
        raise RuntimeError(f"benchmark member {process.pid} exited before replying")
    return json.loads(line)


async def request(process, **message):
    process.stdin.write(json.dumps(message).encode() + b"\n")
    await process.stdin.drain()
    return await receive(process)


async def trial_once(binary, args, batch_size, window, pinned_leader=None):
    members = {}
    env = dict(os.environ, MONSTERXT_BASE_PORT=str(args.base_port))
    env.setdefault("MONSTERXT_APPEND_TIMEOUT", "1000")
    if args.no_clock:
        env["MONSTERXT_CLOCK"] = "0"
    else:
        env.pop("MONSTERXT_CLOCK", None)
    if sys.platform == "linux":
        env.setdefault("XT_IPC_POLL_US", "60")

    async def run():
        for node in MEMBERS:
            members[node] = await asyncio.create_subprocess_exec(
                binary, node, env=env, start_new_session=True, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE)
        ready = await asyncio.gather(*(receive(p) for p in members.values()))
        leader = ready[0]["leader"]
        if leader not in members or any(item != ready[0] for item in ready):
            raise RuntimeError(f"members disagree on leader or run: {ready}")
        if pinned_leader is not None and leader != pinned_leader:
            return None

        async def phase(seconds):
            result = await request(members[leader], type="phase", batch_size=batch_size,
                                   window=window, seconds=seconds)
            seq = result["last_cmd_seq"]
            replies = await asyncio.gather(*(request(p, type="verify", cmd_seq=seq)
                                             for p in members.values()))
            if any(reply != {"verified": seq} for reply in replies):
                raise RuntimeError("members did not confirm final SYNC")
            return result

        warmup = await phase(args.warmup)
        seconds = args.seconds or (30 if window == 1 else 20)
        measured = await phase(seconds)
        if sys.platform == "linux":
            measured["ipc_poll_us"] = int(env["XT_IPC_POLL_US"])
        return dict(batch_size=batch_size, window=window, clock=not args.no_clock, leader=leader, run=ready[0]["run"],
                    warmup_commands=warmup["commands"], seconds=seconds, **measured)

    try:
        result = await asyncio.wait_for(run(), timeout=args.warmup + (args.seconds or 30) + 60)
    except BaseException:
        # The runner owns the terminal. Let each Supervisor reap its workers.
        for p in members.values():
            if p.returncode is None:
                p.terminate()
        raise
    finally:
        for p in members.values():
            p.stdin.close()
        try:
            statuses = await asyncio.wait_for(asyncio.gather(*(p.wait() for p in members.values())), 10)
        except asyncio.TimeoutError:
            for p in members.values():
                if p.returncode is None:
                    p.kill()
            await asyncio.gather(*(p.wait() for p in members.values()))
            raise RuntimeError("benchmark member shutdown timed out")
    if any(statuses):
        raise RuntimeError(f"benchmark member exit statuses: {statuses}")
    return result


async def trial(binary, args, batch_size, window, pinned_leader=None, max_attempts=25):
    for attempt in range(1, max_attempts + 1):
        result = await trial_once(binary, args, batch_size, window, pinned_leader=pinned_leader)
        if result is not None:
            return result
    raise RuntimeError(
        f"batch={batch_size} window={window}: failed to elect pinned leader {pinned_leader} after {max_attempts} attempts"
    )


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-sizes", type=int, nargs="+", default=[1, 256, 512, 1024])
    parser.add_argument("--windows", type=int, nargs="+", default=[1, 16])
    parser.add_argument("--warmup", type=int, default=5, help="warmup seconds per trial")
    parser.add_argument("--seconds", type=int, help="measurement seconds (default: 30 at window 1, else 20)")
    parser.add_argument("--base-port", type=int, default=31400, help="first of three loopback TCP ports")
    parser.add_argument("--leader", choices=MEMBERS, help="pin elected leader across every trial (default: first trial's leader)")
    parser.add_argument("--no-clock", action="store_true", help="disable Gate run clock")
    parser.add_argument("--output", type=Path, help="write completed trial results as JSON")
    args = parser.parse_args()
    if (not 1 <= args.warmup <= 3600 or (args.seconds is not None and not 1 <= args.seconds <= 3600)
            or not 1 <= args.base_port <= 65533 or any(not 1 <= n <= 8192 for n in args.batch_sizes)
            or any(not 1 <= n <= 256 for n in args.windows)):
        parser.error("check durations (1–3600), batch sizes (1–8192), windows (1–256), and base port")
    binary = build()
    pinned_leader = args.leader
    report = dict(platform=platform.platform(), architecture=platform.machine(),
                  clock=not args.no_clock, leader=pinned_leader, warmup_seconds=args.warmup, trials=[])
    print(" batch  window    p50 ms    p95 ms    p99 ms       CMD/s", flush=True)
    for window in args.windows:
        for size in args.batch_sizes:
            row = await trial(binary, args, size, window, pinned_leader=pinned_leader)
            if pinned_leader is None:
                pinned_leader = row["leader"]
                report["leader"] = pinned_leader
                print(f"# pinned leader: {pinned_leader}", flush=True)
            assert row["leader"] == pinned_leader, (row["leader"], pinned_leader)
            report["trials"].append(row)
            print(f"{size:6} {window:7} {row['p50_ms']:9.3f} {row['p95_ms']:9.3f}"
                  f" {row['p99_ms']:9.3f} {row['commands_per_sec']:11,.0f}", flush=True)
            if args.output:
                args.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    asyncio.run(main())
