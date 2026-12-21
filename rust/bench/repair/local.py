#!/usr/bin/env python3
"""Build and run MonsterXt online repair benchmarks on loopback TCP."""
import argparse
import asyncio
import json
import os
import platform
import subprocess
import sys
import tempfile
from pathlib import Path

CRATE = Path(__file__).resolve().parents[1]
MEMBERS = ("1", "2", "3")

DEFAULT_TRIALS = [
    # (name, ram_mib, mode, hz, ipc_poll_us, repair_timeout_ms)
    ("8m-idle", 8, "idle", 0, 60, 10_000),
    ("8m-active-100hz", 8, "active", 100, 60, 10_000),
    ("64m-idle", 64, "idle", 0, 60, 10_000),
    ("64m-active-100hz", 64, "active", 100, 60, 10_000),
    ("64m-idle-poll0", 64, "idle", 0, 0, 10_000),
    ("64m-active-100hz-poll0", 64, "active", 100, 0, 10_000),
    ("256m-idle", 256, "idle", 0, 60, 15_000),
    ("256m-active-30hz", 256, "active", 30, 60, 15_000),
]


def build():
    metadata = json.loads(subprocess.check_output(
        ["cargo", "metadata", "--locked", "--no-deps", "--format-version", "1"], cwd=CRATE))
    target = Path(metadata["target_directory"])
    subprocess.run(
        ["cargo", "build", "--locked", "--release", "--example", "monsterxt-repair-bench"],
        cwd=CRATE, check=True,
    )
    return target / "release/examples/monsterxt-repair-bench"


async def recv_json(proc):
    line = await proc.stdout.readline()
    if not line:
        raise RuntimeError(f"member {proc.pid} exited unexpectedly")
    return json.loads(line)


async def rpc(proc, **msg):
    proc.stdin.write(json.dumps(msg).encode() + b"\n")
    await proc.stdin.drain()
    return await recv_json(proc)


async def run_trial(binary, wasm_path, args, name, ram_mib, mode, hz, ipc_poll_us, repair_timeout_ms):
    members = {}
    env = dict(os.environ)
    env["MONSTERXT_BASE_PORT"] = str(args.base_port)
    env["MONSTERXT_REPAIR_TIMEOUT"] = str(repair_timeout_ms)
    if args.keep_target is not None:
        env["MONSTERXT_KEEP_TARGET"] = str(args.keep_target)
    if args.keep_trigger is not None:
        env["MONSTERXT_KEEP_TRIGGER"] = str(args.keep_trigger)
    if args.repair_pages is not None:
        env["MONSTERXT_REPAIR_PAGES"] = str(args.repair_pages)
    if sys.platform == "linux":
        env["XT_IPC_POLL_US"] = str(ipc_poll_us)

    async def execute():
        for node in MEMBERS:
            members[node] = await asyncio.create_subprocess_exec(
                binary, "member", node, str(wasm_path),
                env=env, start_new_session=True,
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            )
        ready = await asyncio.gather(*(recv_json(p) for p in members.values()))
        leader = ready[0]["leader"]
        run_id = ready[0]["run"]
        if leader not in members or any(r != ready[0] for r in ready):
            raise RuntimeError(f"members disagree on leader/run: {ready}")
        target = next(n for n in reversed(MEMBERS) if n != leader)
        donor_ids = [n for n in MEMBERS if n != target]

        # Pre-fill DB1 to realistic steady-state retention (~1,400 entries -> ~9.5-11.4 MiB).
        pre = await rpc(
            members[leader], type="prefill",
            batches=args.prefill_batches, batch_size=args.batch_size, cmd_bytes=args.cmd_bytes,
        )
        pre_seq = pre["last_cmd_seq"]
        await asyncio.gather(*(
            rpc(members[n], type="verify", cmd_seq=pre_seq, expected_run=run_id)
            for n in MEMBERS
        ))

        workload_stats = None
        if mode == "active":
            await rpc(
                members[leader], type="start_workload",
                hz=hz, batch_size=args.batch_size, cmd_bytes=args.cmd_bytes,
            )
            await asyncio.sleep(0.5)

        # Inject a real fatal Apply crash on the target follower.
        crash = await rpc(members[target], type="crash_apply")

        # Wait until restarted target completes online repair (and for active mode, catches up
        # to at least pre_seq + live SYNCs on the same unbroken run).
        repaired = await rpc(
            members[target], type="wait_repaired",
            min_seq=0 if mode == "idle" else pre_seq,
            expected_run=run_id, timeout_ms=repair_timeout_ms + 20_000,
        )

        if mode == "active":
            await asyncio.sleep(0.3)
            workload_stats = await rpc(members[leader], type="stop_workload")
            final_seq = workload_stats["last_cmd_seq"]
        else:
            # Submit one post-repair batch on the unbroken run to confirm full 3/3 consensus.
            post = await rpc(
                members[leader], type="prefill",
                batches=1, batch_size=args.batch_size, cmd_bytes=args.cmd_bytes,
            )
            final_seq = post["last_cmd_seq"]

        verifies = await asyncio.gather(*(
            rpc(members[n], type="verify", cmd_seq=final_seq, expected_run=run_id)
            for n in MEMBERS
        ))
        by_node = dict(zip(MEMBERS, verifies))
        peak_donor_rss = max(by_node[n]["peak_tree_rss_bytes"] for n in donor_ids)
        peak_target_rss = by_node[target]["peak_tree_rss_bytes"]

        return {
            "name": name,
            "ram_mib": ram_mib,
            "mode": mode,
            "hz": hz,
            "ipc_poll_us": ipc_poll_us,
            "repair_timeout_ms": repair_timeout_ms,
            "leader": leader,
            "target": target,
            "run": run_id,
            "prefill_batches": args.prefill_batches,
            "prefill_ms": pre["elapsed_ms"],
            "crash": crash,
            "repaired": repaired,
            "workload": workload_stats,
            "final_seq": final_seq,
            "peak_donor_rss_mib": peak_donor_rss / (1024 * 1024),
            "peak_target_rss_mib": peak_target_rss / (1024 * 1024),
        }

    try:
        return await asyncio.wait_for(execute(), timeout=repair_timeout_ms / 1000.0 + 90)
    except BaseException:
        for p in members.values():
            if p.returncode is None:
                p.terminate()
        raise
    finally:
        for p in members.values():
            if p.stdin:
                p.stdin.close()
        try:
            await asyncio.wait_for(asyncio.gather(*(p.wait() for p in members.values())), 10)
        except asyncio.TimeoutError:
            for p in members.values():
                if p.returncode is None:
                    p.kill()
            await asyncio.gather(*(p.wait() for p in members.values()))


async def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--trials", nargs="+", help="subset of trial names to run")
    p.add_argument("--repeats", type=int, default=3, help="repeats per trial (reports median)")
    p.add_argument("--prefill-batches", type=int, default=650,
                   help="prefill batches before fault (650 batches ~= 1,300 entries ~= 10 MiB DB1)")
    p.add_argument("--batch-size", type=int, default=100)
    p.add_argument("--cmd-bytes", type=int, default=128)
    p.add_argument("--base-port", type=int, default=31500)
    p.add_argument("--keep-target", type=int)
    p.add_argument("--keep-trigger", type=int)
    p.add_argument("--repair-pages", type=int)
    p.add_argument("--binary", type=Path, help="pre-built monsterxt-repair-bench binary")
    p.add_argument("--output", type=Path, help="write full JSON results")
    args = p.parse_args()

    binary = args.binary.resolve() if args.binary else build()
    selected = [t for t in DEFAULT_TRIALS if not args.trials or t[0] in args.trials]
    if not selected:
        p.error("no matching trials")

    report = {
        "platform": platform.platform(),
        "architecture": platform.machine(),
        "batch_size": args.batch_size,
        "cmd_bytes": args.cmd_bytes,
        "prefill_batches": args.prefill_batches,
        "repeats": args.repeats,
        "trials": [],
    }

    with tempfile.TemporaryDirectory(prefix="mxt-repair-wasm-") as tmpdir:
        wasm_paths = {}
        for _, ram_mib, *_ in selected:
            if ram_mib not in wasm_paths:
                wp = Path(tmpdir) / f"guest-{ram_mib}m.wasm"
                subprocess.run([str(binary), "write-wasm", str(ram_mib), str(wp)],
                               check=True, stdout=subprocess.DEVNULL)
                wasm_paths[ram_mib] = wp

        print(
            f"{'trial':24s} {'poll':>4s} {'total':>8s} {'spawn+cmp':>9s} {'pin':>7s} "
            f"{'db1':>7s} {'ram':>8s} {'inst':>7s} {'chunk_p50':>9s} {'donorRSS':>9s} {'workload':>22s}",
            flush=True,
        )
        for spec in selected:
            name, ram_mib, mode, hz, poll_us, repair_timeout_ms = spec
            runs = []
            for rep in range(args.repeats):
                res = await run_trial(
                    binary, wasm_paths[ram_mib], args,
                    name, ram_mib, mode, hz, poll_us, repair_timeout_ms,
                )
                runs.append(res)
            runs_sorted = sorted(runs, key=lambda r: r["repaired"]["telemetry"]["total_vuln_ms"])
            med = runs_sorted[len(runs_sorted) // 2]
            t = med["repaired"]["telemetry"]
            spawn_cmp = (t["kill_to_setup_ms"] or 0) + (t["setup_to_open_ms"] or 0)
            pin = (t["open_to_repair_req_ms"] or 0) + (t["req_to_status_ready_ms"] or 0)
            db1_ms = t["db1_dur_ms"] or 0
            ram_ms = t["ram_dur_ms"] or 0
            inst_ms = (t["ram_end_to_installed_req_ms"] or 0) + (t["installed_rtt_ms"] or 0)
            cp50 = t["ram_rtt"]["p50_ms"]
            w = med["workload"]
            w_str = (
                f"{w['commands_per_sec']:,.0f}/s fail={w['failed_batches']} p99={w['latency']['p99_ms']:.1f}ms"
                if w else "idle"
            )
            print(
                f"{name:24s} {poll_us:4d} {t['total_vuln_ms']:7.1f}ms {spawn_cmp:8.1f}ms "
                f"{pin:6.1f}ms {db1_ms:6.1f}ms {ram_ms:7.1f}ms {inst_ms:6.1f}ms "
                f"{cp50:8.2f}ms {med['peak_donor_rss_mib']:7.1f}MiB  {w_str}",
                flush=True,
            )
            report["trials"].append({"name": name, "median": med, "runs": runs})
            if args.output:
                args.output.parent.mkdir(parents=True, exist_ok=True)
                args.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    asyncio.run(main())
