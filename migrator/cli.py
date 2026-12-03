"""Command line entry point: ``python -m migrator {verify,compare,demo}``."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from .benchmark import DEFAULT_PROFILES, DEFAULT_SEEDS, print_console_table, run_matrix
from .config import RunConfig
from .engine import run_simulation
from .scenario import build_correctness_scenario, build_scenario


def cmd_verify(args: argparse.Namespace) -> int:
    print("== Correctness scenario: all fault types, both strategies ==")
    scenario = build_correctness_scenario()
    all_ok = True
    for strategy in ("pointwise", "barrier"):
        cfg = RunConfig(seed=2611, strategy_name=strategy)
        result = run_simulation(scenario, cfg)
        print(f"\n[{strategy}] completed={result.completed} "
              f"events={result.sim.events_processed} clock={result.sim.now}ms")
        for check in result.checks:
            mark = "PASS" if check.ok else "FAIL"
            print(f"  {mark}  {check.name}")
            if not check.ok:
                print(f"        {check.detail}")
                all_ok = False
        m = result.metrics.summary()
        print(
            f"  counters: persisted={m['segments_persisted']} interrupted={m['write_interrupted']} "
            f"swept={m['orphans_swept']} assigns={m['assignments']} retries={m['retries']} "
            f"timeouts={m['timeouts']} nacks={m['nacks']} corrupt={m['corrupt_transfers']} "
            f"dup_ingest={m['duplicate_ingest']} stale_fenced={m['stale_epoch_receipts']}"
        )
        print(
            f"  space: peak_temp={m['peak_temp_bytes']/1024:.1f} KiB "
            f"peak_footprint={m['peak_footprint_bytes']/1024:.1f} KiB; "
            f"time_to_free={m['time_to_free_ms']}ms "
            f"first_processed={m['first_processed_ms']}ms"
        )
        if not result.ok:
            all_ok = False

    print(f"\n== Seeded fault-profile sweep ({args.seeds} seeds x both strategies) ==")
    for seed in range(1, args.seeds + 1):
        sc = build_scenario("faulty", seed)
        for strategy in ("pointwise", "barrier"):
            result = run_simulation(sc, RunConfig(seed=seed, strategy_name=strategy))
            status = "PASS" if result.ok else "FAIL"
            print(f"  seed={seed:<2} {strategy:<10} {status} "
                  f"free={result.metrics.timings.get('time_to_free_ms')}ms "
                  f"stale={result.metrics.c['stale_epoch_receipts']} "
                  f"retry={result.metrics.c['retries']}")
            if not result.ok:
                all_ok = False
                for c in result.failed_checks():
                    print(f"    FAIL {c.name}: {c.detail}")

    print("\nVERIFY RESULT:", "ALL CHECKS PASSED" if all_ok else "FAILURES PRESENT")
    return 0 if all_ok else 1


def cmd_compare(args: argparse.Namespace) -> int:
    profiles = tuple(args.profiles) if args.profiles else DEFAULT_PROFILES
    seeds = tuple(range(1, args.seeds + 1))
    report = run_matrix(
        profiles=profiles,
        seeds=seeds,
        out_dir=args.out_dir,
    )
    print_console_table(report)
    return 0


def cmd_demo(args: argparse.Namespace) -> int:
    scenario = build_correctness_scenario()
    cfg = RunConfig(seed=2611, strategy_name=args.strategy, keep_dir=args.keep)
    result = run_simulation(scenario, cfg)
    print(result.trace.render(limit=args.trace_lines))
    print("\n== Checks ==")
    for check in result.checks:
        print(f"  {'PASS' if check.ok else 'FAIL'}  {check.name}  {check.detail if not check.ok else ''}")
    m = result.metrics.summary()
    print("\n== Summary ==")
    for key in (
        "peak_temp_bytes", "peak_footprint_bytes", "peak_source_occupancy_bytes",
        "peak_target_occupancy_bytes", "time_to_free_ms", "first_processed_ms",
        "last_processed_ms", "first_assign_ms", "sealed_at_ms",
    ):
        print(f"  {key} = {m.get(key)}")
    if result.workdir is not None and (args.keep or not cfg.cleanup):
        print(f"\nWorkdir kept at: {result.workdir}")
    print("\nDEMO:", "OK" if result.ok else "FAILED")
    return 0 if result.ok else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="migrator",
        description="Small-cluster batch job migrator: simulation, verification and strategy comparison.",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_verify = sub.add_parser("verify", help="run all fault-injection invariant checks")
    p_verify.add_argument("--seeds", type=int, default=6)
    p_verify.set_defaults(func=cmd_verify)

    p_compare = sub.add_parser("compare", help="run the pointwise vs barrier benchmark matrix")
    p_compare.add_argument("--seeds", type=int, default=DEFAULT_SEEDS[-1])
    p_compare.add_argument("--profiles", nargs="*", default=None,
                          help=f"profiles: {', '.join(DEFAULT_PROFILES)}")
    p_compare.add_argument("--out-dir", default="results")
    p_compare.set_defaults(func=cmd_compare)

    p_demo = sub.add_parser("demo", help="run the all-faults scenario with an event trace")
    p_demo.add_argument("--strategy", choices=("pointwise", "barrier"), default="pointwise")
    p_demo.add_argument("--trace-lines", type=int, default=120)
    p_demo.add_argument("--keep", action="store_true", help="keep the temporary work directory")
    p_demo.set_defaults(func=cmd_demo)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
