"""Tests for the migrator protocol, fault injection and strategy comparison.

Run with:  python3 -m unittest discover -s tests -v
"""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from migrator.config import RunConfig  # noqa: E402
from migrator.engine import run_simulation  # noqa: E402
from migrator.scenario import (  # noqa: E402
    build_correctness_scenario,
    build_scenario,
)
from migrator.store import SegmentStore  # noqa: E402


class StoreProtocolTests(unittest.TestCase):
    def test_interrupted_write_is_orphan_not_manifest(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = SegmentStore(Path(td) / "node", "source")
            path = store.begin_write("job:t0:seg0", attempt=1, size=1000)
            store.interrupt_write(path, planned_size=1000, prefix=b"x" * 400)
            # The partial file exists on disk ...
            self.assertTrue(path.exists())
            self.assertEqual(path.stat().st_size, 400)
            # ... but the manifest has no segment and accounting tracks orphan.
            self.assertEqual(store.manifest(), {})
            self.assertEqual(store.orphan_bytes, 400)

            count, freed = store.recover_orphans()
            self.assertEqual((count, freed), (1, 400))
            self.assertFalse(path.exists())
            self.assertEqual(store.orphan_bytes, 0)

            # A retry writes the full payload and publishes atomically.
            payload = b"record-bytes-" * 60
            path2 = store.begin_write("job:t0:seg0", attempt=2, size=len(payload))
            digest = store.complete_write(
                path2, "job:t0:seg0", payload, meta={"task_id": "t0"}
            )
            entry = store.get_entry("job:t0:seg0")
            self.assertIsNotNone(entry)
            self.assertEqual(entry["sha256"], digest)
            self.assertEqual(entry["size"], len(payload))
            self.assertTrue((store.seg_dir / "job:t0:seg0").exists())

            # Reclaim removes the published segment and rewrites the manifest.
            freed_bytes = store.reclaim_segment("job:t0:seg0", expected_sha=digest)
            self.assertEqual(freed_bytes, len(payload))
            self.assertEqual(store.manifest(), {})
            self.assertFalse((store.seg_dir / "job:t0:seg0").exists())

    def test_reclaim_fence_rejects_hash_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = SegmentStore(Path(td), "source")
            payload = b"abc" * 10
            path = store.begin_write("seg", 1, len(payload))
            store.complete_write(path, "seg", payload, meta={})
            with self.assertRaises(Exception):
                store.reclaim_segment("seg", expected_sha="deadbeef" * 8)


class CorrectnessScenarioTests(unittest.TestCase):
    def _run(self, strategy: str):
        scenario = build_correctness_scenario()
        result = run_simulation(scenario, RunConfig(seed=2611, strategy_name=strategy))
        return scenario, result

    def test_pointwise_all_invariants_and_faults(self) -> None:
        scenario, result = self._run("pointwise")
        failed = [f"{c.name}: {c.detail}" for c in result.failed_checks()]
        self.assertEqual(failed, [], msg="\n".join(failed))
        self.assertTrue(result.ok)
        m = result.metrics
        # Three interrupt events (one segment interrupted twice), all recovered.
        self.assertEqual(m.c["write_interrupted"], 3)
        self.assertGreaterEqual(m.c["orphans_swept"], 3)
        # One ack-loss timeout retry and one checksum-reject retry.
        self.assertGreaterEqual(m.c["timeouts"], 1)
        self.assertGreaterEqual(m.c["nacks"], 1)
        self.assertGreaterEqual(m.c["retries"], 2)
        self.assertEqual(m.c["corrupt_transfers"], 1)
        self.assertGreaterEqual(m.c["checksum_failures"], 1)
        # Duplicated transfer delivery is absorbed idempotently.
        self.assertGreaterEqual(
            m.c["duplicate_ingest"] + m.c["duplicate_transfer_data"], 1
        )
        # All three old-epoch receipts are fenced.
        self.assertEqual(m.c["stale_epoch_receipts"], len(scenario.stale_receipts))
        # Record-level exactly-once oracle.
        self.assertTrue(result.processor.account_complete())
        self.assertEqual(
            len(result.processor.record_counts), len(scenario.expected_records)
        )
        self.assertEqual(result.processor.duplicate_segment_calls, 0)
        # Every planned segment was assigned with its spec hash.
        self.assertEqual(
            {a["segment_id"] for a in result.controller.assign_log},
            set(scenario.segment_ids),
        )

    def test_barrier_all_invariants(self) -> None:
        _scenario, result = self._run("barrier")
        failed = [f"{c.name}: {c.detail}" for c in result.failed_checks()]
        self.assertEqual(failed, [], msg="\n".join(failed))
        self.assertTrue(result.ok)
        self.assertTrue(result.processor.account_complete())
        self.assertEqual(result.metrics.c["stale_epoch_receipts"], 3)

    def test_strategies_process_identical_record_set(self) -> None:
        rows = {}
        for strategy in ("pointwise", "barrier"):
            _sc, result = self._run(strategy)
            rows[strategy] = dict(result.processor.record_counts)
        self.assertEqual(rows["pointwise"], rows["barrier"])
        self.assertTrue(all(n == 1 for n in rows["pointwise"].values()))


class FaultySeedSweepTests(unittest.TestCase):
    def test_all_seeds_and_strategies_pass(self) -> None:
        for seed in range(1, 5):
            scenario = build_scenario("faulty", seed)
            for strategy in ("pointwise", "barrier"):
                with self.subTest(seed=seed, strategy=strategy):
                    result = run_simulation(
                        scenario, RunConfig(seed=seed, strategy_name=strategy)
                    )
                    failed = [f"{c.name}: {c.detail}" for c in result.failed_checks()]
                    self.assertEqual(failed, [], msg="\n".join(failed))
                    self.assertGreaterEqual(result.metrics.c["stale_epoch_receipts"], 3)


class StrategyComparisonTests(unittest.TestCase):
    def test_pointwise_pipelines_earlier_and_frees_sooner_on_bulk(self) -> None:
        scenario = build_scenario("bulk", 1)
        pw = run_simulation(scenario, RunConfig(seed=1, strategy_name="pointwise"))
        ba = run_simulation(scenario, RunConfig(seed=1, strategy_name="barrier"))
        self.assertTrue(pw.ok, msg=[c.detail for c in pw.failed_checks()])
        self.assertTrue(ba.ok, msg=[c.detail for c in ba.failed_checks()])
        pw_row = pw.summary_row()
        ba_row = ba.summary_row()
        # The post-seal migration phase is the clean strategy signal.
        self.assertLess(pw_row["migration_phase_ms"], ba_row["migration_phase_ms"])
        # Node-free time (drain -> RECLAIM_COMPLETE) is earlier for pointwise.
        self.assertLess(pw_row["time_to_free_ms"], ba_row["time_to_free_ms"])
        # Target starts continuation much earlier under pointwise takeover.
        self.assertLess(pw_row["first_processed_ms"], ba_row["first_processed_ms"])
        # Barrier accumulates the full batch on the source before moving.
        self.assertGreater(
            ba_row["peak_source_occupancy_bytes"],
            pw_row["peak_source_occupancy_bytes"],
        )

    def test_determinism_same_seed_same_result(self) -> None:
        sc1 = build_scenario("late", 7)
        sc2 = build_scenario("late", 7)
        r1 = run_simulation(sc1, RunConfig(seed=7, strategy_name="pointwise"))
        r2 = run_simulation(sc2, RunConfig(seed=7, strategy_name="pointwise"))
        self.assertEqual(
            r1.metrics.summary()["time_to_free_ms"],
            r2.metrics.summary()["time_to_free_ms"],
        )
        self.assertEqual(
            r1.metrics.summary()["peak_footprint_bytes"],
            r2.metrics.summary()["peak_footprint_bytes"],
        )


class MatrixSmokeTests(unittest.TestCase):
    def test_run_matrix_writes_artifacts(self) -> None:
        from migrator.benchmark import run_matrix
        from migrator.charts import parse_svg

        with tempfile.TemporaryDirectory() as td:
            report = run_matrix(
                profiles=("balanced",), seeds=(1,), out_dir=td
            )
            self.assertEqual(len(report["rows"]), 2)
            for row in report["rows"]:
                self.assertTrue(row["all_checks_passed"])
            self.assertTrue((Path(td) / "comparison.json").exists())
            self.assertTrue((Path(td) / "comparison.csv").exists())
            self.assertTrue((Path(td) / "REPORT.md").exists())
            svg_path = Path(td) / "comparison.svg"
            self.assertTrue(svg_path.exists())
            root = parse_svg(svg_path.read_text(encoding="utf-8"))
            self.assertTrue(root.tag.endswith("}svg"))
            markdown = (Path(td) / "REPORT.md").read_text(encoding="utf-8")
            self.assertIn("comparison.svg", markdown)
            self.assertIn("## 4. 结论", markdown)


class ChartRenderTests(unittest.TestCase):
    def test_svg_has_all_panels_tooltips_and_dark_palette(self) -> None:
        from migrator.benchmark import run_matrix
        from migrator.charts import render_svg_from_json

        with tempfile.TemporaryDirectory() as td:
            run_matrix(profiles=("balanced", "bulk"), seeds=(1,), out_dir=td)
            svg_text = (Path(td) / "comparison.svg").read_text(encoding="utf-8")
            # 3 panels * 2 profiles * 2 strategies = 12 per-bar hover titles.
            self.assertEqual(svg_text.count("<title>"), 12)
            self.assertIn("#2a78d6", svg_text)
            self.assertIn("#eb6834", svg_text)
            self.assertIn("#3987e5", svg_text)
            self.assertIn("#d95926", svg_text)
            self.assertIn("prefers-color-scheme: dark", svg_text)
            # Regenerating from JSON must work too.
            out2 = Path(td) / "again.svg"
            render_svg_from_json(Path(td) / "comparison.json", out2)
            self.assertTrue(out2.exists())


class CliEndToEndTests(unittest.TestCase):
    def test_verify_command_exits_zero(self) -> None:
        import subprocess

        repo = Path(__file__).resolve().parents[1]
        proc = subprocess.run(
            [sys.executable, "-m", "migrator", "verify", "--seeds", "1"],
            cwd=repo,
            capture_output=True,
            text=True,
            timeout=300,
        )
        self.assertEqual(
            proc.returncode, 0,
            msg=f"stdout:\n{proc.stdout[-3000:]}\nstderr:\n{proc.stderr[-3000:]}",
        )
        self.assertIn("ALL CHECKS PASSED", proc.stdout)


if __name__ == "__main__":
    unittest.main(verbosity=2)
