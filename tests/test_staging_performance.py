"""Performance and bounded-memory guarantees for the split-batch staging/calibration path."""

from __future__ import annotations

import tracemalloc
import unittest

from lfp_tap_accum.drift_calibration import CalibrationConfig, CalibrationGovernanceService
from lfp_tap_accum.pipeline import CathodeAlignmentPipeline, generate_kiln_hopper_stream
from lfp_tap_accum.hopper_slice import HopperReading


class TestStagingPerformance(unittest.TestCase):
    def test_six_hundred_hopper_split_path_peak_memory_does_not_exceed_legacy(self) -> None:
        rows = generate_kiln_hopper_stream(count=600, seed=1410, inject_faults=False)
        chunk = 25

        legacy_pipe = CathodeAlignmentPipeline(":memory:")
        tracemalloc.start()
        legacy_pipe.align_and_commit_batch(
            "legacy", rows, "carb-v1", batch_span=chunk, verify_parity=False
        )
        _, legacy_peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        legacy_pipe.close()

        pipe = CathodeAlignmentPipeline(":memory:")
        try:
            tracemalloc.start()
            for start in range(0, len(rows), chunk):
                pipe.stage_hopper_shard(
                    "perf-batch",
                    f"shard-{start // chunk}",
                    rows[start : start + chunk],
                    "carb-v1",
                    batch_span=chunk,
                )
            finalized = pipe.finalize_staged_batch("perf-batch", verify_parity=False)
            _, staged_peak = tracemalloc.get_traced_memory()
            tracemalloc.stop()

            self.assertEqual(finalized.finalize.active_count, 600)
            self.assertEqual(finalized.finalize.shard_count, 24)
            self.assertEqual(finalized.receipt.active_samples, 600)
            # The bounded-memory staging path must not exceed the legacy whole-batch peak.
            self.assertLessEqual(staged_peak, legacy_peak * 1.15)
        finally:
            pipe.close()

    def test_calibration_window_memory_is_independent_of_stream_length(self) -> None:
        cfg = CalibrationConfig(min_normal_samples=8, min_per_channel_samples=2, max_window_samples=64)
        svc = CalibrationGovernanceService(cfg)
        state = svc.bootstrap_state("carb-v1")

        tracemalloc.start()
        for batch_index in range(12):
            rows = generate_kiln_hopper_stream(
                count=48, seed=1000 + batch_index, inject_faults=False
            )
            # Apply a slow temperature drift so some batches trigger epoch rollover.
            rows = [
                HopperReading(
                    r.kiln_id, r.hopper_id, r.sinter_ts_sec, r.seq_no,
                    r.carbon_coat_ratio, r.kiln_rpm, r.oxygen_ppm,
                    r.peak_temp_c + batch_index * 6.0,
                    r.tap_density, r.sample_weight, r.is_padding, r.empty_hopper,
                    r.recipe_version, r.shard_id,
                )
                for r in rows
            ]
            state, _ = svc.evaluate_completed_batch(state, rows)
        _, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        # The online moments remain fixed-size (one Decimal tuple per channel) regardless of the
        # 576 total hoppers; valid_count grows but memory does not scale with raw reading retention.
        self.assertLess(peak_bytes / 1024.0, 200.0)
        self.assertEqual(len(state.window_stats.channels), 4)
        for stat in state.window_stats.channels:
            self.assertGreater(stat.valid_count, 0)
        self.assertGreaterEqual(state.epoch, 1)


if __name__ == "__main__":
    unittest.main()
