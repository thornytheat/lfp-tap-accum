"""Unit tests for durable split-batch staging, idempotent retries, crash resume, and parity."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import tempfile
import unittest

from lfp_tap_accum.batch_staging import BatchStagingService, StagingConflictError
from lfp_tap_accum.carbon_rescale import fit_scaling_profile, transform_reading
from lfp_tap_accum.hopper_slice import HopperReading
from lfp_tap_accum.kiln_sentinel import KilnSentinelService
from lfp_tap_accum.rotary_combine import RotaryCombineService, reduce_weighted_samples


def _reading(seq: int, shard: str = "RCK-01", oxygen: float = 100.0) -> HopperReading:
    return HopperReading(
        kiln_id=shard,
        hopper_id=f"H-{shard}-{seq:04d}",
        sinter_ts_sec=1733800000 + seq * 15,
        seq_no=seq,
        carbon_coat_ratio=0.016 + 0.0008 * (seq % 7),
        kiln_rpm=2.4 + 0.05 * (seq % 5),
        oxygen_ppm=oxygen,
        peak_temp_c=750.0 + (seq % 4),
        tap_density=1.25 + 0.002 * (seq % 9),
        shard_id=shard,
    )


def _weighted(rows: list[HopperReading]):
    profile = fit_scaling_profile(rows)
    scaled = [transform_reading(r, profile) for r in rows]
    weighted, _ = KilnSentinelService().screen_batch(rows, scaled)
    return weighted


class TestBatchStaging(unittest.TestCase):
    def setUp(self) -> None:
        self.combine = RotaryCombineService(feature_dim=4)
        self.rows = [_reading(i, shard=("RCK-01" if i % 2 == 0 else "RCK-02")) for i in range(24)]
        self.weighted = _weighted(self.rows)

    def _acc(self, samples, shard_id: str):
        return reduce_weighted_samples(samples, feature_dim=4, shard_id=shard_id)

    def test_split_staging_equals_whole_batch_reduction(self) -> None:
        staging = BatchStagingService(":memory:")
        try:
            chunks = [self.weighted[0:8], self.weighted[8:16], self.weighted[16:24]]
            for idx, chunk in enumerate(chunks):
                receipt = staging.stage_shard(
                    "B-SPLIT", f"shard-{idx}", self._acc(chunk, f"shard-{idx}"),
                    "carb-v1", "multi-kiln", calibration_epoch=1,
                )
                self.assertFalse(receipt.duplicate)
            finalized = staging.finalize_batch("B-SPLIT")
            whole = self._acc(self.weighted, "whole")

            self.assertEqual(finalized.weight_sum, float(whole.weight_sum))
            self.assertEqual(finalized.active_count, whole.active_count)
            self.assertEqual(finalized.key_digest, whole.key_digest)
            # Anchors may differ across groupings; derived floating-point moments match to FP noise.
            merged_summary = self.combine.summarize(finalized.accumulator)
            whole_summary = self.combine.summarize(whole)
            self.assertEqual(merged_summary.weight_sum, whole_summary.weight_sum)
            self.assertEqual(merged_summary.key_digest, whole_summary.key_digest)
            for a, b in zip(merged_summary.mean_x, whole_summary.mean_x):
                self.assertAlmostEqual(a, b, places=12)
            self.assertAlmostEqual(merged_summary.mean_y, whole_summary.mean_y, places=12)
            self.assertAlmostEqual(merged_summary.var_y, whole_summary.var_y, places=12)
        finally:
            staging.close()

    def test_retry_same_shard_is_idempotent_and_never_double_counts(self) -> None:
        staging = BatchStagingService(":memory:")
        try:
            acc = self._acc(self.weighted[:6], "shard-0")
            first = staging.stage_shard("B-RET", "shard-0", acc, "carb-v1", "multi-kiln", 1)
            second = staging.stage_shard("B-RET", "shard-0", acc, "carb-v1", "multi-kiln", 1)
            self.assertFalse(first.duplicate)
            self.assertTrue(second.duplicate)
            self.assertEqual(first.staged_weight_sum, second.staged_weight_sum)
            self.assertEqual(second.distinct_shard_count, 1)

            finalized = staging.finalize_batch("B-RET")
            self.assertEqual(finalized.weight_sum, float(acc.weight_sum))
            self.assertEqual(finalized.active_count, acc.active_count)
        finally:
            staging.close()

    def test_identity_mismatch_is_rejected_without_partial_write(self) -> None:
        staging = BatchStagingService(":memory:")
        try:
            staging.stage_shard(
                "B-LOCK", "shard-0", self._acc(self.weighted[:4], "s0"), "carb-v1", "multi-kiln", 1
            )
            with self.assertRaises(StagingConflictError):
                staging.stage_shard(
                    "B-LOCK", "shard-1", self._acc(self.weighted[4:8], "s1"),
                    "carb-v2", "multi-kiln", 1,
                )
            with self.assertRaises(StagingConflictError):
                staging.stage_shard(
                    "B-LOCK", "shard-2", self._acc(self.weighted[4:8], "s2"),
                    "carb-v1", "multi-kiln", 3,
                )
            status = staging.get_batch_status("B-LOCK")
            assert status is not None
            self.assertEqual(status.distinct_shard_count, 1)
            self.assertEqual(status.recipe_version, "carb-v1")
        finally:
            staging.close()

    def test_concurrent_shard_staging_serializes_and_matches_whole_batch(self) -> None:
        staging = BatchStagingService(":memory:")
        try:
            chunks = [self.weighted[i : i + 4] for i in range(0, 24, 4)]

            def _stage(pair: tuple[int, list]):
                idx, chunk = pair
                return staging.stage_shard(
                    "B-CONC", f"shard-{idx}", self._acc(chunk, f"shard-{idx}"),
                    "carb-v1", "multi-kiln", 1,
                )

            with ThreadPoolExecutor(max_workers=6) as pool:
                receipts = list(pool.map(_stage, enumerate(chunks)))
            self.assertTrue(all(not r.duplicate for r in receipts))
            finalized = staging.finalize_batch("B-CONC")
            whole = self._acc(self.weighted, "whole")
            self.assertEqual(finalized.key_digest, whole.key_digest)
            self.assertEqual(finalized.weight_sum, float(whole.weight_sum))
        finally:
            staging.close()

    def test_crash_resume_remerges_durable_staging_rows_identically(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "staging.sqlite3"
            staging = BatchStagingService(db_path)
            chunks = [self.weighted[0:8], self.weighted[8:16], self.weighted[16:24]]
            for idx, chunk in enumerate(chunks):
                staging.stage_shard(
                    "B-CRASH", f"shard-{idx}", self._acc(chunk, f"shard-{idx}"),
                    "carb-v1", "multi-kiln", 1,
                )
            staging.close()

            resumed = BatchStagingService(db_path)
            try:
                self.assertEqual(resumed.journal_mode(), "wal")
                status = resumed.get_batch_status("B-CRASH")
                assert status is not None
                self.assertEqual(status.state, "staging")
                self.assertEqual(status.distinct_shard_count, 3)
                finalized = resumed.finalize_batch("B-CRASH")
                whole = self._acc(self.weighted, "whole")
                self.assertEqual(finalized.key_digest, whole.key_digest)
                self.assertEqual(finalized.weight_sum, float(whole.weight_sum))
                self.assertEqual(finalized.state, "finalized")
            finally:
                resumed.close()

    def test_finalize_is_idempotent_and_delete_clears_staging(self) -> None:
        staging = BatchStagingService(":memory:")
        try:
            staging.stage_shard(
                "B-DONE", "shard-0", self._acc(self.weighted[:5], "s0"), "carb-v1", "multi-kiln", 1
            )
            first = staging.finalize_batch("B-DONE")
            second = staging.finalize_batch("B-DONE")
            self.assertEqual(first.key_digest, second.key_digest)
            self.assertEqual(second.state, "finalized")
            with self.assertRaises(StagingConflictError):
                staging.stage_shard(
                    "B-DONE", "shard-9", self._acc(self.weighted[5:9], "s9"),
                    "carb-v1", "multi-kiln", 1,
                )
            self.assertTrue(staging.delete_batch("B-DONE"))
            self.assertIsNone(staging.get_batch_status("B-DONE"))
        finally:
            staging.close()


if __name__ == "__main__":
    unittest.main()
