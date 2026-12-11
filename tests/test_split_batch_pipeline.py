"""End-to-end tests for split-batch staging, spike-proof calibration, resume, and rollover."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sys
import tempfile
import unittest

from lfp_tap_accum.http_api import create_http_server
from lfp_tap_accum.pipeline import CathodeAlignmentPipeline, generate_kiln_hopper_stream
from lfp_tap_accum.hopper_slice import HopperReading

if __package__ in (None, ""):
    sys.path.append(str(Path(__file__).resolve().parent))
    from test_api_cli import _http_json
else:
    from .test_api_cli import _http_json


def _spiked_stream(count: int) -> list[HopperReading]:
    rows = generate_kiln_hopper_stream(count=count, seed=777, inject_faults=False)
    # Overwrite a few nominal hoppers with oxygen spikes and ring drag inside physical bounds.
    for idx in (4, 10, 16):
        old = rows[idx]
        rows[idx] = HopperReading(
            old.kiln_id, old.hopper_id, old.sinter_ts_sec, old.seq_no,
            old.carbon_coat_ratio, old.kiln_rpm, 520.0, old.peak_temp_c,
            old.tap_density, old.sample_weight, old.is_padding, old.empty_hopper,
            old.recipe_version, old.shard_id,
        )
    return rows


class TestSplitBatchPipeline(unittest.TestCase):
    def test_split_report_matches_whole_batch_ledger_weight(self) -> None:
        rows = generate_kiln_hopper_stream(count=36, seed=303)

        whole_pipe = CathodeAlignmentPipeline(":memory:")
        split_pipe = CathodeAlignmentPipeline(":memory:")
        try:
            # Both pipelines run under the same calibration governance: the whole batch is staged
            # as a single shard, the split batch as three shards, then both finalized identically.
            whole_pipe.stage_hopper_shard("whole-batch", "shard-0", rows, "carb-v1", batch_span=12)
            whole_ref = whole_pipe.finalize_staged_batch("whole-batch", verify_parity=False)

            chunks = [rows[0:12], rows[12:24], rows[24:36]]
            for idx, chunk in enumerate(chunks):
                split_pipe.stage_hopper_shard("split-batch", f"shard-{idx}", chunk, "carb-v1", batch_span=12)
            finalized = split_pipe.finalize_staged_batch("split-batch", verify_parity=True)

            self.assertTrue(finalized.parity_report.all_equivalent)
            self.assertEqual(
                finalized.finalize.weight_sum, whole_ref.finalize.weight_sum
            )
            self.assertEqual(
                finalized.receipt.step_report.weight_sum,
                whole_ref.receipt.step_report.weight_sum,
            )
            self.assertEqual(
                finalized.receipt.step_report.key_digest,
                whole_ref.receipt.step_report.key_digest,
            )
            self.assertEqual(
                finalized.receipt.step_report.weights_after,
                whole_ref.receipt.step_report.weights_after,
            )
        finally:
            whole_pipe.close()
            split_pipe.close()

    def test_retry_finalize_and_stage_are_idempotent_no_double_entry(self) -> None:
        rows = generate_kiln_hopper_stream(count=20, seed=404)
        pipe = CathodeAlignmentPipeline(":memory:")
        try:
            r1 = pipe.stage_hopper_shard("b", "s0", rows[:10], "carb-v1")
            r1_retry = pipe.stage_hopper_shard("b", "s0", rows[:10], "carb-v1")
            self.assertFalse(r1.stage_receipt.duplicate)
            self.assertTrue(r1_retry.stage_receipt.duplicate)
            self.assertEqual(
                r1.stage_receipt.staged_weight_sum, r1_retry.stage_receipt.staged_weight_sum
            )
            pipe.stage_hopper_shard("b", "s1", rows[10:], "carb-v1")
            f1 = pipe.finalize_staged_batch("b")
            f2 = pipe.finalize_staged_batch("b")
            self.assertTrue(f2.receipt.duplicate)
            self.assertEqual(f1.receipt.revision, f2.receipt.revision)
            snap = pipe.ledger_snapshot()
            self.assertEqual(snap.committed_batches, 1)
        finally:
            pipe.close()

    def test_spikes_do_not_change_normal_hopper_calibration_or_training(self) -> None:
        from lfp_tap_accum.drift_calibration import normal_readings_only

        clean_pipe = CathodeAlignmentPipeline(":memory:")
        spiked_pipe = CathodeAlignmentPipeline(":memory:")
        try:
            spiked = _spiked_stream(30)
            clean = generate_kiln_hopper_stream(count=30, seed=777, inject_faults=False)
            spike_slots = {4, 10, 16}

            # 1) Calibration eligibility: spikes are adjudicated out of the nominal calibration set.
            nominal_keys = {r.canonical_key() for r in normal_readings_only(spiked)}
            for slot in spike_slots:
                self.assertNotIn(spiked[slot].canonical_key(), nominal_keys)

            # 2) The clean pipeline ingests exactly the surviving normal hoppers; both batches open
            #    under the same bootstrap calibration epoch/profile, so normal readings map identically.
            clean_minus_spike_slots = [r for r in clean if r.seq_no not in spike_slots]
            spiked_pipe.stage_hopper_shard("spk", "s0", spiked, "carb-v1")
            clean_pipe.stage_hopper_shard("cln", "s0", clean_minus_spike_slots, "carb-v1")
            spiked_fin = spiked_pipe.finalize_staged_batch("spk", verify_parity=False)
            clean_fin = clean_pipe.finalize_staged_batch("cln", verify_parity=False)

            # Spikes remain in training at the downweight factor: total weight = clean + 3 * 0.15.
            self.assertAlmostEqual(
                spiked_fin.finalize.weight_sum - clean_fin.finalize.weight_sum,
                3 * 0.15,
                places=12,
            )
            # Normal hoppers outnumber spiked ones and carry identical full weight in both runs.
            self.assertEqual(
                spiked_fin.finalize.active_count, clean_fin.finalize.active_count + 3
            )
            # Calibration epoch advanced identically for both (spikes never entered the fit).
            self.assertEqual(spiked_fin.calibration_epoch_after, clean_fin.calibration_epoch_after)
            spiked_cal = spiked_pipe.ledger.load_calibration_state("carb-v1")
            clean_cal = clean_pipe.ledger.load_calibration_state("carb-v1")
            for name in spiked_cal.active_profile.feature_order:
                self.assertEqual(
                    spiked_cal.active_profile.spec_for(name).center,
                    clean_cal.active_profile.spec_for(name).center,
                )
        finally:
            clean_pipe.close()
            spiked_pipe.close()

    def test_concurrent_split_reporting_serializes_to_single_consistent_commit(self) -> None:
        rows = generate_kiln_hopper_stream(count=32, seed=505)
        pipe = CathodeAlignmentPipeline(":memory:")
        try:
            chunks = [rows[i : i + 8] for i in range(0, 32, 8)]

            def _stage(pair):
                idx, chunk = pair
                return pipe.stage_hopper_shard("conc", f"shard-{idx}", chunk, "carb-v1")

            with ThreadPoolExecutor(max_workers=4) as pool:
                receipts = list(pool.map(_stage, enumerate(chunks)))
            self.assertTrue(all(not r.stage_receipt.duplicate for r in receipts))
            finalized = pipe.finalize_staged_batch("conc")

            ref_pipe = CathodeAlignmentPipeline(":memory:")
            try:
                ref_pipe.stage_hopper_shard("whole-ref", "shard-0", rows, "carb-v1", batch_span=8)
                whole = ref_pipe.finalize_staged_batch("whole-ref", verify_parity=False)
                self.assertEqual(
                    finalized.receipt.step_report.key_digest, whole.receipt.step_report.key_digest
                )
                self.assertEqual(finalized.finalize.weight_sum, whole.finalize.weight_sum)
            finally:
                ref_pipe.close()
        finally:
            pipe.close()

    def test_crash_resume_reproduces_continuous_ledger(self) -> None:
        rows = generate_kiln_hopper_stream(count=24, seed=606)
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "e2e.sqlite3"
            pipe = CathodeAlignmentPipeline(db_path)
            pipe.stage_hopper_shard("crash", "shard-0", rows[:12], "carb-v1")
            pipe.close()

            resumed = CathodeAlignmentPipeline(db_path)
            try:
                status = resumed.staging.get_batch_status("crash")
                assert status is not None
                self.assertEqual(status.state, "staging")
                resumed.stage_hopper_shard("crash", "shard-1", rows[12:], "carb-v1")
                finalized = resumed.finalize_staged_batch("crash")
                self.assertEqual(finalized.receipt.duplicate, False)

                ref = CathodeAlignmentPipeline(":memory:")
                try:
                    ref.stage_hopper_shard("ref", "shard-0", rows, "carb-v1", batch_span=12)
                    whole = ref.finalize_staged_batch("ref", verify_parity=False)
                    self.assertEqual(
                        finalized.receipt.step_report.key_digest,
                        whole.receipt.step_report.key_digest,
                    )
                    self.assertEqual(finalized.finalize.weight_sum, whole.finalize.weight_sum)
                finally:
                    ref.close()
            finally:
                resumed.close()


class TestStagedHttpApi(unittest.TestCase):
    def setUp(self) -> None:
        self.pipeline = CathodeAlignmentPipeline(":memory:")
        self.server = create_http_server("127.0.0.1", 0, self.pipeline)
        self.port = self.server.server_address[1]
        self.base = f"http://127.0.0.1:{self.port}"
        import threading

        self.thread = threading.Thread(
            target=self.server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
        )
        self.thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)
        self.pipeline.close()

    def test_stage_status_finalize_routes(self) -> None:
        rows = [r.to_dict() for r in generate_kiln_hopper_stream(count=16, seed=808)]
        code, body = _http_json(
            f"{self.base}/cathode/batches/stage",
            method="POST",
            payload={"batch_id": "http-stage", "shard_key": "s0", "readings": rows},
        )
        self.assertEqual(code, 200)
        self.assertFalse(body["stage_receipt"]["duplicate"])

        s_code, status = _http_json(
            f"{self.base}/cathode/batches/status?batch_id=http-stage"
        )
        self.assertEqual(s_code, 200)
        self.assertEqual(status["state"], "staging")

        f_code, finalized = _http_json(
            f"{self.base}/cathode/batches/finalize",
            method="POST",
            payload={"batch_id": "http-stage"},
        )
        self.assertEqual(f_code, 200)
        self.assertFalse(finalized["receipt"]["duplicate"])
        self.assertIn("calibration_decision", finalized)


if __name__ == "__main__":
    unittest.main()
