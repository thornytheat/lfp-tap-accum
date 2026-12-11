"""Unit tests for spike-proof calibration governance and system-decided epoch rollover."""

from __future__ import annotations

import math
import unittest

from lfp_tap_accum.drift_calibration import (
    CalibrationConfig,
    CalibrationGovernanceService,
    CalibrationGovernanceState,
    OnlineCalibrationAccumulator,
    normal_readings_only,
)
from lfp_tap_accum.hopper_slice import HopperReading
from lfp_tap_accum.kiln_sentinel import KilnSentinelConfig


def _reading(
    seq: int,
    *,
    carbon: float = 0.016,
    rpm: float = 2.4,
    oxygen: float = 100.0,
    temp: float = 750.0,
    density: float = 1.26,
    shard: str = "RCK-01",
) -> HopperReading:
    return HopperReading(
        kiln_id=shard,
        hopper_id=f"H-{seq:04d}",
        sinter_ts_sec=1733800000 + seq * 15,
        seq_no=seq,
        carbon_coat_ratio=carbon,
        kiln_rpm=rpm,
        oxygen_ppm=oxygen,
        peak_temp_c=temp,
        tap_density=density,
        shard_id=shard,
    )


def _nominal_stream(count: int, start: int = 0, temp_base: float = 750.0) -> list[HopperReading]:
    rows: list[HopperReading] = []
    for idx in range(start, start + count):
        rows.append(
            _reading(
                idx,
                carbon=0.016 + 0.001 * math.sin(idx * 0.3),
                rpm=2.4 + 0.05 * math.cos(idx * 0.2),
                oxygen=100.0 + 8.0 * math.sin(idx * 0.15),
                temp=temp_base + 4.0 * math.cos(idx * 0.11),
            )
        )
    return rows


def _spike_stream(count: int) -> list[HopperReading]:
    rows = _nominal_stream(count)
    # Inject oxygen spikes, ring drag and an out-of-bounds quarantine into otherwise nominal data.
    rows[5] = _reading(5, oxygen=520.0)
    rows[11] = _reading(11, rpm=0.5)
    rows[17] = _reading(17, temp=990.0)
    return rows


class TestNormalReadingSelection(unittest.TestCase):
    def test_spikes_and_quarantines_are_excluded_from_calibration_set(self) -> None:
        rows = _spike_stream(24)
        nominal = normal_readings_only(rows, KilnSentinelConfig())
        kept_keys = {r.seq_no for r in nominal}
        self.assertNotIn(5, kept_keys)
        self.assertNotIn(11, kept_keys)
        self.assertNotIn(17, kept_keys)
        self.assertEqual(len(nominal), 21)
        self.assertEqual([r.seq_no for r in nominal], sorted(kept_keys))

    def test_heavy_tail_is_excluded_so_extreme_region_does_not_pull_normal_center(self) -> None:
        rows = _nominal_stream(8)
        rows.append(_reading(99, carbon=0.030, oxygen=120.0, rpm=2.0, density=1.55))
        nominal = normal_readings_only(rows)
        self.assertEqual({r.seq_no for r in nominal}, {r.seq_no for r in rows[:8]})


class TestSpikeInvariance(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = CalibrationConfig(min_normal_samples=16, min_per_channel_samples=4, drift_epsilon=0.35)
        self.svc = CalibrationGovernanceService(self.cfg)

    def test_profile_fit_on_window_is_identical_with_and_without_spikes(self) -> None:
        clean = _nominal_stream(24)
        spiked = _spike_stream(24)
        spike_slots = {5, 11, 17}
        clean_without_spike_slots = [r for r in clean if r.seq_no not in spike_slots]
        clean_nominal = normal_readings_only(clean_without_spike_slots)
        spiked_nominal = normal_readings_only(spiked)
        self.assertEqual([r.canonical_key() for r in clean_nominal],
                         [r.canonical_key() for r in spiked_nominal])

        acc_clean = OnlineCalibrationAccumulator(window_capacity=600)
        acc_spiked = OnlineCalibrationAccumulator(window_capacity=600)
        acc_clean.observe(clean_nominal)
        prof_clean = acc_clean.fit_profile("carb-v1", 12.0)
        acc_spiked.observe(spiked_nominal)
        prof_spiked = acc_spiked.fit_profile("carb-v1", 12.0)

        for name in prof_clean.feature_order:
            a = prof_clean.spec_for(name)
            b = prof_spiked.spec_for(name)
            self.assertEqual(a.center, b.center, f"center drift for {name}")
            self.assertEqual(a.spread, b.spread, f"spread drift for {name}")
            self.assertEqual(a.valid_count, b.valid_count)

    def test_bootstrap_only_activates_after_enough_nominal_samples(self) -> None:
        state = self.svc.bootstrap_state("carb-v1")
        small_state, small_decision = self.svc.evaluate_completed_batch(state, _nominal_stream(8))
        self.assertFalse(small_state.bootstrap_ready)
        self.assertFalse(small_decision.switched)
        self.assertEqual(small_state.epoch, 0)

        ready_state, decision = self.svc.evaluate_completed_batch(small_state, _nominal_stream(40, start=8))
        self.assertTrue(ready_state.bootstrap_ready)
        self.assertTrue(decision.switched)
        self.assertEqual(decision.reason, "bootstrap_calibration_ready")
        self.assertEqual(ready_state.epoch, 1)

    def test_slow_drift_triggers_system_decided_epoch_rollover_at_batch_boundary(self) -> None:
        state = self.svc.bootstrap_state("carb-v1")
        state, _ = self.svc.evaluate_completed_batch(state, _nominal_stream(48))
        self.assertEqual(state.epoch, 1)
        active_center = state.active_profile.spec_for("peak_temp_c").center

        # New batches run with a persistent day/night temperature shift well beyond epsilon.
        drifted = _nominal_stream(48, start=48, temp_base=750.0 + 60.0)
        next_state, decision = self.svc.evaluate_completed_batch(state, drifted)
        self.assertTrue(decision.switched)
        self.assertEqual(decision.reason, "slow_drift_epoch_rollover")
        self.assertEqual(next_state.epoch, 2)
        self.assertNotEqual(active_center, next_state.active_profile.spec_for("peak_temp_c").center)

    def test_stable_stream_keeps_epoch_so_same_batch_weights_stay_comparable(self) -> None:
        state = self.svc.bootstrap_state("carb-v1")
        state, _ = self.svc.evaluate_completed_batch(state, _nominal_stream(48))
        epoch_after_bootstrap = state.epoch
        state, decision = self.svc.evaluate_completed_batch(state, _nominal_stream(48, start=48))
        self.assertFalse(decision.switched)
        self.assertEqual(decision.reason, "within_drift_tolerance")
        self.assertEqual(state.epoch, epoch_after_bootstrap)

    def test_snapshot_roundtrip_preserves_epoch_and_profile(self) -> None:
        state = self.svc.bootstrap_state("carb-v1")
        state, _ = self.svc.evaluate_completed_batch(state, _nominal_stream(48))
        restored = CalibrationGovernanceState.from_snapshot_dict(state.to_snapshot_dict())
        self.assertEqual(restored.epoch, state.epoch)
        self.assertEqual(restored.bootstrap_ready, True)
        self.assertEqual(restored.active_profile.spec_for("oxygen_ppm").center,
                         state.active_profile.spec_for("oxygen_ppm").center)
        self.assertEqual(restored.window_stats.total_seen, state.window_stats.total_seen)


class TestBoundedMemory(unittest.TestCase):
    def test_window_eviction_keeps_fixed_capacity_and_finite_stats(self) -> None:
        cap = 32
        acc = OnlineCalibrationAccumulator(window_capacity=cap)
        acc.observe(_nominal_stream(cap))
        stats_before = acc.snapshot()
        acc.observe(_nominal_stream(200, start=cap))
        stats_after = acc.snapshot()

        for stat in stats_after.channels:
            self.assertLessEqual(stat.valid_count, cap)
            self.assertTrue(math.isfinite(stat.min_observed) and math.isfinite(stat.max_observed))
        self.assertEqual(stats_after.total_seen, stats_before.total_seen + 200)
        profile = acc.fit_profile("carb-v1", 12.0)
        for name in profile.feature_order:
            self.assertTrue(math.isfinite(profile.spec_for(name).spread))


class TestSnapshotMergeParity(unittest.TestCase):
    def test_merged_shard_stats_equal_single_pass_observation(self) -> None:
        rows = _nominal_stream(40)
        left, right = rows[:17], rows[17:]

        single = OnlineCalibrationAccumulator(window_capacity=600)
        single.observe(rows)
        single_profile = single.fit_profile("carb-v1", 12.0)

        acc_left = OnlineCalibrationAccumulator(window_capacity=600)
        left_stats = acc_left.observe(left)
        merger = OnlineCalibrationAccumulator(window_capacity=600)
        merger.restore(left_stats)
        acc_right = OnlineCalibrationAccumulator(window_capacity=600)
        right_stats = acc_right.observe(right)
        merged_stats = merger.merge_snapshot(right_stats)
        merged_profile = merger.fit_profile("carb-v1", 12.0)

        self.assertEqual(merged_stats.total_seen, single.snapshot().total_seen)
        for name in single_profile.feature_order:
            a, b = single_profile.spec_for(name), merged_profile.spec_for(name)
            self.assertEqual(a.valid_count, b.valid_count)
            self.assertAlmostEqual(a.center, b.center, places=12)
            self.assertAlmostEqual(a.spread, b.spread, places=12)
            self.assertEqual(a.min_observed, b.min_observed)
            self.assertEqual(a.max_observed, b.max_observed)

    def test_merge_handles_zero_valued_extrema_without_short_circuit(self) -> None:
        zero_rows = [_reading(i, temp=750.0) for i in range(6)]
        for idx, row in enumerate(zero_rows):
            object.__setattr__(row, "peak_temp_c", 0.0 if idx % 2 == 0 else 760.0)
        acc = OnlineCalibrationAccumulator(window_capacity=64)
        stats = acc.observe(zero_rows)
        self.assertEqual(stats.stat_for("peak_temp_c").min_observed, 0.0)
        profile = acc.fit_profile("carb-v1", 12.0)
        self.assertEqual(profile.spec_for("peak_temp_c").min_observed, 0.0)


if __name__ == "__main__":
    unittest.main()
