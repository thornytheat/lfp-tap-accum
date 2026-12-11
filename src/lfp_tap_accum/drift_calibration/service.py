"""Bounded online calibration statistics and system-decided epoch rollover service."""

from __future__ import annotations

from collections import deque
from dataclasses import replace
from decimal import Decimal, localcontext
import math
from typing import Sequence

from ..carbon_rescale.contracts import FeatureScaleSpec, ScalingProfile
from ..carbon_rescale.service import HIGH_PREC_DIGITS
from ..hopper_slice.contracts import FEATURE_KEYS, HopperReading
from ..kiln_sentinel.contracts import KilnSentinelConfig
from ..kiln_sentinel.service import MISSING_SENTINELS
from .contracts import (
    CalibrationConfig,
    CalibrationDecision,
    CalibrationGovernanceState,
    ChannelStat,
    OnlineCalibrationStats,
    normal_readings_only,
)

_DEC_ZERO = Decimal(0)


def _is_missing(value: float | None, sentinels: frozenset[float]) -> bool:
    return value is None or not math.isfinite(value) or value in sentinels


def _empty_channel(name: str) -> ChannelStat:
    return ChannelStat(name, _DEC_ZERO, 0, 0, _DEC_ZERO, _DEC_ZERO, 0.0, 0.0)


def _update_channel(stat: ChannelStat, value: float) -> ChannelStat:
    """Fold one finite observation into anchored online moments without precision loss."""
    dec_value = Decimal.from_float(float(value))
    if stat.valid_count == 0:
        return ChannelStat(
            stat.feature_name, dec_value, 1, stat.missing_count,
            _DEC_ZERO, _DEC_ZERO, float(value), float(value),
        )
    delta = dec_value - stat.anchor
    return ChannelStat(
        stat.feature_name,
        stat.anchor,
        stat.valid_count + 1,
        stat.missing_count,
        stat.shifted_sum + delta,
        stat.shifted_sq_sum + delta * delta,
        min(stat.min_observed, float(value)),
        max(stat.max_observed, float(value)),
    )


def _remove_shifted(stat: ChannelStat, shifted_value: Decimal) -> ChannelStat:
    """Remove a previously folded observation represented relative to the current anchor."""
    count = stat.valid_count - 1
    delta = shifted_value - stat.anchor
    return ChannelStat(
        stat.feature_name,
        stat.anchor,
        count,
        stat.missing_count,
        stat.shifted_sum - delta,
        stat.shifted_sq_sum - delta * delta,
        stat.min_observed,
        stat.max_observed,
    )


def _reanchor(stat: ChannelStat) -> ChannelStat:
    """Recompute a clean anchor and exact extrema when the window needs rebuilding."""
    if stat.valid_count <= 1:
        if stat.valid_count == 0:
            return _empty_channel(stat.feature_name)
        only = stat.anchor + stat.shifted_sum
        return ChannelStat(stat.feature_name, only, 1, stat.missing_count, _DEC_ZERO, _DEC_ZERO,
                           float(only), float(only))
    with localcontext() as ctx:
        ctx.prec = HIGH_PREC_DIGITS
        new_anchor = stat.anchor + (stat.shifted_sum / Decimal(stat.valid_count))
        shift = stat.anchor - new_anchor
        new_sq = stat.shifted_sq_sum + Decimal(2) * shift * stat.shifted_sum + Decimal(stat.valid_count) * shift * shift
        new_sum = stat.shifted_sum + Decimal(stat.valid_count) * shift
    return replace(stat, anchor=new_anchor, shifted_sum=new_sum, shifted_sq_sum=max(_DEC_ZERO, new_sq))


def channel_to_scale_spec(stat: ChannelStat, clip_sigma: float) -> FeatureScaleSpec:
    """Materialize a FeatureScaleSpec from bounded online moments using the anchored std formula."""
    if stat.valid_count == 0:
        return FeatureScaleSpec(stat.feature_name, 0.0, 1.0, 0, stat.missing_count, True, 0.0, 0.0)
    with localcontext() as ctx:
        ctx.prec = HIGH_PREC_DIGITS
        count = Decimal(stat.valid_count)
        mean_dec = stat.anchor + (stat.shifted_sum / count)
        variance = max(_DEC_ZERO, (stat.shifted_sq_sum / count) - ((stat.shifted_sum / count) ** 2))
        std_dec = variance.sqrt()
        center, spread = float(mean_dec), float(std_dec)
    if stat.valid_count == 1 or not math.isfinite(spread) or spread == 0.0:
        return FeatureScaleSpec(stat.feature_name, center, 1.0, stat.valid_count,
                                stat.missing_count, True, stat.min_observed, stat.max_observed)
    return FeatureScaleSpec(stat.feature_name, center, spread, stat.valid_count,
                            stat.missing_count, False, stat.min_observed, stat.max_observed)


class OnlineCalibrationAccumulator:
    """Fixed-capacity, bounded-memory online calibration window over nominal hopper readings.

    Per-channel ring buffers hold at most ``window_capacity`` Decimal observations, so peak memory
    is O(dim * capacity) and independent of total stream length.
    """

    def __init__(
        self,
        feature_order: Sequence[str] = FEATURE_KEYS,
        window_capacity: int = 600,
        sentinels: frozenset[float] = MISSING_SENTINELS,
    ) -> None:
        self._feature_order = tuple(feature_order)
        self._capacity = int(window_capacity)
        self._sentinels = frozenset(sentinels)
        self._total_seen = 0
        self._stats: dict[str, ChannelStat] = {name: _empty_channel(name) for name in self._feature_order}
        self._buffers: dict[str, deque[Decimal]] = {
            name: deque(maxlen=self._capacity) for name in self._feature_order
        }

    @property
    def total_seen(self) -> int:
        return self._total_seen

    def observe(self, readings: Sequence[HopperReading]) -> OnlineCalibrationStats:
        """Fold a batch of nominal readings, evicting the oldest observation past capacity."""
        for reading in readings:
            self._total_seen += 1
            for name in self._feature_order:
                raw = getattr(reading, name)
                stat = self._stats[name]
                if _is_missing(raw, self._sentinels):
                    self._stats[name] = replace(stat, missing_count=stat.missing_count + 1)
                    continue
                dec_value = Decimal.from_float(float(raw))
                buffer = self._buffers[name]
                if len(buffer) >= self._capacity:
                    evicted_shift = buffer.popleft()
                    stat = _remove_shifted(stat, stat.anchor + evicted_shift)
                buffer.append(dec_value - self._stats[name].anchor)
                self._stats[name] = _update_channel(stat, float(raw))
        return self.snapshot()

    def snapshot(self) -> OnlineCalibrationStats:
        channels = tuple(self._stats[name] for name in self._feature_order)
        return OnlineCalibrationStats(self._feature_order, self._total_seen, channels, self._capacity)

    def restore(self, stats: OnlineCalibrationStats) -> None:
        """Rebuild accumulator anchors from a persisted snapshot.

        Pre-restore observations remain represented in the aggregate moments but cannot be
        individually evicted; the bounded window starts tracking individual values from here.
        """
        self._feature_order = stats.feature_order
        self._capacity = stats.window_capacity
        self._total_seen = stats.total_seen
        self._stats = {stat.feature_name: _reanchor(stat) for stat in stats.channels}
        self._buffers = {name: deque(maxlen=self._capacity) for name in self._feature_order}

    def merge_snapshot(self, incoming: OnlineCalibrationStats) -> OnlineCalibrationStats:
        """Associatively fold another bounded online-stats snapshot into this accumulator.

        Per-channel moments are combined using exact anchored parallel-axis addition, so shard
        statistics merged in any order produce the same window state. Capacity eviction applies to
        the locally tracked ring buffer only; the incoming aggregate moments are always honored.
        """
        for incoming_stat in incoming.channels:
            name = incoming_stat.feature_name
            if name not in self._stats:
                continue
            local = self._stats[name]
            if incoming_stat.valid_count == 0:
                merged = replace(
                    local,
                    missing_count=local.missing_count + incoming_stat.missing_count,
                )
            elif local.valid_count == 0:
                merged = ChannelStat(
                    name,
                    incoming_stat.anchor,
                    incoming_stat.valid_count,
                    local.missing_count + incoming_stat.missing_count,
                    incoming_stat.shifted_sum,
                    incoming_stat.shifted_sq_sum,
                    incoming_stat.min_observed,
                    incoming_stat.max_observed,
                )
            else:
                with localcontext() as ctx:
                    ctx.prec = HIGH_PREC_DIGITS
                    if local.valid_count == 0:
                        new_anchor = incoming_stat.anchor
                    elif incoming_stat.anchor < local.anchor:
                        new_anchor = incoming_stat.anchor
                    else:
                        new_anchor = local.anchor
                    n_local = Decimal(local.valid_count)
                    n_in = Decimal(incoming_stat.valid_count)
                    d_local = local.anchor - new_anchor
                    d_in = incoming_stat.anchor - new_anchor
                    mean_local = local.anchor + (local.shifted_sum / n_local)
                    mean_in = incoming_stat.anchor + (incoming_stat.shifted_sum / n_in)
                    var_local = max(
                        _DEC_ZERO,
                        (local.shifted_sq_sum / n_local) - ((local.shifted_sum / n_local) ** 2),
                    )
                    var_in = max(
                        _DEC_ZERO,
                        (incoming_stat.shifted_sq_sum / n_in)
                        - ((incoming_stat.shifted_sum / n_in) ** 2),
                    )
                    n_total = n_local + n_in
                    merged_sum = n_local * (mean_local - new_anchor) + n_in * (mean_in - new_anchor)
                    merged_sq = (
                        n_local * (var_local + (mean_local - new_anchor) ** 2)
                        + n_in * (var_in + (mean_in - new_anchor) ** 2)
                    )
                merged = ChannelStat(
                    name,
                    new_anchor,
                    int(n_total),
                    local.missing_count + incoming_stat.missing_count,
                    merged_sum,
                    max(_DEC_ZERO, merged_sq),
                    min(local.min_observed, incoming_stat.min_observed),
                    max(local.max_observed, incoming_stat.max_observed),
                )
            self._stats[name] = merged
        self._total_seen += incoming.total_seen
        return self.snapshot()

    def fit_profile(self, recipe_version: str, clip_sigma: float) -> ScalingProfile:
        specs = {
            name: channel_to_scale_spec(self._stats[name], clip_sigma) for name in self._feature_order
        }
        nominal_seen = max((stat.valid_count for stat in self._stats.values()), default=0)
        return ScalingProfile(recipe_version, self._feature_order, specs, nominal_seen, clip_sigma)


class CalibrationGovernanceService:
    """Decides calibration epoch switches deterministically at completed-batch boundaries."""

    def __init__(
        self,
        config: CalibrationConfig | None = None,
        sentinel_config: KilnSentinelConfig | None = None,
        sentinels: frozenset[float] = MISSING_SENTINELS,
    ) -> None:
        self._config = config or CalibrationConfig()
        self._sentinel_config = sentinel_config or KilnSentinelConfig()
        self._sentinels = frozenset(sentinels)

    @property
    def config(self) -> CalibrationConfig:
        return self._config

    def bootstrap_state(self, recipe_version: str = "carb-v1") -> CalibrationGovernanceState:
        profile = ScalingProfile(
            recipe_version,
            FEATURE_KEYS,
            {
                name: FeatureScaleSpec(name, 0.0, 1.0, 0, 0, True, 0.0, 0.0)
                for name in FEATURE_KEYS
            },
            0,
            self._config.clip_sigma,
        )
        stats = OnlineCalibrationStats.empty(FEATURE_KEYS, self._config.max_window_samples)
        return CalibrationGovernanceState(recipe_version, 0, profile, False, stats, 0, 0, None)

    def _accumulator_from_state(self, state: CalibrationGovernanceState) -> OnlineCalibrationAccumulator:
        acc = OnlineCalibrationAccumulator(
            state.window_stats.feature_order, self._config.max_window_samples, self._sentinels
        )
        acc.restore(state.window_stats)
        return acc

    def evaluate_completed_batch(
        self,
        state: CalibrationGovernanceState,
        readings: Sequence[HopperReading],
    ) -> tuple[CalibrationGovernanceState, CalibrationDecision]:
        """Fold nominal readings, then decide whether the *next* epoch starts after this batch.

        The batch itself is always transformed upstream with ``state.active_profile`` (the profile
        active when the batch opened). The newly fitted candidate only becomes active for batches
        opened afterwards, guaranteeing intra-batch weight comparability.
        """

        nominal = normal_readings_only(readings, self._sentinel_config)
        accumulator = self._accumulator_from_state(state)
        window_stats = accumulator.observe(nominal)
        candidate = accumulator.fit_profile(state.recipe_version, self._config.clip_sigma)
        active = state.active_profile

        enough_total = window_stats.total_seen >= self._config.min_normal_samples
        enough_per_channel = all(
            window_stats.stat_for(name).valid_count >= self._config.min_per_channel_samples
            for name in window_stats.feature_order
        )
        ready = enough_total and enough_per_channel

        if not state.bootstrap_ready and ready:
            decision = CalibrationDecision(
                switched=True,
                reason="bootstrap_calibration_ready",
                previous_epoch=state.epoch,
                new_epoch=state.epoch + 1,
                max_drift_ratio=0.0,
                drifted_channels=(),
                candidate_profile=candidate,
                retained_profile=active,
            )
            new_state = CalibrationGovernanceState(
                state.recipe_version, state.epoch + 1, candidate, True,
                window_stats, state.batches_observed + 1, state.switches + 1, decision,
            )
            return new_state, decision

        if not ready:
            decision = CalibrationDecision(
                switched=False,
                reason="insufficient_nominal_samples",
                previous_epoch=state.epoch,
                new_epoch=state.epoch,
                max_drift_ratio=0.0,
                drifted_channels=(),
                candidate_profile=candidate,
                retained_profile=active,
            )
            return CalibrationGovernanceState(
                state.recipe_version, state.epoch, active, state.bootstrap_ready,
                window_stats, state.batches_observed + 1, state.switches, decision,
            ), decision

        drift_ratio, drifted = self._drift_against(active, candidate)
        should_switch = drift_ratio >= self._config.drift_epsilon
        new_profile = candidate if should_switch else active
        reason = "slow_drift_epoch_rollover" if should_switch else "within_drift_tolerance"
        decision = CalibrationDecision(
            switched=should_switch,
            reason=reason,
            previous_epoch=state.epoch,
            new_epoch=state.epoch + (1 if should_switch else 0),
            max_drift_ratio=drift_ratio,
            drifted_channels=tuple(drifted),
            candidate_profile=candidate,
            retained_profile=active,
        )
        new_state = CalibrationGovernanceState(
            state.recipe_version,
            state.epoch + (1 if should_switch else 0),
            new_profile,
            True,
            window_stats,
            state.batches_observed + 1,
            state.switches + (1 if should_switch else 0),
            decision,
        )
        return new_state, decision

    def evaluate_completed_window(
        self,
        state: CalibrationGovernanceState,
        window_stats: OnlineCalibrationStats,
    ) -> tuple[CalibrationGovernanceState, CalibrationDecision]:
        """Decide epoch rollover from a batch's already-merged bounded online statistics.

        Used by the split-batch staging path, which persists fixed-size moments rather than raw
        hoppers. The decision semantics are identical to ``evaluate_completed_batch`` and only take
        effect at the completed-batch boundary, never mid-batch.
        """
        accumulator = self._accumulator_from_state(state)
        merged_stats = accumulator.merge_snapshot(window_stats)
        candidate = accumulator.fit_profile(state.recipe_version, self._config.clip_sigma)
        active = state.active_profile

        enough_total = merged_stats.total_seen >= self._config.min_normal_samples
        enough_per_channel = all(
            merged_stats.stat_for(name).valid_count >= self._config.min_per_channel_samples
            for name in merged_stats.feature_order
        )
        ready = enough_total and enough_per_channel

        if not state.bootstrap_ready and ready:
            decision = CalibrationDecision(
                switched=True,
                reason="bootstrap_calibration_ready",
                previous_epoch=state.epoch,
                new_epoch=state.epoch + 1,
                max_drift_ratio=0.0,
                drifted_channels=(),
                candidate_profile=candidate,
                retained_profile=active,
            )
            new_state = CalibrationGovernanceState(
                state.recipe_version, state.epoch + 1, candidate, True,
                merged_stats, state.batches_observed + 1, state.switches + 1, decision,
            )
            return new_state, decision

        if not ready:
            decision = CalibrationDecision(
                switched=False,
                reason="insufficient_nominal_samples",
                previous_epoch=state.epoch,
                new_epoch=state.epoch,
                max_drift_ratio=0.0,
                drifted_channels=(),
                candidate_profile=candidate,
                retained_profile=active,
            )
            return CalibrationGovernanceState(
                state.recipe_version, state.epoch, active, state.bootstrap_ready,
                merged_stats, state.batches_observed + 1, state.switches, decision,
            ), decision

        drift_ratio, drifted = self._drift_against(active, candidate)
        should_switch = drift_ratio >= self._config.drift_epsilon
        new_profile = candidate if should_switch else active
        reason = "slow_drift_epoch_rollover" if should_switch else "within_drift_tolerance"
        decision = CalibrationDecision(
            switched=should_switch,
            reason=reason,
            previous_epoch=state.epoch,
            new_epoch=state.epoch + (1 if should_switch else 0),
            max_drift_ratio=drift_ratio,
            drifted_channels=tuple(drifted),
            candidate_profile=candidate,
            retained_profile=active,
        )
        new_state = CalibrationGovernanceState(
            state.recipe_version,
            state.epoch + (1 if should_switch else 0),
            new_profile,
            True,
            merged_stats,
            state.batches_observed + 1,
            state.switches + (1 if should_switch else 0),
            decision,
        )
        return new_state, decision

    def _drift_against(
        self,
        active: ScalingProfile,
        candidate: ScalingProfile,
    ) -> tuple[float, list[str]]:
        ratios: list[float] = []
        drifted: list[str] = []
        for name in active.feature_order:
            old_spec = active.spec_for(name)
            new_spec = candidate.spec_for(name)
            if old_spec.is_constant or old_spec.spread <= 0.0:
                continue
            center_shift = abs(new_spec.center - old_spec.center) / old_spec.spread
            spread_shift = abs(new_spec.spread - old_spec.spread) / old_spec.spread
            channel_ratio = max(center_shift, spread_shift)
            ratios.append(channel_ratio)
            if channel_ratio >= self._config.drift_epsilon:
                drifted.append(name)
        return (max(ratios) if ratios else 0.0), drifted
