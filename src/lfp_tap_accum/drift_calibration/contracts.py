"""Contracts for bounded-memory, spike-proof calibration governance across batch boundaries.

The calibration profile used to standardize process features must obey two production rules:

1. Sensor spikes (oxygen spikes, ring-buildup drag, out-of-bounds readings) never participate in
   the calibration fit, so a clean hopper keeps the same standardized reading whether or not a
   spiked hopper is reported in the same batch.
2. The active profile only changes at a *completed batch* boundary. A partial/in-flight batch is
   always transformed with the epoch profile that was active when the batch opened, keeping every
   weight inside the same batch directly comparable.

Statistics are kept as fixed-size online moments (no raw hopper retention), so peak memory stays
bounded regardless of the stream length.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from decimal import Decimal
from typing import Any, Sequence

from ..carbon_rescale.contracts import ScalingProfile
from ..hopper_slice.contracts import FEATURE_KEYS, HopperReading
from ..kiln_sentinel.contracts import KilnSentinelConfig


@dataclass(frozen=True)
class CalibrationConfig:
    """Tunables governing drift detection and automatic epoch rollover."""

    min_normal_samples: int = 48
    min_per_channel_samples: int = 8
    drift_epsilon: float = 0.35
    max_window_samples: int = 600
    clip_sigma: float = 12.0

    def __post_init__(self) -> None:
        if self.min_normal_samples <= 0 or self.min_per_channel_samples <= 0:
            raise ValueError("calibration sample thresholds must be positive")
        if self.drift_epsilon <= 0.0 or self.max_window_samples <= 0 or self.clip_sigma <= 0.0:
            raise ValueError("calibration drift epsilon, window size and clip sigma must be positive")

    @classmethod
    def from_limits_dict(cls, payload: dict[str, Any]) -> "CalibrationConfig":
        cal = payload.get("calibration_governance", {})
        return cls(
            min_normal_samples=int(cal.get("min_normal_samples", 48)),
            min_per_channel_samples=int(cal.get("min_per_channel_samples", 8)),
            drift_epsilon=float(cal.get("drift_epsilon", 0.35)),
            max_window_samples=int(cal.get("max_window_samples", 600)),
            clip_sigma=float(cal.get("clip_sigma", 12.0)),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ChannelStat:
    """Fixed-size online sufficient statistics for one feature channel (Decimal anchored)."""

    feature_name: str
    anchor: Decimal
    valid_count: int
    missing_count: int
    shifted_sum: Decimal
    shifted_sq_sum: Decimal
    min_observed: float
    max_observed: float

    @property
    def is_empty(self) -> bool:
        return self.valid_count == 0

    def to_snapshot_dict(self) -> dict[str, Any]:
        return {
            "feature_name": self.feature_name,
            "anchor": str(self.anchor),
            "valid_count": self.valid_count,
            "missing_count": self.missing_count,
            "shifted_sum": str(self.shifted_sum),
            "shifted_sq_sum": str(self.shifted_sq_sum),
            "min_observed": self.min_observed,
            "max_observed": self.max_observed,
        }

    @classmethod
    def from_snapshot_dict(cls, payload: dict[str, Any]) -> "ChannelStat":
        return cls(
            feature_name=str(payload["feature_name"]),
            anchor=Decimal(str(payload["anchor"])),
            valid_count=int(payload["valid_count"]),
            missing_count=int(payload["missing_count"]),
            shifted_sum=Decimal(str(payload["shifted_sum"])),
            shifted_sq_sum=Decimal(str(payload["shifted_sq_sum"])),
            min_observed=float(payload["min_observed"]),
            max_observed=float(payload["max_observed"]),
        )


@dataclass(frozen=True)
class OnlineCalibrationStats:
    """Bounded online moments over the calibration window for every canonical feature."""

    feature_order: tuple[str, ...]
    total_seen: int
    channels: tuple[ChannelStat, ...]
    window_capacity: int

    @classmethod
    def empty(
        cls,
        feature_order: Sequence[str] = FEATURE_KEYS,
        window_capacity: int = 600,
    ) -> "OnlineCalibrationStats":
        zero = Decimal(0)
        channels = tuple(
            ChannelStat(name, zero, 0, 0, zero, zero, 0.0, 0.0) for name in feature_order
        )
        return cls(tuple(feature_order), 0, channels, int(window_capacity))

    def stat_for(self, feature_name: str) -> ChannelStat:
        for stat in self.channels:
            if stat.feature_name == feature_name:
                return stat
        raise KeyError(f"no online stat for feature {feature_name}")

    def to_snapshot_dict(self) -> dict[str, Any]:
        return {
            "feature_order": list(self.feature_order),
            "total_seen": self.total_seen,
            "window_capacity": self.window_capacity,
            "channels": [stat.to_snapshot_dict() for stat in self.channels],
        }

    @classmethod
    def from_snapshot_dict(cls, payload: dict[str, Any]) -> "OnlineCalibrationStats":
        order = tuple(payload.get("feature_order", FEATURE_KEYS))
        channels = tuple(ChannelStat.from_snapshot_dict(item) for item in payload["channels"])
        return cls(
            feature_order=order,
            total_seen=int(payload["total_seen"]),
            channels=channels,
            window_capacity=int(payload.get("window_capacity", 600)),
        )


@dataclass(frozen=True)
class CalibrationDecision:
    """Result of evaluating a completed batch against the active calibration epoch."""

    switched: bool
    reason: str
    previous_epoch: int
    new_epoch: int
    max_drift_ratio: float
    drifted_channels: tuple[str, ...]
    candidate_profile: ScalingProfile
    retained_profile: ScalingProfile

    def to_dict(self) -> dict[str, Any]:
        return {
            "switched": self.switched,
            "reason": self.reason,
            "previous_epoch": self.previous_epoch,
            "new_epoch": self.new_epoch,
            "max_drift_ratio": self.max_drift_ratio,
            "drifted_channels": list(self.drifted_channels),
            "candidate_profile": self.candidate_profile.to_dict(),
            "retained_profile": self.retained_profile.to_dict(),
        }


@dataclass(frozen=True)
class CalibrationGovernanceState:
    """Serializable calibration epoch, active profile, and bounded online window statistics."""

    recipe_version: str
    epoch: int
    active_profile: ScalingProfile
    bootstrap_ready: bool
    window_stats: OnlineCalibrationStats
    batches_observed: int
    switches: int
    last_decision: CalibrationDecision | None = field(default=None)

    def to_snapshot_dict(self) -> dict[str, Any]:
        return {
            "recipe_version": self.recipe_version,
            "epoch": self.epoch,
            "active_profile": self.active_profile.to_dict(),
            "bootstrap_ready": self.bootstrap_ready,
            "window_stats": self.window_stats.to_snapshot_dict(),
            "batches_observed": self.batches_observed,
            "switches": self.switches,
            "last_decision": self.last_decision.to_dict() if self.last_decision else None,
        }

    @classmethod
    def from_snapshot_dict(cls, payload: dict[str, Any]) -> "CalibrationGovernanceState":
        decision_payload = payload.get("last_decision")
        decision = None
        if decision_payload is not None:
            decision = CalibrationDecision(
                switched=bool(decision_payload["switched"]),
                reason=str(decision_payload["reason"]),
                previous_epoch=int(decision_payload["previous_epoch"]),
                new_epoch=int(decision_payload["new_epoch"]),
                max_drift_ratio=float(decision_payload["max_drift_ratio"]),
                drifted_channels=tuple(decision_payload["drifted_channels"]),
                candidate_profile=ScalingProfile.from_dict(decision_payload["candidate_profile"]),
                retained_profile=ScalingProfile.from_dict(decision_payload["retained_profile"]),
            )
        return cls(
            recipe_version=str(payload["recipe_version"]),
            epoch=int(payload["epoch"]),
            active_profile=ScalingProfile.from_dict(payload["active_profile"]),
            bootstrap_ready=bool(payload["bootstrap_ready"]),
            window_stats=OnlineCalibrationStats.from_snapshot_dict(payload["window_stats"]),
            batches_observed=int(payload["batches_observed"]),
            switches=int(payload["switches"]),
            last_decision=decision,
        )


def is_normal_calibration_reading(
    reading: HopperReading,
    config: KilnSentinelConfig | None = None,
    sentinels: frozenset[float] = frozenset({-999.0, -9999.0, 999999.0}),
) -> bool:
    """Return True only for readings that are allowed to influence the calibration fit.

    Quarantined (physical-bound breach), downweighted (oxygen spike / ring drag) and heavy-tail
    samples are excluded so that abnormal observations can never move the normal calibration.
    Heavy-tail compaction powder is legitimate but lives in the extreme feature region; including
    it would skew the normal center/spread, so calibration tracks the nominal process band only.
    """

    from ..kiln_sentinel.service import evaluate_sample_verdict

    cfg = config or KilnSentinelConfig()
    verdict = evaluate_sample_verdict(reading, cfg)
    return verdict.status == "accepted"


def normal_readings_only(
    readings: Sequence[HopperReading],
    config: KilnSentinelConfig | None = None,
) -> list[HopperReading]:
    """Deterministic, canonical-ordered subset of readings eligible for calibration fitting."""

    cfg = config or KilnSentinelConfig()
    selected = [r for r in readings if is_normal_calibration_reading(r, cfg)]
    return sorted(selected, key=lambda item: item.canonical_key())
