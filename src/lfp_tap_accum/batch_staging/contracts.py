"""Contracts for durable, idempotent split-batch shard staging and deterministic finalization."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

from ..rotary_combine.contracts import ShardAccumulator


class StagingConflictError(RuntimeError):
    """Raised when a staged shard targets a batch whose locking identity does not match."""


@dataclass(frozen=True)
class BatchStageStatus:
    """Serializable progress view for one in-flight or finalized batch."""

    batch_id: str
    recipe_version: str
    shard_id: str
    state: str
    shard_count: int
    distinct_shard_count: int
    staged_weight_sum: str
    staged_active_count: int
    key_digest: str
    calibration_epoch: int
    created_at: str
    updated_at: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ShardStageReceipt:
    """Idempotent acknowledgement returned after upserting one staged shard."""

    batch_id: str
    shard_key: str
    duplicate: bool
    state: str
    shard_count: int
    distinct_shard_count: int
    staged_weight_sum: str
    staged_active_count: int
    key_digest: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class StagedShard:
    """One durable staged shard carrying its exact anchored sufficient statistics."""

    batch_id: str
    shard_key: str
    accumulator: ShardAccumulator
    attempt: int
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "shard_key": self.shard_key,
            "accumulator": self.accumulator.to_snapshot_dict(),
            "attempt": self.attempt,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class BatchFinalizeResult:
    """Outcome of merging every staged shard into a single whole-batch accumulator."""

    batch_id: str
    recipe_version: str
    shard_id: str
    state: str
    accumulator: ShardAccumulator
    shard_count: int
    distinct_shard_count: int
    weight_sum: float
    active_count: int
    key_digest: str
    calibration_epoch: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "recipe_version": self.recipe_version,
            "shard_id": self.shard_id,
            "state": self.state,
            "shard_count": self.shard_count,
            "distinct_shard_count": self.distinct_shard_count,
            "weight_sum": self.weight_sum,
            "active_count": self.active_count,
            "key_digest": self.key_digest,
            "calibration_epoch": self.calibration_epoch,
            "accumulator": self.accumulator.to_snapshot_dict(),
        }
