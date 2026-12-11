"""Durable SQLite-backed staging of split-batch shard accumulators with idempotent upserts.

Invariants enforced here:

* ``(batch_id, shard_key)`` is the idempotency key. Retrying the same shard overwrites the same
  row and never double-counts its weight.
* All staged shards for one batch share the same recipe/shard identity and the calibration epoch
 * that was active when the batch opened; a mismatch is rejected before any write.
* Every write is a WAL transaction, so a crash leaves either the previous durable state or the
  new one. On restart the staging rows are re-merged exactly, reproducing the continuous ledger.
* Finalization merges the exact Decimal accumulators associatively, so split/concurrent reporting
  yields the identical weight sum, active count, and key digest as one whole-batch reduction.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import threading
from typing import Sequence

from ..rotary_combine.contracts import ShardAccumulator
from ..rotary_combine.service import merge_accumulators
from .contracts import (
    BatchFinalizeResult,
    BatchStageStatus,
    ShardStageReceipt,
    StagedShard,
    StagingConflictError,
)

STAGING_SCHEMA_SQL = (
    "CREATE TABLE IF NOT EXISTS staged_batches ("
    "batch_id TEXT PRIMARY KEY, recipe_version TEXT NOT NULL, shard_id TEXT NOT NULL,"
    "state TEXT NOT NULL, calibration_epoch INTEGER NOT NULL,"
    "nominal_stats_json TEXT NOT NULL DEFAULT '{}',"
    "created_at TEXT NOT NULL, updated_at TEXT NOT NULL);"
    "CREATE TABLE IF NOT EXISTS staged_shards ("
    "batch_id TEXT NOT NULL, shard_key TEXT NOT NULL,"
    "accumulator_json TEXT NOT NULL, attempt INTEGER NOT NULL, created_at TEXT NOT NULL,"
    "updated_at TEXT NOT NULL, PRIMARY KEY (batch_id, shard_key),"
    "FOREIGN KEY (batch_id) REFERENCES staged_batches(batch_id));"
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


class BatchStagingService:
    """Transactional staging ledger for split and concurrent hopper shard reporting."""

    def __init__(self, db_path: str | Path = ":memory:", feature_dim: int = 4) -> None:
        self._db_path = str(db_path)
        self._feature_dim = feature_dim
        if self._db_path != ":memory:":
            Path(self._db_path).parent.mkdir(parents=True, exist_ok=True)
        # Serializes writers inside one process; SQLite transactions provide cross-process safety.
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self._db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        if self._db_path != ":memory:":
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
        self._conn.execute("PRAGMA foreign_keys=ON;")
        self._conn.execute("PRAGMA busy_timeout=5000;")
        self._conn.executescript(STAGING_SCHEMA_SQL)
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()

    def journal_mode(self) -> str:
        row = self._conn.execute("PRAGMA journal_mode;").fetchone()
        return str(row[0]).lower() if row else ""

    def stage_shard(
        self,
        batch_id: str,
        shard_key: str,
        accumulator: ShardAccumulator,
        recipe_version: str,
        shard_id: str,
        calibration_epoch: int,
        nominal_stats: "OnlineCalibrationStats | None" = None,
    ) -> ShardStageReceipt:
        """Idempotently upsert one shard under a batch, creating the batch on first contact.

        Bounded per-channel online moments from this shard's nominal readings are merged into the
        batch's calibration window. Only fixed-size statistics are retained (never raw hoppers),
        keeping peak memory independent of total hopper count. Retrying the same shard key does
        not fold its statistics twice.
        """
        now = _utc_now()
        with self._lock, self._conn:
            batch_row = self._conn.execute(
                "SELECT * FROM staged_batches WHERE batch_id = ?", (batch_id,)
            ).fetchone()
            duplicate = batch_row is not None
            if batch_row is None:
                self._conn.execute(
                    "INSERT INTO staged_batches VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (batch_id, recipe_version, shard_id, "staging", calibration_epoch, "{}", now, now),
                )
            else:
                if batch_row["state"] != "staging":
                    raise StagingConflictError(
                        f"batch {batch_id} already {batch_row['state']}, cannot stage more shards"
                    )
                if batch_row["recipe_version"] != recipe_version:
                    raise StagingConflictError(
                        f"recipe mismatch for {batch_id}: "
                        f"locked={batch_row['recipe_version']}, incoming={recipe_version}"
                    )
                if batch_row["shard_id"] != shard_id:
                    raise StagingConflictError(
                        f"shard identity mismatch for {batch_id}: "
                        f"locked={batch_row['shard_id']}, incoming={shard_id}"
                    )
                if int(batch_row["calibration_epoch"]) != int(calibration_epoch):
                    raise StagingConflictError(
                        f"calibration epoch mismatch for {batch_id}: "
                        f"locked={batch_row['calibration_epoch']}, incoming={calibration_epoch}"
                    )

            existing = self._conn.execute(
                "SELECT 1 FROM staged_shards WHERE batch_id = ? AND shard_key = ?",
                (batch_id, shard_key),
            ).fetchone()
            shard_duplicate = existing is not None
            payload = json.dumps(accumulator.to_snapshot_dict())
            if shard_duplicate:
                self._conn.execute(
                    "UPDATE staged_shards SET accumulator_json = ?, attempt = attempt + 1, updated_at = ? "
                    "WHERE batch_id = ? AND shard_key = ?",
                    (payload, now, batch_id, shard_key),
                )
            else:
                self._conn.execute(
                    "INSERT INTO staged_shards VALUES (?, ?, ?, ?, ?, ?)",
                    (batch_id, shard_key, payload, 1, now, now),
                )
                if nominal_stats is not None:
                    merged = self._merge_nominal_stats(batch_id, nominal_stats)
                    self._conn.execute(
                        "UPDATE staged_batches SET nominal_stats_json = ? WHERE batch_id = ?",
                        (json.dumps(merged.to_snapshot_dict()), batch_id),
                    )
            self._conn.execute(
                "UPDATE staged_batches SET updated_at = ? WHERE batch_id = ?", (now, batch_id)
            )

        status = self.get_batch_status(batch_id)
        assert status is not None
        return ShardStageReceipt(
            batch_id=batch_id,
            shard_key=shard_key,
            duplicate=shard_duplicate,
            state=status.state,
            shard_count=status.shard_count,
            distinct_shard_count=status.distinct_shard_count,
            staged_weight_sum=status.staged_weight_sum,
            staged_active_count=status.staged_active_count,
            key_digest=status.key_digest,
        )

    def _merge_nominal_stats(
        self,
        batch_id: str,
        incoming: "OnlineCalibrationStats",
    ) -> "OnlineCalibrationStats":
        """Associatively fold a shard's bounded online stats into the batch calibration window."""
        from ..drift_calibration.service import OnlineCalibrationAccumulator

        acc = OnlineCalibrationAccumulator(
            incoming.feature_order, incoming.window_capacity
        )
        existing_row = self._conn.execute(
            "SELECT nominal_stats_json FROM staged_batches WHERE batch_id = ?", (batch_id,)
        ).fetchone()
        if existing_row is not None and existing_row["nominal_stats_json"] not in ("", "{}"):
            from ..drift_calibration.contracts import OnlineCalibrationStats

            prior = OnlineCalibrationStats.from_snapshot_dict(
                json.loads(existing_row["nominal_stats_json"])
            )
            acc.restore(prior)
        return acc.merge_snapshot(incoming)

    def load_nominal_stats(self, batch_id: str) -> "OnlineCalibrationStats | None":
        """Return the durable bounded calibration window moments for a staged batch."""
        from ..drift_calibration.contracts import OnlineCalibrationStats

        row = self._conn.execute(
            "SELECT nominal_stats_json FROM staged_batches WHERE batch_id = ?", (batch_id,)
        ).fetchone()
        if row is None:
            raise KeyError(f"unknown staged batch: {batch_id}")
        payload = row["nominal_stats_json"]
        if not payload or payload == "{}":
            return None
        return OnlineCalibrationStats.from_snapshot_dict(json.loads(payload))

    def _load_shards(self, batch_id: str) -> list[StagedShard]:
        rows = self._conn.execute(
            "SELECT * FROM staged_shards WHERE batch_id = ? ORDER BY shard_key ASC", (batch_id,)
        ).fetchall()
        return [
            StagedShard(
                batch_id=batch_id,
                shard_key=row["shard_key"],
                accumulator=ShardAccumulator.from_snapshot_dict(json.loads(row["accumulator_json"])),
                attempt=int(row["attempt"]),
                created_at=row["created_at"],
            )
            for row in rows
        ]

    def get_batch_status(self, batch_id: str) -> BatchStageStatus | None:
        batch_row = self._conn.execute(
            "SELECT * FROM staged_batches WHERE batch_id = ?", (batch_id,)
        ).fetchone()
        if batch_row is None:
            return None
        shards = self._load_shards(batch_id)
        merged = self._merge(batch_id, shards)
        return BatchStageStatus(
            batch_id=batch_id,
            recipe_version=batch_row["recipe_version"],
            shard_id=batch_row["shard_id"],
            state=batch_row["state"],
            shard_count=len(shards),
            distinct_shard_count=len({s.shard_key for s in shards}),
            staged_weight_sum=str(merged.weight_sum),
            staged_active_count=merged.active_count,
            key_digest=merged.key_digest,
            calibration_epoch=int(batch_row["calibration_epoch"]),
            created_at=batch_row["created_at"],
            updated_at=batch_row["updated_at"],
        )

    @staticmethod
    def _merge(batch_id: str, shards: Sequence[StagedShard]) -> ShardAccumulator:
        accumulators = [s.accumulator for s in shards if not s.accumulator.is_empty]
        if not accumulators:
            dim = shards[0].accumulator.feature_dim if shards else 4
            return ShardAccumulator.empty(dim, batch_id)
        return merge_accumulators(accumulators, merged_shard_id=batch_id)

    def finalize_batch(self, batch_id: str) -> BatchFinalizeResult:
        """Merge all staged shards into one exact accumulator and mark the batch finalized."""
        with self._lock, self._conn:
            batch_row = self._conn.execute(
                "SELECT * FROM staged_batches WHERE batch_id = ?", (batch_id,)
            ).fetchone()
            if batch_row is None:
                raise KeyError(f"unknown staged batch: {batch_id}")
            shards = self._load_shards(batch_id)
            merged = self._merge(batch_id, shards)
            now = _utc_now()
            if batch_row["state"] == "staging":
                self._conn.execute(
                    "UPDATE staged_batches SET state='finalized', updated_at=? WHERE batch_id=?",
                    (now, batch_id),
                )
            state = self._conn.execute(
                "SELECT state FROM staged_batches WHERE batch_id = ?", (batch_id,)
            ).fetchone()["state"]

        return BatchFinalizeResult(
            batch_id=batch_id,
            recipe_version=batch_row["recipe_version"],
            shard_id=batch_row["shard_id"],
            state=state,
            accumulator=merged,
            shard_count=len(shards),
            distinct_shard_count=len({s.shard_key for s in shards}),
            weight_sum=float(merged.weight_sum),
            active_count=merged.active_count,
            key_digest=merged.key_digest,
            calibration_epoch=int(batch_row["calibration_epoch"]),
        )

    def delete_batch(self, batch_id: str) -> bool:
        """Remove a finalized/staging batch and its shards (called after durable ledger commit)."""
        with self._lock, self._conn:
            cur = self._conn.execute("DELETE FROM staged_shards WHERE batch_id = ?", (batch_id,))
            deleted_shards = cur.rowcount
            cur_batch = self._conn.execute("DELETE FROM staged_batches WHERE batch_id = ?", (batch_id,))
            deleted_batch = cur_batch.rowcount
        return deleted_batch > 0 or deleted_shards > 0

    def list_open_batches(self) -> list[BatchStageStatus]:
        rows = self._conn.execute(
            "SELECT batch_id FROM staged_batches WHERE state='staging' ORDER BY batch_id ASC"
        ).fetchall()
        statuses = [self.get_batch_status(row["batch_id"]) for row in rows]
        return [status for status in statuses if status is not None]
