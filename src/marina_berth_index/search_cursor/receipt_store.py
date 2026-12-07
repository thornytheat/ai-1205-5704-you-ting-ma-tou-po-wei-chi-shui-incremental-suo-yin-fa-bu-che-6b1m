"""SQLite WAL backed persistence for frozen search receipts and their ranked lists."""

from __future__ import annotations

import json
import time

from ..core.harbor_wal import HarborWalStore, compute_digest
from .contracts import SearchReceiptRecord


class SearchReceiptStore:
    """Append-only storage of first-search ranking receipts keyed by receipt_id.

    Receipts survive generation supersession, emergency recalls, and rollbacks
    because every generation snapshot is retained separately in the WAL store.
    Replay therefore reconstructs exactly what was recommended at open time.
    """

    def __init__(self, store: HarborWalStore) -> None:
        self._store = store

    @staticmethod
    def build_digest(payload: dict[str, object]) -> str:
        return compute_digest(payload)

    def save(self, record: SearchReceiptRecord) -> SearchReceiptRecord:
        with self._store.connect() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    """
                    INSERT OR REPLACE INTO harbor_search_receipts
                    (receipt_id, query_id, generation_id, lock_version, config_hash,
                     segment_digest, tombstone_digest, query_fingerprint, page_size,
                     total_candidates_checked, tombstoned_at_open, ranked_berth_ids,
                     ranked_hits, query_params, digest, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        record.receipt_id,
                        record.query_id,
                        record.generation_id,
                        record.lock_version,
                        record.config_hash,
                        record.segment_digest,
                        record.tombstone_digest,
                        record.query_fingerprint,
                        record.page_size,
                        record.total_candidates_checked,
                        json.dumps(list(record.tombstoned_at_open), ensure_ascii=False),
                        json.dumps(list(record.ranked_berth_ids), ensure_ascii=False),
                        json.dumps([dict(h) for h in record.ranked_hits], ensure_ascii=False),
                        json.dumps(dict(record.query_params), sort_keys=True, ensure_ascii=False),
                        record.digest,
                        record.created_at,
                    ),
                )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise
        return record

    def load(self, receipt_id: str) -> SearchReceiptRecord | None:
        with self._store.connect() as conn:
            row = conn.execute(
                """
                SELECT receipt_id, query_id, generation_id, lock_version, config_hash,
                       segment_digest, tombstone_digest, query_fingerprint, page_size,
                       total_candidates_checked, tombstoned_at_open, ranked_berth_ids,
                       ranked_hits, query_params, digest, created_at
                FROM harbor_search_receipts WHERE receipt_id = ?;
                """,
                (receipt_id,),
            ).fetchone()
        if row is None:
            return None
        return SearchReceiptRecord(
            receipt_id=str(row["receipt_id"]),
            query_id=str(row["query_id"]),
            generation_id=int(row["generation_id"]),
            lock_version=int(row["lock_version"]),
            config_hash=str(row["config_hash"]),
            segment_digest=str(row["segment_digest"]),
            tombstone_digest=str(row["tombstone_digest"]),
            query_fingerprint=str(row["query_fingerprint"]),
            page_size=int(row["page_size"]),
            total_candidates_checked=int(row["total_candidates_checked"]),
            tombstoned_at_open=tuple(json.loads(str(row["tombstoned_at_open"]))),
            ranked_berth_ids=tuple(json.loads(str(row["ranked_berth_ids"]))),
            ranked_hits=tuple(dict(h) for h in json.loads(str(row["ranked_hits"]))),
            query_params=dict(json.loads(str(row["query_params"]))),
            digest=str(row["digest"]),
            created_at=float(row["created_at"]),
        )

    def verify_digest(self, record: SearchReceiptRecord) -> bool:
        """Recompute the receipt digest to detect tampered frozen ranking rows."""
        recomputed = self.build_digest(
            {
                "receipt_id": record.receipt_id,
                "query_id": record.query_id,
                "generation_id": record.generation_id,
                "lock_version": record.lock_version,
                "config_hash": record.config_hash,
                "segment_digest": record.segment_digest,
                "tombstone_digest": record.tombstone_digest,
                "query_fingerprint": record.query_fingerprint,
                "page_size": record.page_size,
                "total_candidates_checked": record.total_candidates_checked,
                "tombstoned_at_open": list(record.tombstoned_at_open),
                "ranked_berth_ids": list(record.ranked_berth_ids),
                "ranked_hits": [dict(h) for h in record.ranked_hits],
                "query_params": dict(record.query_params),
                "created_at": record.created_at,
            }
        )
        return recomputed == record.digest

    def count(self) -> int:
        with self._store.connect() as conn:
            row = conn.execute("SELECT COUNT(*) AS n FROM harbor_search_receipts;").fetchone()
        return int(row["n"]) if row is not None else 0

    @staticmethod
    def new_created_at() -> float:
        return time.time()
