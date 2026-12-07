"""Data contracts for resumable berth search cursors and reproducible search receipts."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class SearchCursor:
    """Opaque, signed continuation token fencing a search against one frozen ranking list.

    The cursor never carries the ranking itself; it only references the persisted
    :class:`SearchReceiptRecord`. The fence tuple
    ``(generation_id, lock_version, config_hash, segment_digest, tombstone_digest)``
    lets the system decide whether the original available list is still valid.
    """

    receipt_id: str
    query_id: str
    generation_id: int
    lock_version: int
    config_hash: str
    segment_digest: str
    tombstone_digest: str
    query_fingerprint: str
    offset: int
    page_size: int
    signature: str

    def to_token_payload(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "query_id": self.query_id,
            "generation_id": self.generation_id,
            "lock_version": self.lock_version,
            "config_hash": self.config_hash,
            "segment_digest": self.segment_digest,
            "tombstone_digest": self.tombstone_digest,
            "query_fingerprint": self.query_fingerprint,
            "offset": self.offset,
            "page_size": self.page_size,
            "signature": self.signature,
        }

    @classmethod
    def from_token_payload(cls, raw: dict[str, Any]) -> SearchCursor:
        try:
            return cls(
                receipt_id=str(raw["receipt_id"]),
                query_id=str(raw["query_id"]),
                generation_id=int(raw["generation_id"]),
                lock_version=int(raw["lock_version"]),
                config_hash=str(raw["config_hash"]),
                segment_digest=str(raw["segment_digest"]),
                tombstone_digest=str(raw["tombstone_digest"]),
                query_fingerprint=str(raw["query_fingerprint"]),
                offset=int(raw["offset"]),
                page_size=int(raw["page_size"]),
                signature=str(raw["signature"]),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(f"Malformed search cursor token: {exc}") from exc


@dataclass(frozen=True)
class SearchReceiptRecord:
    """Persisted first-search credential capturing the full ranked available list.

    ``ranked_berth_ids`` freezes the exact deterministic order produced at open
    time, so the list remains reproducible even after later dredge recalls,
    closures, rollbacks, or new sounding publications supersede the active view.
    """

    receipt_id: str
    query_id: str
    generation_id: int
    lock_version: int
    config_hash: str
    segment_digest: str
    tombstone_digest: str
    query_fingerprint: str
    page_size: int
    total_candidates_checked: int
    tombstoned_at_open: tuple[str, ...]
    ranked_berth_ids: tuple[str, ...]
    ranked_hits: tuple[dict[str, Any], ...]
    query_params: dict[str, Any]
    digest: str
    created_at: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "query_id": self.query_id,
            "generation_id": self.generation_id,
            "lock_version": self.lock_version,
            "config_hash": self.config_hash,
            "segment_digest": self.segment_digest,
            "tombstone_digest": self.tombstone_digest,
            "query_fingerprint": self.query_fingerprint,
            "page_size": self.page_size,
            "total_candidates_checked": self.total_candidates_checked,
            "tombstoned_at_open": list(self.tombstoned_at_open),
            "ranked_berth_ids": list(self.ranked_berth_ids),
            "ranked_hits": [dict(hit) for hit in self.ranked_hits],
            "query_params": dict(self.query_params),
            "ranked_count": len(self.ranked_berth_ids),
            "digest": self.digest,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class SearchCursorPage:
    """One resumable search page with live availability filtering and fencing status."""

    query_id: str
    receipt_id: str
    status_code: str
    generation_id: int
    active_generation_id: int
    lock_version: int
    active_lock_version: int
    config_hash: str
    page_index: int
    page_size: int
    offset: int
    next_offset: int
    has_more: bool
    list_valid: bool
    ranking_generation_id: int
    hits: tuple[dict[str, Any], ...]
    withdrawn_berths: tuple[str, ...] = field(default_factory=tuple)
    next_cursor: str | None = None
    total_ranked: int = 0
    total_candidates_checked: int = 0
    tombstoned_at_open: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "query_id": self.query_id,
            "receipt_id": self.receipt_id,
            "status_code": self.status_code,
            "generation_id": self.generation_id,
            "active_generation_id": self.active_generation_id,
            "lock_version": self.lock_version,
            "active_lock_version": self.active_lock_version,
            "config_hash": self.config_hash,
            "page_index": self.page_index,
            "page_size": self.page_size,
            "offset": self.offset,
            "next_offset": self.next_offset,
            "has_more": self.has_more,
            "list_valid": self.list_valid,
            "ranking_generation_id": self.ranking_generation_id,
            "total_ranked": self.total_ranked,
            "total_candidates_checked": self.total_candidates_checked,
            "tombstoned_at_open": list(self.tombstoned_at_open),
            "withdrawn_berths": list(self.withdrawn_berths),
            "next_cursor": self.next_cursor,
            "hits": [dict(hit) for hit in self.hits],
        }
