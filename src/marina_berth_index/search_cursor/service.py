"""Resumable berth search with generation fencing, live withdrawal, and receipt replay."""

from __future__ import annotations

import uuid
from typing import Any

from ..berth_query_planner.contracts import BerthCandidateScore, BerthSearchQuery
from ..berth_query_planner.service import BerthQueryPlannerService, FullRankingResult
from ..core.harbor_wal import (
    HarborWalStore,
    MarinaIndexError,
    ReasonCode,
    compute_digest,
)
from ..draft_inverted_seg.service import DraftInvertedSegService
from ..harbor_atomic_switch.service import HarborAtomicSwitchService
from ..shorepower_tombstone.service import ShorepowerTombstoneService
from .contracts import SearchCursor, SearchCursorPage, SearchReceiptRecord
from .cursor_codec import CursorTokenCodec
from .receipt_store import SearchReceiptStore


def build_query_fingerprint(query: BerthSearchQuery) -> str:
    """Deterministic fingerprint of all query inputs that influence the ranking order."""
    return compute_digest(
        {
            "query_id": query.query_id,
            "vessel_name": query.vessel_name,
            "vessel_loa_m": query.vessel_loa_m,
            "vessel_beam_m": query.vessel_beam_m,
            "vessel_draft_m": query.vessel_draft_m,
            "required_shorepower": query.required_shorepower,
            "window_start": query.window_start,
            "window_end": query.window_end,
            "facility_query": query.facility_query,
        }
    )


class SearchCursorService:
    """Open, continue, and replay resumable berth recommendation lists.

    Design points mapped to the dispatch requirements:

    * The first search freezes the *full* deterministic ranking of one active
      generation into a persisted receipt; paging never re-ranks, so new sounding
      publications cannot shift positions and cause duplicate or skipped berths.
    * Every continuation re-checks each frozen berth against the *currently
      active* segment/tombstone view. Berths withdrawn by a mid-flight dredge
      recall, full closure, or deletion are removed from this session's usable
      list (``withdrawn_berths``) even if they were already recommended, while
      unaffected berths keep their original order and cursor offset.
    * The fence tuple ``(generation_id, lock_version, config_hash, digests)``
      decides whether the original list is still reconstructable. The system
      returns ``SEARCH_CURSOR_STALE`` instead of silently paging on a new ranking.
    * Replay rebuilds the exact pre-withdrawal recommendation order straight
      from the persisted receipt, without recomputing any score.
    """

    def __init__(
        self,
        planner_service: BerthQueryPlannerService,
        segment_service: DraftInvertedSegService,
        tombstone_service: ShorepowerTombstoneService,
        switch_service: HarborAtomicSwitchService,
        store: HarborWalStore,
        cursor_secret: bytes | str | None = None,
    ) -> None:
        self._planner = planner_service
        self._segment_service = segment_service
        self._tombstone_service = tombstone_service
        self._switch_service = switch_service
        self._receipts = SearchReceiptStore(store)
        secret = cursor_secret if cursor_secret is not None else self._derive_store_secret(store)
        self._codec = CursorTokenCodec(secret)

    @staticmethod
    def _derive_store_secret(store: HarborWalStore) -> bytes:
        return b"marina-search-cursor:" + str(store.db_path.resolve()).encode("utf-8")

    # ------------------------------------------------------------------ open
    def open_search(self, query: BerthSearchQuery, page_size: int | None = None) -> SearchCursorPage:
        """Freeze a full ranking into a receipt and return the first page plus a cursor."""
        effective_page = max(1, page_size or query.top_k)
        ranking = self._planner.rank_full_candidates(query)
        ptr = self._switch_service.current_pointer()
        query_fp = build_query_fingerprint(query)
        ranked_ids = tuple(hit.berth_id for hit in ranking.ranked_hits)
        ranked_hits = tuple(hit.to_dict() for hit in ranking.ranked_hits)
        query_params = {
            "query_id": query.query_id,
            "vessel_name": query.vessel_name,
            "vessel_loa_m": query.vessel_loa_m,
            "vessel_beam_m": query.vessel_beam_m,
            "vessel_draft_m": query.vessel_draft_m,
            "required_shorepower": query.required_shorepower,
            "window_start": query.window_start,
            "window_end": query.window_end,
            "facility_query": query.facility_query,
            "top_k": query.top_k,
        }

        receipt_id = f"SCR-{ranking.generation_id}-{uuid.uuid4().hex[:12]}"
        record = SearchReceiptRecord(
            receipt_id=receipt_id,
            query_id=query.query_id,
            generation_id=ranking.generation_id,
            lock_version=ptr.lock_version,
            config_hash=ranking.config_hash,
            segment_digest=ranking.segment_digest,
            tombstone_digest=ranking.tombstone_digest,
            query_fingerprint=query_fp,
            page_size=effective_page,
            total_candidates_checked=len(ranking.physical_candidate_ids),
            tombstoned_at_open=ranking.tombstoned_berths,
            ranked_berth_ids=ranked_ids,
            ranked_hits=ranked_hits,
            query_params=query_params,
            digest="",
            created_at=SearchReceiptStore.new_created_at(),
        )
        digest = self._receipts.build_digest(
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
        object.__setattr__(record, "digest", digest)
        self._receipts.save(record)

        first_cursor = self._build_cursor(record, offset=0)
        return self._materialize_page(
            record=record,
            ranking=ranking,
            cursor=first_cursor,
            requested_offset=0,
            open_status=(
                ReasonCode.SEARCH_CURSOR_OPENED
                if ranking.status_code == ReasonCode.OK
                else ranking.status_code
            ),
        )

    # -------------------------------------------------------------- continue
    def continue_search(self, cursor_token: str) -> SearchCursorPage:
        """Resume from a signed cursor, withdrawing berths closed after the list opened."""
        cursor = self._codec.decode(cursor_token)
        record = self._load_and_verify_receipt(cursor.receipt_id)
        self._assert_cursor_matches_receipt(cursor, record)

        if cursor.offset < 0 or cursor.offset > len(record.ranked_berth_ids):
            raise MarinaIndexError(
                ReasonCode.SEARCH_CURSOR_INVALID,
                f"Cursor offset {cursor.offset} is outside the frozen list of "
                f"{len(record.ranked_berth_ids)} berths",
            )

        list_valid, _reason = self._evaluate_list_validity(cursor, record)
        if not list_valid:
            active_ptr = self._switch_service.current_pointer()
            return SearchCursorPage(
                query_id=record.query_id,
                receipt_id=record.receipt_id,
                status_code=ReasonCode.SEARCH_CURSOR_STALE,
                generation_id=record.generation_id,
                active_generation_id=active_ptr.active_generation_id,
                lock_version=record.lock_version,
                active_lock_version=active_ptr.lock_version,
                config_hash=record.config_hash,
                page_index=cursor.offset // max(1, cursor.page_size),
                page_size=cursor.page_size,
                offset=cursor.offset,
                next_offset=cursor.offset,
                has_more=False,
                list_valid=False,
                ranking_generation_id=record.generation_id,
                hits=(),
                next_cursor=None,
                total_ranked=len(record.ranked_berth_ids),
                total_candidates_checked=record.total_candidates_checked,
                tombstoned_at_open=record.tombstoned_at_open,
            )

        ranking = self._reconstruct_ranking(record)
        return self._materialize_page(
            record=record,
            ranking=ranking,
            cursor=cursor,
            requested_offset=cursor.offset,
            open_status=ReasonCode.SEARCH_CURSOR_CONTINUED,
        )

    # ----------------------------------------------------------------- replay
    def replay_receipt(
        self,
        receipt_id: str,
        page_index: int = 0,
        page_size: int | None = None,
    ) -> SearchCursorPage:
        """Reproduce the exact pre-withdrawal recommendation order from a stored receipt.

        No current-generation tombstone or segment filtering is applied: replay is
        a faithful audit view of what was actually recommended at open time.
        """
        record = self._load_and_verify_receipt(receipt_id)
        effective_page = max(1, page_size or record.page_size)
        if page_index < 0:
            raise MarinaIndexError(
                ReasonCode.SEARCH_CURSOR_INVALID,
                "page_index must be non-negative",
            )
        ranking = self._reconstruct_ranking(record)
        start = page_index * effective_page
        end = start + effective_page
        window = record.ranked_berth_ids[start:end]
        hits_by_id = {hit.berth_id: hit for hit in ranking.ranked_hits}
        hits = tuple(hits_by_id[bid].to_dict() for bid in window if bid in hits_by_id)
        has_more = end < len(record.ranked_berth_ids)

        return SearchCursorPage(
            query_id=record.query_id,
            receipt_id=record.receipt_id,
            status_code=ReasonCode.SEARCH_RECEIPT_REPLAYED,
            generation_id=record.generation_id,
            active_generation_id=self._switch_service.current_pointer().active_generation_id,
            lock_version=record.lock_version,
            active_lock_version=self._switch_service.current_pointer().lock_version,
            config_hash=record.config_hash,
            page_index=page_index,
            page_size=effective_page,
            offset=start,
            next_offset=end if has_more else len(record.ranked_berth_ids),
            has_more=has_more,
            list_valid=True,
            ranking_generation_id=record.generation_id,
            hits=hits,
            withdrawn_berths=(),
            next_cursor=None,
            total_ranked=len(record.ranked_berth_ids),
            total_candidates_checked=record.total_candidates_checked,
            tombstoned_at_open=record.tombstoned_at_open,
        )

    # ------------------------------------------------------------- internals
    def _load_and_verify_receipt(self, receipt_id: str) -> SearchReceiptRecord:
        record = self._receipts.load(receipt_id)
        if record is None:
            raise MarinaIndexError(
                ReasonCode.SEARCH_CURSOR_INVALID,
                f"Search receipt {receipt_id} does not exist or has expired",
            )
        if not self._receipts.verify_digest(record):
            raise MarinaIndexError(
                ReasonCode.SEARCH_CURSOR_INVALID,
                f"Search receipt {receipt_id} failed integrity verification",
            )
        return record

    def _assert_cursor_matches_receipt(
        self,
        cursor: SearchCursor,
        record: SearchReceiptRecord,
    ) -> None:
        mismatches: list[str] = []
        if cursor.generation_id != record.generation_id:
            mismatches.append("generation_id")
        if cursor.config_hash != record.config_hash:
            mismatches.append("config_hash")
        if cursor.segment_digest != record.segment_digest:
            mismatches.append("segment_digest")
        if cursor.tombstone_digest != record.tombstone_digest:
            mismatches.append("tombstone_digest")
        if cursor.query_fingerprint != record.query_fingerprint:
            mismatches.append("query_fingerprint")
        if mismatches:
            raise MarinaIndexError(
                ReasonCode.SEARCH_CURSOR_INVALID,
                f"Cursor fence does not match stored receipt: {', '.join(mismatches)}",
            )

    def _evaluate_list_validity(
        self,
        cursor: SearchCursor,
        record: SearchReceiptRecord,
    ) -> tuple[bool, str | None]:
        """Decide whether the frozen list can still be served from its original snapshots.

        A list stays valid as long as the original generation's segment and
        tombstone snapshots remain reconstructable. A newer active generation
        (new sounding publication, recall, rollback) does *not* invalidate the
        list; it only changes the live availability re-check. Missing original
        snapshots or a config-hash drift invalidate it.
        """
        original_seg = self._segment_service.load_generation_snapshot(record.generation_id)
        if original_seg is None:
            return False, f"segment snapshot for generation {record.generation_id} is unavailable"
        if original_seg.segment_digest != record.segment_digest:
            return False, "segment digest drift against frozen receipt"

        original_tomb = self._tombstone_service.load_snapshot(record.generation_id)
        tomb_digest = original_tomb.tombstone_digest if original_tomb else "none"
        if tomb_digest != record.tombstone_digest:
            return False, "tombstone digest drift against frozen receipt"

        active_ptr = self._switch_service.current_pointer()
        if active_ptr.config_hash != record.config_hash:
            return False, "active policy config_hash no longer matches frozen receipt"
        return True, None

    def _reconstruct_ranking(self, record: SearchReceiptRecord) -> FullRankingResult:
        """Rebuild score-bearing hits from the receipt's frozen full hit records.

        The persisted hits already carry every score and the original rank, so
        replay never re-ranks and is immune to later BM25/policy/generation drift.
        """
        seg_snap = self._segment_service.load_generation_snapshot(record.generation_id)
        tomb_snap = self._tombstone_service.load_snapshot(record.generation_id)
        hits: list[BerthCandidateScore] = [
            BerthCandidateScore(
                berth_id=str(hit["berth_id"]),
                pier=str(hit["pier"]),
                draft_limit_m=float(hit["draft_limit_m"]),
                loa_max_m=float(hit["loa_max_m"]),
                beam_max_m=float(hit["beam_max_m"]),
                shorepower=tuple(hit["shorepower"]),
                draft_fit_raw=float(hit["draft_fit_raw"]),
                shorepower_match_raw=float(hit["shorepower_match_raw"]),
                bm25_facility_raw=float(hit["bm25_facility_raw"]),
                rrf_score=float(hit["rrf_score"]),
                zscore_fused=float(hit["zscore_fused"]),
                calibrated_prob=float(hit["calibrated_prob"]),
                rank=int(hit["rank"]),
            )
            for hit in record.ranked_hits
        ]
        return FullRankingResult(
            query=BerthSearchQuery(
                query_id=record.query_id,
                vessel_name=str(record.query_params.get("vessel_name", "replay")),
                vessel_loa_m=float(record.query_params.get("vessel_loa_m", 0.0)),
                vessel_beam_m=float(record.query_params.get("vessel_beam_m", 0.0)),
                vessel_draft_m=float(record.query_params.get("vessel_draft_m", 0.0)),
                required_shorepower=str(record.query_params.get("required_shorepower", "")),
                window_start=int(record.query_params.get("window_start", 0)),
                window_end=int(record.query_params.get("window_end", 0)),
                facility_query=str(record.query_params.get("facility_query", "")),
                top_k=record.page_size,
            ),
            generation_id=record.generation_id,
            config_hash=record.config_hash,
            cache_status=ReasonCode.CACHE_HIT,
            status_code=ReasonCode.OK,
            segment_snapshot=seg_snap,
            tombstone_snapshot=tomb_snap,
            segment_digest=record.segment_digest,
            tombstone_digest=record.tombstone_digest,
            ranked_hits=tuple(hits),
            tombstoned_berths=record.tombstoned_at_open,
            physical_candidate_ids=(),
        )

    def _materialize_page(
        self,
        record: SearchReceiptRecord,
        ranking: FullRankingResult,
        cursor: SearchCursor,
        requested_offset: int,
        open_status: str,
    ) -> SearchCursorPage:
        """Slice the frozen list at the cursor offset, withdrawing newly closed berths."""
        active_ptr = self._switch_service.current_pointer()
        hits_by_id = {hit.berth_id: hit for hit in ranking.ranked_hits}
        frozen_ids = record.ranked_berth_ids
        page_size = cursor.page_size

        # Live availability is evaluated against the *current* active view, but the
        # traversal order and offsets always follow the frozen ranking, so a new
        # sounding publication can never re-rank, duplicate, or skip a berth.
        withdrawn: list[str] = []
        page_hits: list[dict[str, Any]] = []
        idx = requested_offset
        while idx < len(frozen_ids) and len(page_hits) < page_size:
            berth_id = frozen_ids[idx]
            idx += 1
            if not self._is_currently_available(berth_id, ranking):
                withdrawn.append(berth_id)
                continue
            hit = hits_by_id.get(berth_id)
            if hit is not None:
                page_hits.append(hit.to_dict())

        next_offset = idx
        has_more = next_offset < len(frozen_ids)
        next_cursor = (
            self._codec.encode(self._build_cursor(record, offset=next_offset))
            if has_more
            else None
        )
        if open_status == ReasonCode.SEARCH_CURSOR_CONTINUED and not has_more:
            status_code = ReasonCode.SEARCH_CURSOR_EXHAUSTED
        else:
            status_code = open_status

        return SearchCursorPage(
            query_id=record.query_id,
            receipt_id=record.receipt_id,
            status_code=status_code,
            generation_id=record.generation_id,
            active_generation_id=active_ptr.active_generation_id,
            lock_version=record.lock_version,
            active_lock_version=active_ptr.lock_version,
            config_hash=record.config_hash,
            page_index=requested_offset // max(1, page_size),
            page_size=page_size,
            offset=requested_offset,
            next_offset=next_offset,
            has_more=has_more,
            list_valid=True,
            ranking_generation_id=record.generation_id,
            hits=tuple(page_hits),
            withdrawn_berths=tuple(withdrawn),
            next_cursor=next_cursor,
            total_ranked=len(frozen_ids),
            total_candidates_checked=record.total_candidates_checked,
            tombstoned_at_open=record.tombstoned_at_open,
        )

    def _is_currently_available(
        self,
        berth_id: str,
        ranking: FullRankingResult,
    ) -> bool:
        """Re-check one frozen berth against the currently active generation view.

        Both dimensions are re-validated against the live active generation:
        physical admission (a new sounding may shrink a berth's usable draft/LOA/
        beam or delete it) and tombstone/shore-power closure for the stay window.
        Order and offset, however, remain governed solely by the frozen list.
        """
        active_ptr = self._switch_service.current_pointer()
        active_seg = self._segment_service.load_generation_snapshot(active_ptr.active_generation_id)
        if active_seg is None:
            return False
        doc = active_seg.docs.get(berth_id)
        if doc is None:
            return False

        query = ranking.query
        planner_policy = self._planner.policy
        keel_margin = float(planner_policy.get("keel_clearance_margin_m", 0.35))
        beam_margin = float(planner_policy.get("beam_clearance_margin_m", 0.25))
        loa_margin = float(planner_policy.get("loa_clearance_margin_m", 0.5))
        if doc.draft_limit_m + 1e-9 < query.vessel_draft_m + keel_margin:
            return False
        if doc.loa_max_m + 1e-9 < query.vessel_loa_m + loa_margin:
            return False
        if doc.beam_max_m + 1e-9 < query.vessel_beam_m + beam_margin:
            return False
        if query.required_shorepower and query.required_shorepower not in doc.shorepower:
            return False

        active_tomb = self._tombstone_service.load_snapshot(active_ptr.active_generation_id)
        open_ids, _ = self._tombstone_service.filter_open_berths(
            snapshot=active_tomb,
            berth_ids=[berth_id],
            window_start=query.window_start,
            window_end=query.window_end,
            required_shorepower=query.required_shorepower or None,
        )
        return berth_id in open_ids

    def _build_cursor(self, record: SearchReceiptRecord, offset: int) -> SearchCursor:
        unsigned = SearchCursor(
            receipt_id=record.receipt_id,
            query_id=record.query_id,
            generation_id=record.generation_id,
            lock_version=record.lock_version,
            config_hash=record.config_hash,
            segment_digest=record.segment_digest,
            tombstone_digest=record.tombstone_digest,
            query_fingerprint=record.query_fingerprint,
            offset=offset,
            page_size=record.page_size,
            signature="",
        )
        return SearchCursor(
            receipt_id=unsigned.receipt_id,
            query_id=unsigned.query_id,
            generation_id=unsigned.generation_id,
            lock_version=unsigned.lock_version,
            config_hash=unsigned.config_hash,
            segment_digest=unsigned.segment_digest,
            tombstone_digest=unsigned.tombstone_digest,
            query_fingerprint=unsigned.query_fingerprint,
            offset=unsigned.offset,
            page_size=unsigned.page_size,
            signature=self._codec.sign(unsigned),
        )
