"""Independent contract and anti-naive tests for M8 resumable search cursors.

Covers the four dispatch requirements:
  1. resumable paging from the last seen position;
  2. mid-flight dredge recall/closure withdraws already-recommended berths;
  3. concurrent sounding publications never duplicate/skip berths and the system
     alone decides when the frozen list is stale;
  4. receipt replay reproduces the exact pre-withdrawal recommendation order.
"""

from __future__ import annotations

import base64
import json
import tempfile
import unittest
from pathlib import Path

from marina_berth_index.berth_delta_stream import BerthDeltaStreamService
from marina_berth_index.berth_query_planner import BerthQueryPlannerService, BerthSearchQuery
from marina_berth_index.core import HarborWalStore, MarinaIndexError, ReasonCode, load_harbor_policy
from marina_berth_index.draft_inverted_seg import DraftInvertedSegService
from marina_berth_index.harbor_atomic_switch import HarborAtomicSwitchService
from marina_berth_index.search_cursor import (
    CursorTokenCodec,
    SearchCursorService,
    build_query_fingerprint,
)
from marina_berth_index.search_cursor.contracts import SearchCursor
from marina_berth_index.shorepower_tombstone import (
    DredgeClosureNotice,
    ShorepowerTombstoneService,
)


def _berth_event(event_id: str, berth_id: str, draft: float = 4.0) -> dict:
    return {
        "event_id": event_id,
        "berth_id": berth_id,
        "pier": f"Pier-{berth_id[0]}",
        "action": "UPSERT",
        "source_tier": "harbor_master",
        "event_epoch": 100,
        "loa_max_m": 30.0,
        "beam_max_m": 8.0,
        "draft_limit_m": draft,
        "shorepower": ["30A", "50A", "3-phase"],
        "facility_tags": ["fuel_dock", "fresh_water"],
        "availability_intervals": [{"start_epoch": 1000, "end_epoch": 9000}],
        "berth_fee_cny_hr": 400.0,
    }


def _query(query_id: str = "Q-1") -> BerthSearchQuery:
    return BerthSearchQuery(
        query_id=query_id,
        vessel_name="MY Aurora",
        vessel_loa_m=20.0,
        vessel_beam_m=6.0,
        vessel_draft_m=3.0,
        required_shorepower="50A",
        window_start=2000,
        window_end=6000,
        facility_query="fuel_dock fresh_water",
        top_k=50,
    )


class _CursorEnv:
    def __init__(self, tmp_dir: Path, berth_count: int = 6) -> None:
        policy, cfg_hash = load_harbor_policy()
        self.store = HarborWalStore(tmp_dir / "cursor.db")
        self.seg_svc = DraftInvertedSegService(self.store)
        self.tomb_svc = ShorepowerTombstoneService(self.store)
        self.switch_svc = HarborAtomicSwitchService(self.store, view_dir=tmp_dir)
        self.planner = BerthQueryPlannerService(
            self.seg_svc, self.tomb_svc, self.switch_svc, policy, cfg_hash
        )
        self.cursor_svc = SearchCursorService(
            planner_service=self.planner,
            segment_service=self.seg_svc,
            tombstone_service=self.tomb_svc,
            switch_service=self.switch_svc,
            store=self.store,
            cursor_secret="unit-test-secret",
        )
        self.cfg_hash = cfg_hash
        events = [
            _berth_event(f"E{i:02d}", f"B-{i:02d}", draft=3.5 + 0.1 * i)
            for i in range(1, berth_count + 1)
        ]
        resolved = BerthDeltaStreamService().ingest_raw_dicts(events).resolved_berths
        seg, _ = self.seg_svc.build_and_persist_generation(1, cfg_hash, resolved)
        tomb = self.tomb_svc.compile_and_persist(1, [])
        self.switch_svc.stage_generation(1, cfg_hash, seg.segment_digest, tomb.tombstone_digest)
        self.switch_svc.publish_generation(1, expected_lock_version=0)

    def publish_generation(
        self,
        gen_id: int,
        notices: list[DredgeClosureNotice] | None = None,
        base_gen: int | None = 1,
    ) -> None:
        base_seg = self.seg_svc.load_generation_snapshot(base_gen) if base_gen else None
        seg, _ = self.seg_svc.build_and_persist_generation(
            generation_id=gen_id,
            config_hash=self.cfg_hash,
            resolved_berths={},
            base_generation_id=base_gen,
        )
        del base_seg
        tomb = self.tomb_svc.compile_and_persist(
            generation_id=gen_id,
            raw_notices=notices or [],
            base_generation_id=base_gen,
        )
        ptr = self.switch_svc.current_pointer()
        self.switch_svc.stage_generation(
            gen_id, self.cfg_hash, seg.segment_digest, tomb.tombstone_digest,
            parent_generation_id=base_gen,
        )
        self.switch_svc.publish_generation(gen_id, expected_lock_version=ptr.lock_version)

    def closure_notice(self, berth_id: str, gen_tag: str) -> DredgeClosureNotice:
        return DredgeClosureNotice(
            notice_id=f"N-{gen_tag}-{berth_id}",
            berth_id=berth_id,
            closure_type="full_berth_closure",
            reason_code="TEST_CLOSURE",
            start_epoch=2000,
            end_epoch=6000,
            shorepower_offline=("30A", "50A", "3-phase"),
            priority=90,
        )


class TestSearchCursorPaging(unittest.TestCase):
    """Requirement 1: dispatchers resume from the exact last-seen position."""

    def test_full_walk_recovers_complete_frozen_order_without_gaps(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _CursorEnv(Path(tmp))
            first = env.cursor_svc.open_search(_query(), page_size=2)
            self.assertEqual(first.status_code, ReasonCode.SEARCH_CURSOR_OPENED)
            self.assertTrue(first.next_cursor)
            self.assertEqual(first.total_ranked, 6)

            collected = [h["berth_id"] for h in first.hits]
            cursor = first.next_cursor
            pages = 1
            while cursor:
                page = env.cursor_svc.continue_search(cursor)
                self.assertEqual(page.status_code in {
                    ReasonCode.SEARCH_CURSOR_CONTINUED,
                    ReasonCode.SEARCH_CURSOR_EXHAUSTED,
                }, True)
                collected.extend(h["berth_id"] for h in page.hits)
                cursor = page.next_cursor
                pages += 1

            self.assertEqual(pages, 3)
            self.assertEqual(len(collected), 6)
            self.assertEqual(len(set(collected)), 6, "paging must never repeat a berth")
            # Frozen order matches a direct full ranking of the active generation.
            direct = [h.berth_id for h in env.planner.rank_full_candidates(_query()).ranked_hits]
            self.assertEqual(collected, direct)

    def test_cursor_offset_advances_by_frozen_positions_not_page_index(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _CursorEnv(Path(tmp))
            first = env.cursor_svc.open_search(_query(), page_size=3)
            second = env.cursor_svc.continue_search(first.next_cursor)
            self.assertEqual(first.offset, 0)
            self.assertEqual(second.offset, 3)
            self.assertEqual(second.next_offset, 6)
            self.assertFalse(second.has_more)
            self.assertEqual(second.status_code, ReasonCode.SEARCH_CURSOR_EXHAUSTED)


class TestMidFlightWithdrawal(unittest.TestCase):
    """Requirement 2: new closures withdraw berths even if they were already recommended."""

    def test_unrecommended_berth_closed_mid_paging_is_withdrawn_not_reshown(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _CursorEnv(Path(tmp))
            first = env.cursor_svc.open_search(_query(), page_size=2)
            frozen_order = env.cursor_svc._receipts.load(first.receipt_id).ranked_berth_ids  # noqa: SLF001
            victim = frozen_order[2]  # next berth the dispatcher has not seen yet

            env.publish_generation(2, notices=[env.closure_notice(victim, "g2")])
            second = env.cursor_svc.continue_search(first.next_cursor)

            self.assertIn(victim, second.withdrawn_berths)
            self.assertTrue(all(h["berth_id"] != victim for h in second.hits))
            # Unaffected berths retain their frozen order; nothing is duplicated.
            walked = [h["berth_id"] for h in first.hits] + [
                h["berth_id"] for h in second.hits
            ]
            cursor = second.next_cursor
            while cursor:
                page = env.cursor_svc.continue_search(cursor)
                walked.extend(h["berth_id"] for h in page.hits)
                cursor = page.next_cursor
            self.assertEqual(len(walked), len(set(walked)))
            self.assertEqual(set(walked), set(frozen_order) - {victim})

    def test_already_recommended_berth_is_flagged_withdrawn_on_later_live_check(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _CursorEnv(Path(tmp))
            first = env.cursor_svc.open_search(_query(), page_size=6)
            self.assertFalse(first.next_cursor, "single full page exhausts the list")
            recommended = [h["berth_id"] for h in first.hits]

            # Close a berth that was already recommended, then re-open a fresh session
            # and confirm live availability filtering removes it from the usable list.
            victim = recommended[1]
            env.publish_generation(2, notices=[env.closure_notice(victim, "g2")])
            reopened = env.cursor_svc.open_search(_query(), page_size=6)
            self.assertNotIn(victim, [h["berth_id"] for h in reopened.hits])
            self.assertIn(victim, reopened.tombstoned_at_open)

    def test_withdrawn_berth_remains_reproducible_via_receipt_replay(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _CursorEnv(Path(tmp))
            first = env.cursor_svc.open_search(_query(), page_size=2)
            receipt_id = first.receipt_id
            frozen_order = env.cursor_svc._receipts.load(receipt_id).ranked_berth_ids  # noqa: SLF001
            victim = frozen_order[2]
            env.publish_generation(2, notices=[env.closure_notice(victim, "g2")])
            env.cursor_svc.continue_search(first.next_cursor)

            replay = env.cursor_svc.replay_receipt(receipt_id, page_index=0, page_size=10)
            self.assertEqual(replay.status_code, ReasonCode.SEARCH_RECEIPT_REPLAYED)
            self.assertEqual(
                [h["berth_id"] for h in replay.hits], list(frozen_order)
            )
            self.assertIn(victim, [h["berth_id"] for h in replay.hits])
            self.assertEqual([h["rank"] for h in replay.hits], list(range(1, 7)))


class TestConcurrentSoundingFencing(unittest.TestCase):
    """Requirement 3: concurrent publications keep valid lists usable; system judges staleness."""

    def test_new_sounding_generation_keeps_original_list_valid_and_order_stable(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _CursorEnv(Path(tmp))
            first = env.cursor_svc.open_search(_query(), page_size=2)
            original_ids = env.cursor_svc._receipts.load(  # noqa: SLF001
                first.receipt_id
            ).ranked_berth_ids

            # A second sounding publication changes the active generation/ranking.
            env.publish_generation(2, notices=[])
            second = env.cursor_svc.continue_search(first.next_cursor)

            self.assertTrue(second.list_valid)
            self.assertEqual(second.ranking_generation_id, first.generation_id)
            self.assertEqual(second.active_generation_id, 2)
            walked = [h["berth_id"] for h in first.hits]
            walked.extend(h["berth_id"] for h in second.hits)
            cursor = second.next_cursor
            while cursor:
                page = env.cursor_svc.continue_search(cursor)
                walked.extend(h["berth_id"] for h in page.hits)
                cursor = page.next_cursor
            self.assertEqual(walked, list(original_ids), "no re-rank, dup, or skip")

    def test_missing_original_snapshot_forces_stale_instead_of_silent_rerank(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _CursorEnv(Path(tmp))
            first = env.cursor_svc.open_search(_query(), page_size=2)
            cursor = first.next_cursor
            import sqlite3

            with sqlite3.connect(env.store.db_path) as conn:
                conn.execute("DELETE FROM harbor_segment_snapshots WHERE generation_id = 1;")
                conn.commit()

            stale = env.cursor_svc.continue_search(cursor)
            self.assertEqual(stale.status_code, ReasonCode.SEARCH_CURSOR_STALE)
            self.assertFalse(stale.list_valid)
            self.assertEqual(stale.hits, ())
            self.assertIsNone(stale.next_cursor)

    def test_rollback_to_original_generation_keeps_continuation_alive(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _CursorEnv(Path(tmp))
            first = env.cursor_svc.open_search(_query(), page_size=2)
            env.publish_generation(2, notices=[])
            ptr = env.switch_svc.current_pointer()
            env.switch_svc.switch_rollback_generation(
                target_generation_id=1, expected_lock_version=ptr.lock_version
            )
            second = env.cursor_svc.continue_search(first.next_cursor)
            self.assertTrue(second.list_valid)
            self.assertEqual(second.ranking_generation_id, 1)

    def test_sounding_that_shrinks_berth_draft_withdraws_it_without_reordering(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _CursorEnv(Path(tmp))
            first = env.cursor_svc.open_search(_query(), page_size=2)
            record = env.cursor_svc._receipts.load(first.receipt_id)  # noqa: SLF001
            victim = record.ranked_berth_ids[2]

            # New sounding UPSERT shrinks the victim's draft below the vessel's admission.
            shrunk = _berth_event("E-SHRINK", victim, draft=2.0)
            resolved = BerthDeltaStreamService().ingest_raw_dicts([shrunk]).resolved_berths
            gen_id = env.switch_svc.allocate_generation_id()
            seg, _ = env.seg_svc.build_and_persist_generation(
                generation_id=gen_id,
                config_hash=env.cfg_hash,
                resolved_berths=resolved,
                base_generation_id=1,
            )
            tomb = env.tomb_svc.compile_and_persist(gen_id, [], base_generation_id=1)
            ptr = env.switch_svc.current_pointer()
            env.switch_svc.stage_generation(
                gen_id, env.cfg_hash, seg.segment_digest, tomb.tombstone_digest,
                parent_generation_id=1,
            )
            env.switch_svc.publish_generation(gen_id, expected_lock_version=ptr.lock_version)

            second = env.cursor_svc.continue_search(first.next_cursor)
            self.assertTrue(second.list_valid, "frozen list stays valid across a new sounding")
            self.assertIn(victim, second.withdrawn_berths)
            self.assertTrue(all(h["berth_id"] != victim for h in second.hits))
            # Replay still shows the victim in its original pre-shrink rank.
            replay = env.cursor_svc.replay_receipt(first.receipt_id, page_index=0, page_size=10)
            self.assertIn(victim, [h["berth_id"] for h in replay.hits])


class TestCursorTokenSecurity(unittest.TestCase):
    def test_roundtrip_preserves_all_fence_fields(self) -> None:
        codec = CursorTokenCodec("secret")
        cursor = SearchCursor(
            receipt_id="SCR-1-abc",
            query_id="Q-1",
            generation_id=1,
            lock_version=3,
            config_hash="cfg",
            segment_digest="seg",
            tombstone_digest="tomb",
            query_fingerprint="fp",
            offset=4,
            page_size=2,
            signature="",
        )
        token = codec.encode(cursor)
        decoded = codec.decode(token)
        self.assertEqual(decoded.receipt_id, cursor.receipt_id)
        self.assertEqual(decoded.offset, 4)
        self.assertEqual(decoded.generation_id, 1)
        self.assertTrue(decoded.signature)

    def test_forged_or_malformed_tokens_are_rejected(self) -> None:
        codec = CursorTokenCodec("secret")
        for bad in ("", "single-piece", "a.b", "../etc.b"):
            with self.assertRaises(MarinaIndexError) as ctx:
                codec.decode(bad)
            self.assertEqual(ctx.exception.reason_code, ReasonCode.SEARCH_CURSOR_INVALID)

        cursor = SearchCursor(
            "r", "q", 1, 1, "c", "s", "t", "f", 0, 2, ""
        )
        good = codec.encode(cursor)
        body, sig = good.split(".")
        with self.assertRaises(MarinaIndexError) as ctx:
            codec.decode(body + "." + ("0" * len(sig)))
        self.assertEqual(ctx.exception.reason_code, ReasonCode.SEARCH_CURSOR_INVALID)

        raw = json.loads(base64.urlsafe_b64decode(body + "=="))
        raw["offset"] = 999
        tampered = base64.urlsafe_b64encode(
            json.dumps(raw, sort_keys=True, separators=(",", ":")).encode()
        ).rstrip(b"=").decode()
        with self.assertRaises(MarinaIndexError):
            codec.decode(tampered + "." + sig)

    def test_distinct_store_secrets_produce_cross_invalid_tokens(self) -> None:
        token = CursorTokenCodec("secret-a").encode(
            SearchCursor("r", "q", 1, 1, "c", "s", "t", "f", 0, 2, "")
        )
        with self.assertRaises(MarinaIndexError) as ctx:
            CursorTokenCodec("secret-b").decode(token)
        self.assertEqual(ctx.exception.reason_code, ReasonCode.SEARCH_CURSOR_INVALID)


class TestReceiptIntegrityAndReplay(unittest.TestCase):
    """Requirement 4: receipts reproduce pre-withdrawal order and resist tampering."""

    def test_replay_does_not_recompute_scores_and_survives_generation_change(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _CursorEnv(Path(tmp))
            opened = env.cursor_svc.open_search(_query(), page_size=2)
            receipt_id = opened.receipt_id
            original_hits = env.cursor_svc._receipts.load(receipt_id).ranked_hits  # noqa: SLF001

            env.publish_generation(2, notices=[env.closure_notice("B-03", "g2")])
            replay = env.cursor_svc.replay_receipt(receipt_id, page_index=0, page_size=10)
            self.assertEqual(
                [h["berth_id"] for h in replay.hits],
                [h["berth_id"] for h in original_hits],
            )
            for replayed, original in zip(replay.hits, original_hits):
                self.assertEqual(replayed["rrf_score"], original["rrf_score"])
                self.assertEqual(replayed["calibrated_prob"], original["calibrated_prob"])
            self.assertEqual(replay.withdrawn_berths, ())

    def test_replay_paging_windows_match_original_pages(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _CursorEnv(Path(tmp))
            opened = env.cursor_svc.open_search(_query(), page_size=2)
            receipt_id = opened.receipt_id
            p0 = env.cursor_svc.replay_receipt(receipt_id, page_index=0, page_size=2)
            p1 = env.cursor_svc.replay_receipt(receipt_id, page_index=1, page_size=2)
            p2 = env.cursor_svc.replay_receipt(receipt_id, page_index=2, page_size=2)
            self.assertEqual([h["berth_id"] for h in p0.hits], [h["berth_id"] for h in opened.hits])
            self.assertTrue(p0.has_more and p1.has_more)
            self.assertFalse(p2.has_more)
            self.assertEqual(p0.next_offset, 2)
            self.assertEqual(p1.next_offset, 4)

    def test_tampered_receipt_row_fails_digest_verification(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _CursorEnv(Path(tmp))
            opened = env.cursor_svc.open_search(_query(), page_size=2)
            record = env.cursor_svc._receipts.load(opened.receipt_id)  # noqa: SLF001
            import sqlite3

            with sqlite3.connect(env.store.db_path) as conn:
                conn.execute(
                    "UPDATE harbor_search_receipts SET ranked_berth_ids = ? WHERE receipt_id = ?;",
                    (json.dumps(["B-09", "B-08"]), opened.receipt_id),
                )
                conn.commit()
            tampered = env.cursor_svc._receipts.load(opened.receipt_id)  # noqa: SLF001
            self.assertFalse(env.cursor_svc._receipts.verify_digest(tampered))  # noqa: SLF001
            with self.assertRaises(MarinaIndexError) as ctx:
                env.cursor_svc.replay_receipt(opened.receipt_id)
            self.assertEqual(ctx.exception.reason_code, ReasonCode.SEARCH_CURSOR_INVALID)
            del record

    def test_unknown_receipt_and_bad_offset_are_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _CursorEnv(Path(tmp))
            with self.assertRaises(MarinaIndexError) as ctx:
                env.cursor_svc.replay_receipt("SCR-1-missing")
            self.assertEqual(ctx.exception.reason_code, ReasonCode.SEARCH_CURSOR_INVALID)

            opened = env.cursor_svc.open_search(_query(), page_size=2)
            # Craft a cursor whose offset exceeds the frozen list length.
            record = env.cursor_svc._receipts.load(opened.receipt_id)  # noqa: SLF001
            over = env.cursor_svc._build_cursor(record, offset=999)  # noqa: SLF001
            token = env.cursor_svc._codec.encode(over)  # noqa: SLF001
            with self.assertRaises(MarinaIndexError) as ctx:
                env.cursor_svc.continue_search(token)
            self.assertEqual(ctx.exception.reason_code, ReasonCode.SEARCH_CURSOR_INVALID)


class TestQueryFingerprint(unittest.TestCase):
    def test_fingerprint_changes_with_ranking_inputs_only(self) -> None:
        base = _query()
        self.assertEqual(build_query_fingerprint(base), build_query_fingerprint(_query()))
        changed = BerthSearchQuery(
            query_id=base.query_id,
            vessel_name=base.vessel_name,
            vessel_loa_m=base.vessel_loa_m,
            vessel_beam_m=base.vessel_beam_m,
            vessel_draft_m=base.vessel_draft_m + 0.5,
            required_shorepower=base.required_shorepower,
            window_start=base.window_start,
            window_end=base.window_end,
            facility_query=base.facility_query,
            top_k=base.top_k,
        )
        self.assertNotEqual(build_query_fingerprint(base), build_query_fingerprint(changed))


if __name__ == "__main__":
    unittest.main()
