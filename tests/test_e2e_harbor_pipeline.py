"""End-to-end pipeline, CLI, HTTP API dispatch, and read-only container tests."""

from __future__ import annotations

import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from marina_berth_index.cli import main as cli_main
from marina_berth_index.core import ReasonCode
from marina_berth_index.pipeline import run_degraded_workflow, run_demo_workflow
from marina_berth_index.server import create_app


class TestE2EHarborPipeline(unittest.TestCase):
    """End-to-end integration tests across all 7 modules, CLI, and HTTP router."""

    def test_demo_workflow_end_to_end_with_sample_data(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            result = run_demo_workflow(state_dir=tmp)
            self.assertEqual(result["mode"], "demo")
            self.assertEqual(result["published_generation_id"], 1)
            self.assertTrue(result["emergency_recall"]["committed"])
            self.assertIn("A-02", result["tombstoned_during_recall"])
            self.assertTrue(result["rollback_receipt"]["committed"])
            self.assertEqual(result["rollback_receipt"]["to_generation_id"], 1)
            self.assertEqual(
                result["search_after_rollback_cache_status"],
                ReasonCode.CACHE_INVALIDATED_GEN_SWITCH,
            )
            self.assertTrue(result["reconciliation"]["verified"])

    def test_degraded_workflow_verifies_all_traps(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            result = run_degraded_workflow(state_dir=tmp)
            self.assertTrue(result["order_invariant_digest_match"])
            self.assertGreaterEqual(result["priority_conflicts_resolved"], 1)
            self.assertGreaterEqual(result["merged_adjacent_intervals"], 2)
            self.assertGreaterEqual(result["dredge_overlap_conflicts"], 1)
            self.assertTrue(result["stale_cas_rejected"])
            self.assertEqual(result["stale_cas_reason"], ReasonCode.STALE_GENERATION_CONFLICT)
            self.assertAlmostEqual(result["extreme_logits_prob_sum"], 1.0, places=6)
            self.assertEqual(result["empty_relevant_count"], 1)

    def test_cli_demo_and_degraded_subcommands(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            buf_demo = io.StringIO()
            with redirect_stdout(buf_demo):
                rc1 = cli_main(["--state-dir", tmp, "demo"])
            self.assertEqual(rc1, 0)
            demo_out = json.loads(buf_demo.getvalue())
            self.assertTrue(demo_out["reconciliation"]["verified"])

            buf_deg = io.StringIO()
            with redirect_stdout(buf_deg):
                rc2 = cli_main(["--state-dir", str(Path(tmp) / "deg"), "degraded"])
            self.assertEqual(rc2, 0)
            deg_out = json.loads(buf_deg.getvalue())
            self.assertTrue(deg_out["stale_cas_rejected"])

    def test_http_router_full_lifecycle(self) -> None:
        sample_dir = Path(__file__).resolve().parents[1] / "sample_data"
        deltas_doc = json.loads((sample_dir / "harbor_berth_deltas.json").read_text(encoding="utf-8"))
        dredge_doc = json.loads((sample_dir / "dredge_closure_notices.json").read_text(encoding="utf-8"))
        queries_doc = json.loads((sample_dir / "vessel_queries_eval.json").read_text(encoding="utf-8"))

        with tempfile.TemporaryDirectory() as tmp:
            app = create_app(state_dir=tmp)

            st, health = app.dispatch("GET", "/healthz")
            self.assertEqual(st, 200)
            self.assertEqual(health["status"], "ok")

            st_routes, routes_doc = app.dispatch("GET", "/routes")
            self.assertEqual(st_routes, 200)
            self.assertGreaterEqual(len(routes_doc["routes"]), 10)

            st_pub, pub_doc = app.dispatch(
                "POST",
                "/api/v1/marina/index/publish",
                {"deltas": deltas_doc["deltas"], "notices": dredge_doc["notices"]},
            )
            self.assertEqual(st_pub, 200)
            gen1 = pub_doc["switch_result"]["active_generation_id"]

            st_search, search_doc = app.dispatch(
                "POST",
                "/api/v1/marina/search",
                queries_doc["queries"][0],
            )
            self.assertEqual(st_search, 200)
            self.assertGreaterEqual(len(search_doc["hits"]), 1)

            st_recall, recall_doc = app.dispatch(
                "POST",
                "/api/v1/marina/dredge/recall",
                dredge_doc["emergency_dredge_batch"],
            )
            self.assertEqual(st_recall, 200)
            self.assertTrue(recall_doc["committed"])

            st_rb, rb_doc = app.dispatch(
                "POST",
                "/api/v1/marina/rollback",
                {"target_generation_id": gen1, "reason": "Channel cleared"},
            )
            self.assertEqual(st_rb, 200)
            self.assertEqual(rb_doc["to_generation_id"], gen1)

            st_rec, rec_doc = app.dispatch("POST", "/api/v1/marina/reconcile", {})
            self.assertEqual(st_rec, 200)
            self.assertTrue(rec_doc["verified"])

    def test_http_router_resumable_search_open_continue_replay(self) -> None:
        sample_dir = Path(__file__).resolve().parents[1] / "sample_data"
        deltas_doc = json.loads((sample_dir / "harbor_berth_deltas.json").read_text(encoding="utf-8"))
        dredge_doc = json.loads((sample_dir / "dredge_closure_notices.json").read_text(encoding="utf-8"))
        queries_doc = json.loads((sample_dir / "vessel_queries_eval.json").read_text(encoding="utf-8"))
        query = dict(queries_doc["queries"][0])
        query["page_size"] = 1

        with tempfile.TemporaryDirectory() as tmp:
            app = create_app(state_dir=tmp)
            app.dispatch(
                "POST",
                "/api/v1/marina/index/publish",
                {"deltas": deltas_doc["deltas"], "notices": dredge_doc["notices"]},
            )

            st_open, opened = app.dispatch("POST", "/api/v1/marina/search/open", query)
            self.assertEqual(st_open, 200)
            self.assertEqual(opened["status_code"], ReasonCode.SEARCH_CURSOR_OPENED)
            self.assertTrue(opened["next_cursor"])
            self.assertGreaterEqual(opened["total_ranked"], 2)

            # Mid-flight emergency recall withdraws the affected berth on continuation.
            st_recall, recall_doc = app.dispatch(
                "POST",
                "/api/v1/marina/dredge/recall",
                dredge_doc["emergency_dredge_batch"],
            )
            self.assertEqual(st_recall, 200)
            self.assertTrue(recall_doc["committed"])

            st_cont, continued = app.dispatch(
                "POST",
                "/api/v1/marina/search/continue",
                {"cursor": opened["next_cursor"]},
            )
            self.assertEqual(st_cont, 200)
            self.assertEqual(continued["ranking_generation_id"], opened["generation_id"])
            self.assertEqual(continued["active_generation_id"], recall_doc["to_generation_id"])

            # Walk the entire cursor chain; the live usable list must never repeat a
            # berth and must exclude every recalled berth that was open at first search.
            live_ids = [hit["berth_id"] for hit in opened["hits"]]
            live_ids.extend(hit["berth_id"] for hit in continued["hits"])
            next_cursor = continued["next_cursor"]
            while next_cursor:
                st_more, more = app.dispatch(
                    "POST", "/api/v1/marina/search/continue", {"cursor": next_cursor}
                )
                self.assertEqual(st_more, 200)
                live_ids.extend(hit["berth_id"] for hit in more["hits"])
                next_cursor = more["next_cursor"]
            self.assertEqual(len(live_ids), len(set(live_ids)), "cursor walk must not duplicate berths")
            for withdrawn in recall_doc["affected_berths"]:
                self.assertNotIn(withdrawn, live_ids)

            # Replay still reproduces every originally recommended berth in order.
            st_rep, replay = app.dispatch(
                "POST",
                "/api/v1/marina/search/replay",
                {"receipt_id": opened["receipt_id"], "page_index": 0, "page_size": 50},
            )
            self.assertEqual(st_rep, 200)
            self.assertEqual(replay["status_code"], ReasonCode.SEARCH_RECEIPT_REPLAYED)
            replay_ids = [hit["berth_id"] for hit in replay["hits"]]
            # Replay freezes the full open-time list and keeps deterministic ranks.
            self.assertEqual(len(replay_ids), replay["total_ranked"])
            self.assertEqual([hit["rank"] for hit in replay["hits"]], list(range(1, len(replay_ids) + 1)))
            self.assertGreaterEqual(len(replay_ids), len(live_ids))
            # The recalled berth that was open at first-search time stays in the replay,
            # even though continuation removed it from the live usable list.
            self.assertIn("A-02", replay_ids)
            self.assertNotIn("A-02", live_ids)

            # Forged token is rejected with HTTP 400.
            st_bad, bad = app.dispatch(
                "POST", "/api/v1/marina/search/continue", {"cursor": "malformed"}
            )
            self.assertEqual(st_bad, 400)
            self.assertEqual(bad["error"], ReasonCode.SEARCH_CURSOR_INVALID)

    def test_http_router_conflict_and_error_codes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            app = create_app(state_dir=tmp)
            st_404, err_404 = app.dispatch("GET", "/api/v1/marina/unknown")
            self.assertEqual(st_404, 404)
            self.assertEqual(err_404["error"], "ROUTE_NOT_FOUND")

            st_400, err_400 = app.dispatch("POST", "/api/v1/marina/rollback", {"target_generation_id": 888})
            self.assertEqual(st_400, 400)
            self.assertEqual(err_400["error"], ReasonCode.ROLLBACK_TARGET_NOT_FOUND)

    def test_read_only_workdir_fallback_uses_tmp_state_dir(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            old_env = os.environ.get("MARINA_STATE_DIR")
            os.environ["MARINA_STATE_DIR"] = str(Path(tmp) / "ro_state")
            try:
                res = run_demo_workflow()
                self.assertTrue(res["reconciliation"]["verified"])
                self.assertTrue((Path(tmp) / "ro_state" / "harbor_index.db").is_file())
            finally:
                if old_env is None:
                    os.environ.pop("MARINA_STATE_DIR", None)
                else:
                    os.environ["MARINA_STATE_DIR"] = old_env


if __name__ == "__main__":
    unittest.main()
