import json
import tempfile
import threading
import unittest
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from greenback.channel import ChannelTransport
from greenback.httpapi import build_server
from greenback.service import ConflictError, Service, ValidationError
from peer import build_server as build_peer

ROOT = Path(__file__).resolve().parents[1]
AT = "2027-02-01T10:10:00+08:00"


def canonical_plan(service: Service, **overrides):
    payload = {
        "id": "PLAN-17-RB",
        "rebook_id": "RB-17",
        "buyer_id": "BX-01",
        "channel_request_id": "rebook-17",
        "release_request_id": "release-17",
        "legs": [
            {"leg_id": "NEW-M", "offer_id": "S-M2", "qty": 740},
            {"leg_id": "NEW-E", "offer_id": "S-E2", "qty": 40},
        ],
        "takeovers": [{"reservation_id": "OLD-M", "qty": 780}],
        "at": AT,
    }
    payload.update(overrides)
    return service.create_plan(payload)


class SeedAndQueryTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.service = Service(Path(self.tmp.name) / "test.sqlite3", channel_base=None)
        self.service.seed_demo()

    def tearDown(self):
        self.service.close()
        self.tmp.cleanup()

    def test_impacted_old_reservation_is_not_reliable(self):
        board = self.service.delivery_board()
        noon = next(w for w in board["windows"] if w["window"] == "noon")
        self.assertEqual(noon["reliable_kwh"], 0)
        late = next(w for w in board["windows"] if w["window"] == "late")
        self.assertEqual(late["reliable_kwh"], 500)
        gaps = {(g["buyer_id"], g.get("window")): g for g in board["gaps"] if g.get("window")}
        self.assertEqual(gaps[("BX-01", "noon")]["owed_kwh"], 500)
        group_gap = next(g for g in board["gaps"] if g.get("type") == "group_min_total" and g["buyer_id"] == "BX-01")
        self.assertEqual(group_gap["owed_kwh"], 750)

        view = self.service.customer_view("P-17")
        statuses = {c["id"]: c["status"] for c in view["commitments"]}
        self.assertEqual(statuses, {"OLD-M": "revoked", "OLD-E": "active"})

    def test_plan_constraints_and_authorization(self):
        plan = canonical_plan(self.service)
        evaluation = plan["evaluation"]
        self.assertTrue(evaluation["hard_valid"], evaluation["violations"])
        self.assertTrue(evaluation["capacity_available"], evaluation["capacity_conflicts"])
        self.assertEqual(evaluation["total_kwh"], 1280)
        self.assertGreaterEqual(evaluation["green_permyriad_actual"], 6000)
        self.assertFalse(evaluation["change"]["within_authorization"])
        self.assertEqual(evaluation["change"]["delta_cents"], 5620)

    def test_hard_constraint_violation_rejected(self):
        with self.assertRaises(ValidationError) as ctx:
            self.service.create_plan({
                "buyer_id": "BX-01",
                "legs": [{"leg_id": "BAD", "offer_id": "S-M2", "qty": 500}],
                "at": AT,
            })
        codes = {v["code"] for v in ctx.exception.details["evaluation"]["violations"]}
        self.assertIn("group_min_total", codes)


class LocalHoldTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.service = Service(":memory:", channel_base=None)
        self.service.seed_demo()

    def tearDown(self):
        self.service.close()
        self.tmp.cleanup()

    def test_unsubmitted_hold_blocks_and_can_release(self):
        before = next(o for o in self.service.availability("noon")["offers"] if o["offer_id"] == "S-M2")
        self.assertEqual(before["available_kwh"], 750)
        plan = self.service.create_plan({
            "id": "HOLD-1", "buyer_id": "BX-02", "hold": True,
            "legs": [{"leg_id": "HOLD-M", "offer_id": "S-M2", "qty": 300}],
            "at": AT,
        })
        self.assertEqual(plan["reservations"][0]["status"], "hold")
        after = next(o for o in self.service.availability("noon")["offers"] if o["offer_id"] == "S-M2")
        self.assertEqual(after["available_kwh"], 450)
        released = self.service.release_local_hold("HOLD-M")
        self.assertEqual(released["status"], "released")
        final = next(o for o in self.service.availability("noon")["offers"] if o["offer_id"] == "S-M2")
        self.assertEqual(final["available_kwh"], 750)

    def test_expired_plan_cannot_confirm(self):
        plan = self.service.create_plan({
            "id": "EXP-1", "buyer_id": "BX-02",
            "expires_at": "2027-02-01T09:30:00+08:00",
            "legs": [{"leg_id": "EXP-M", "offer_id": "S-M2", "qty": 300}],
            "at": "2027-02-01T09:10:00+08:00",
        })
        with self.assertRaises(ConflictError):
            self.service.confirm_plan(plan["id"], {"at": "2027-02-01T09:31:00+08:00"})


class PeerRebookingTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Path(self.tmp.name) / "flow.sqlite3"
        self.peer = build_peer(ROOT / "data" / "peer.json", 0)
        self.peer_thread = threading.Thread(target=self.peer.serve_forever, daemon=True)
        self.peer_thread.start()
        self.base = f"http://127.0.0.1:{self.peer.server_address[1]}"
        self.service = Service(self.db, transport=ChannelTransport(self.base))
        self.service.seed_demo()

    def tearDown(self):
        self.service.close()
        self.peer.shutdown()
        self.peer.server_close()
        self.peer_thread.join(timeout=3)
        self.tmp.cleanup()

    def test_dropped_reply_declines_one_leg_then_cleanup_releases_other(self):
        canonical_plan(self.service)
        confirmed = self.service.confirm_plan("PLAN-17-RB", {"customer_id": "BX-01", "at": AT})
        self.assertIn(confirmed["status"], ("confirmed", "channel_unknown"))
        reserve_request = self.service.get_channel_request("rebook-17")
        self.assertEqual(reserve_request["status"], "unknown")
        self.assertEqual(self.service.get_rebook("RB-17")["status"], "unknown_in_flight")
        retry = self.service.confirm_plan("PLAN-17-RB", {"customer_id": "BX-01", "at": AT})
        self.assertTrue(retry.get("idempotent_replay"))

        polled = self.service.poll_request("rebook-17")
        self.assertEqual(polled["status"], "declined")
        rebook = self.service.get_rebook("RB-17")
        self.assertEqual(rebook["status"], "needs_cleanup")
        statuses = {leg["leg_id"]: leg["status"] for leg in rebook["legs"]}
        self.assertEqual(statuses, {"NEW-M": "accepted", "NEW-E": "declined"})

        # Original unaffected promise is still the customer/delivery commitment.
        active = self.service.list_commitments("BX-01")
        self.assertEqual([c["id"] for c in active], ["OLD-E"])

        cancelled = self.service.cancel_rebook("RB-17", {"actor": "trader"})
        self.assertEqual(cancelled["status"], "cleanup_pending")
        release_request = self.service.get_channel_request("release-17")
        self.assertEqual(release_request["body"], {
            "action": "release", "reservation_ids": ["NEW-M"]
        })
        self.assertEqual(release_request["status"], "pending")

        release_result = self.service.poll_request("release-17")
        self.assertEqual(release_result["status"], "accepted")
        final = self.service.get_rebook("RB-17")
        self.assertEqual(final["status"], "cancelled")
        self.assertEqual({l["leg_id"]: l["status"] for l in final["legs"]}, {
            "NEW-M": "released", "NEW-E": "declined"
        })
        # Only OLD-E remains occupied externally.
        occupancy = self.service.list_occupancy(external_only=True)
        self.assertEqual([r["leg_id"] for r in occupancy["external_occupied_or_uncertain"]], ["OLD-E"])

    def test_restart_recovers_unknown_and_pending_requests(self):
        canonical_plan(self.service)
        self.service.confirm_plan("PLAN-17-RB", {"customer_id": "BX-01", "at": AT})
        self.assertEqual(self.service.get_channel_request("rebook-17")["status"], "unknown")
        self.service.close()

        restarted = Service(self.db, transport=ChannelTransport(self.base))
        result = restarted.recover_pending()
        self.assertTrue(any(r["id"] == "rebook-17" and r["status"] == "declined" for r in result["requests"]))
        self.assertEqual(restarted.get_rebook("RB-17")["status"], "needs_cleanup")

        restarted.cancel_rebook("RB-17", {"actor": "trader"})
        self.assertEqual(restarted.get_channel_request("release-17")["status"], "pending")
        restarted.close()

        second = Service(self.db, transport=ChannelTransport(self.base))
        second.recover_pending()
        self.assertEqual(second.get_channel_request("release-17")["status"], "accepted")
        self.assertEqual(second.get_rebook("RB-17")["status"], "cancelled")
        second.close()
        self.service = Service(self.db, transport=ChannelTransport(self.base))

    def test_stale_limit_facts_require_refresh(self):
        plan = canonical_plan(self.service)
        old_token = plan["basis_token"]
        self.service.ingest_limit({
            "id": "RL-E2-TEST", "route": "R-E", "revision": 99,
            "reported": AT, "windows": {"noon": 900, "late": 900},
            "cents_per_kwh": 6, "impacted": [],
        })
        with self.assertRaises(ConflictError) as ctx:
            self.service.confirm_plan(plan["id"], {"basis_token": old_token, "at": AT})
        self.assertEqual(ctx.exception.details["code"], "stale_basis")
        refreshed = self.service.refresh_plan(plan["id"], {"at": AT})
        self.assertNotEqual(refreshed["basis_token"], old_token)
        # Do not dispatch in this assertion.
        self.service.auto_dispatch = False
        confirmed = self.service.confirm_plan(plan["id"], {"basis_token": refreshed["basis_token"], "customer_id": "BX-01", "at": AT})
        self.assertEqual(confirmed["status"], "confirmed")
        self.service.auto_dispatch = False

    def test_cancel_requires_refreshed_basis_after_facts_change(self):
        canonical_plan(self.service)
        self.service.confirm_plan("PLAN-17-RB", {"customer_id": "BX-01", "at": AT})
        self.service.poll_request("rebook-17")
        self.service.ingest_limit({
            "id": "RL-E3-STALE", "route": "R-E", "revision": 100,
            "reported": AT, "windows": {"noon": 900, "late": 900},
            "cents_per_kwh": 7, "impacted": [],
        })
        with self.assertRaises(ConflictError) as ctx:
            self.service.cancel_rebook("RB-17", {})
        self.assertEqual(ctx.exception.details["code"], "stale_approval")
        current = self.service.evaluate_plan("PLAN-17-RB", AT)
        cancelled = self.service.cancel_rebook("RB-17", {"basis_token": current["basis_token"]})
        self.assertIn(cancelled["status"], ("cleanup_pending", "cleanup_in_flight"))


class ConcurrencyTest(unittest.TestCase):
    class FakeTransport:
        base_url = "fake://channel"

        def post(self, path, body):
            return 200, {"legs": [{"leg_id": leg["leg_id"], "status": "accepted"} for leg in body["legs"]]}, None

        def get(self, path):
            return 404, None, "HTTP 404"

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.service = Service(Path(self.tmp.name) / "concurrency.sqlite3", transport=self.FakeTransport())
        self.service.seed_demo()
        for idx in (1, 2):
            self.service.upsert_buyer({
                "id": f"C-{idx}", "company": f"并发企业{idx}", "purchase": f"P-C{idx}",
                "windows": [{"id": "noon", "start": "2027-02-01T12:00:00+08:00",
                             "end": "2027-02-01T13:00:00+08:00", "min": 450, "max": 600}],
                "groups": [], "green_permyriad": 0, "budget_cents": 10_000_000,
            })
            self.service.create_plan({
                "id": f"PLAN-C{idx}", "buyer_id": f"C-{idx}",
                "legs": [{"leg_id": f"LEG-C{idx}", "offer_id": "S-M2", "qty": 500}],
                "at": AT,
            })

    def tearDown(self):
        self.service.close()
        self.tmp.cleanup()

    def test_only_one_overlapping_confirmation_oversells(self):
        barrier = threading.Barrier(2)
        outcomes = []

        def confirm(idx):
            barrier.wait()
            try:
                result = self.service.confirm_plan(f"PLAN-C{idx}", {"customer_id": f"C-{idx}", "at": AT})
                outcomes.append((idx, "ok", result["status"]))
            except ConflictError as exc:
                outcomes.append((idx, "conflict", exc.message))

        threads = [threading.Thread(target=confirm, args=(i,)) for i in (1, 2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)
        statuses = {idx: kind for idx, kind, _ in outcomes}
        self.assertEqual(set(statuses.values()), {"ok", "conflict"})
        committed = self.service.list_commitments()
        self.assertEqual(sum(c["qty"] for c in committed if c["offer_id"] == "S-M2"), 500)


class HttpApiTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.service = Service(Path(self.tmp.name) / "http.sqlite3", channel_base=None)
        self.server = build_server("127.0.0.1", 0, service=self.service)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.server.server_address[1]}"

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)
        self.service.close()
        self.tmp.cleanup()

    def request(self, method, path, payload=None):
        data = None if payload is None else json.dumps(payload).encode()
        req = Request(self.base + path, data=data, method=method,
                      headers={"Content-Type": "application/json"})
        try:
            with urlopen(req, timeout=5) as response:
                return response.status, json.loads(response.read().decode())
        except HTTPError as exc:
            return exc.code, json.loads(exc.read().decode())

    def test_health_seed_and_delivery_routes(self):
        status, body = self.request("GET", "/health")
        self.assertEqual(status, 200)
        status, seeded = self.request("POST", "/admin/seed", {"reset": True})
        self.assertEqual(status, 200, seeded)
        self.assertTrue(seeded["seeded"])
        status, delivery = self.request("GET", "/delivery?window=noon")
        self.assertEqual(status, 200)
        self.assertIn("windows", delivery)
        status, view = self.request("GET", "/customers/P-17/trace")
        self.assertEqual(status, 200)
        self.assertEqual(view["buyer"]["id"], "BX-01")


if __name__ == "__main__":
    unittest.main()
