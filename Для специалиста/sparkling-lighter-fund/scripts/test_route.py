"""The Sparkling route against a real local socket. No network, keys or orders."""

import asyncio
import http
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import lighter
import websockets
from websockets.asyncio.server import serve

import route
import sparkling_lighter
import test_stream as base
from feed import NotReady, Rejected, UnknownOutcome
from fund_config import API
from sparkling_lighter import GroupOrder, RoutedClient, connect
from sparkling_terms import NETWORK

TOKEN = "t" * 43
HASH = "ab" * 40


class Service:
    """Answers like lighter-trade. `replies`: a dict, None for silence, or "drop"."""

    def __init__(self):
        self.seen, self.replies, self.headers = [], [], []
        self.status = dict(account=base.ACCOUNT, ready=True, fees=dict(perp=dict(maker=50, taker=50)))

    async def __aenter__(self):
        self.server = await serve(self.talk, "127.0.0.1", 0, process_request=self.http)
        self.port = self.server.sockets[0].getsockname()[1]
        self.url = f"ws://127.0.0.1:{self.port}/v1/ws"
        return self

    async def __aexit__(self, *_):
        self.server.close()
        await self.server.wait_closed()

    def http(self, connection, req):
        self.headers.append(req.headers.get("Authorization"))
        if req.headers.get("Authorization") != f"Bearer {TOKEN}":
            return connection.respond(http.HTTPStatus.UNAUTHORIZED, "{}")
        if req.path == "/v1/status":
            return connection.respond(http.HTTPStatus.OK, json.dumps(self.status))

    async def talk(self, ws):
        async for raw in ws:
            message = json.loads(raw)
            self.seen.append(message)
            reply = self.replies.pop(0) if self.replies else dict(status=200, outcome="accepted", hashes=[HASH])
            if reply == "drop":
                await ws.close()
                return
            if callable(reply):
                reply = await reply()
            if reply is not None:
                await ws.send(json.dumps({"id": message["id"], **reply}))


class Case(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.service = await self.enterAsyncContext(Service()) if hasattr(self, "enterAsyncContext") else await Service().__aenter__()


class Transport(Case):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.path = Path(self.tmp.name) / "route.json"
        self.r = route.Route(self.service.url, TOKEN, self.path)
        self.addAsyncCleanup(self.r.close)
        await self.r.start(5)

    def saved(self):
        return json.loads(self.path.read_text())

    async def test_accepted_leaves_no_trace(self):
        self.assertEqual((await self.r.send({"type": "orders"}))["hashes"], [HASH])
        self.assertEqual((self.r.unresolved, self.saved()), ({}, {}))

    async def test_refusals_are_not_sent_and_not_kept(self):
        for reply, error in (
            (dict(status=422, outcome="rejected", code=21700), Rejected),
            (dict(status=503, error="busy"), route.Busy),
            (dict(status=429, error="rate_limited"), route.Busy),
            (dict(status=409, error="closed", reason="key_expired"), route.RouteClosed),
            (dict(status=400, error="invalid_request", message="x"), ValueError),
        ):
            self.service.replies = [reply]
            with self.subTest(reply), self.assertRaises(error) as caught:
                await self.r.send({"type": "orders"})
            self.assertEqual(self.r.unresolved, {})
            if error is route.RouteClosed:
                self.assertEqual(caught.exception.reason, "key_expired")

    async def test_unknown_survives_a_restart(self):
        until = int(time.time() * 1000) + 600_000
        for reply in (dict(status=504, outcome="unknown", hashes=[HASH], expiresAt=until), dict(status=500, error="internal_error")):
            self.service.replies = [reply]
            with self.assertRaises(UnknownOutcome):
                await self.r.send({"type": "orders"}, note=dict(client_order_indices=[5]))
        again = route.Route(self.service.url, TOKEN, self.path)
        self.assertEqual(len(again.unresolved), 2)
        self.assertIn(until, [row.get("expires_at") for row in again.unresolved.values()])

    async def test_a_lost_connection_is_unknown_and_comes_back(self):
        self.service.replies = ["drop"]
        with self.assertRaises(UnknownOutcome):
            await self.r.send({"type": "orders"})
        self.assertEqual(len(self.r.unresolved), 1)
        with self.assertRaises(route.Busy):
            await self.r.send({"type": "orders"})  # not connected: nothing sent, nothing kept
        self.assertEqual((len(self.r.unresolved), len(self.service.seen)), (1, 1))
        await asyncio.wait_for(self.r.ready.wait(), 5)
        self.assertEqual((await self.r.send({"type": "orders"}))["status"], 200)
        self.assertEqual(len(self.service.seen), 2)  # the lost one was not repeated

    async def test_silence_is_unknown_but_a_lost_cancel_is_not_kept(self):
        self.service.replies = [None, None]
        with patch.object(route, "REPLY_TIMEOUT", 0.05):
            for repeatable, kept in ((True, 0), (False, 1)):
                with self.assertRaises(UnknownOutcome):
                    await self.r.send({"type": "orders"}, repeatable=repeatable)
                self.assertEqual(len(self.r.unresolved), kept)

    async def test_an_answer_after_the_caller_gave_up_settles_it(self):
        gate = asyncio.Event()

        async def late():
            await gate.wait()
            return dict(status=200, outcome="accepted", hashes=[HASH])

        self.service.replies = [late]
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(self.r.send({"type": "orders"}), 0.1)
        self.assertEqual(len(self.r.unresolved), 1)
        gate.set()
        for _ in range(100):
            if not self.r.unresolved:
                break
            await asyncio.sleep(0.01)
        self.assertEqual(self.r.unresolved, {})

    async def test_what_cannot_be_encoded_is_not_journalled(self):
        with self.assertRaises((TypeError, ValueError)):
            await self.r.send({"type": "orders", "ops": [object()]})
        self.assertFalse(self.path.exists())

    async def test_reconcile(self):
        now = int(time.time() * 1000)
        old = now - route.UNKNOWN_FOR_MS - 1000
        rows = {
            "done": dict(sent_at=now, hashes=["a"], expires_at=now + 1000),
            "failed": dict(sent_at=now, hashes=["f"]),
            "young": dict(sent_at=now, hashes=["m"], expires_at=now + 600_000),
            "expired": dict(sent_at=old, hashes=["m"], expires_at=now - 61_000),
            "just": dict(sent_at=old, hashes=["m"], expires_at=now - 1_000),
            "mute": dict(sent_at=now),
            "check": dict(sent_at=old),
            "offline": dict(sent_at=old, hashes=["?"]),
            "mixed": dict(sent_at=old, hashes=["a", "f"]),
        }
        self.r.journal.rows = rows
        states = {"a": "executed", "f": "failed", "m": "missing", "?": None}
        with patch.object(route, "lookup", side_effect=states.get):
            done = await self.r.reconcile()
        self.assertEqual({k: v["outcome"] for k, v in done.items()},
                         dict(done="executed", failed="failed", expired="expired", check="check", mixed="check"))
        self.assertEqual(set(self.r.unresolved), {"young", "just", "mute", "offline"})

    async def test_lookup(self):
        for answer, state in (
            (dict(code=200, hash="x", status=2), "executed"), (dict(code=200, hash="x", status=0), "failed"),
            (dict(code=200, hash="x", status=1), None), (dict(code=200, hash="y", status=2), None),
            (dict(code=21500), "missing"), (dict(code=29500), None), ([], None),
        ):
            with patch.object(route, "request", return_value=answer):
                self.assertEqual(route.lookup("x"), state)
        with patch.object(route, "request", side_effect=OSError):
            self.assertIsNone(route.lookup("x"))


class Settings(Case):
    def file(self, **fields):
        path = Path(self.tmp.name) / "route.env"
        path.write_text("".join(f"{k}={v}\n" for k, v in dict(dict(LIGHTER_NETWORK=NETWORK), **fields).items()))
        path.chmod(0o600)
        return path

    async def test_token_goes_only_to_a_checked_address(self):
        for url in ("http://a/v1/ws", "ws://lighter.more.tech/v1/ws", "wss://u:p@a/v1/ws", "wss://a/v1/ws?x=1", "wss://a/other"):
            with self.subTest(url), self.assertRaises(ValueError):
                route.route_credentials(self.file(SPARKLING_TRADE_TOKEN=TOKEN, SPARKLING_TRADE_URL=url))
        with self.assertRaises(ValueError) as caught:
            route.route_credentials(self.file(SPARKLING_TRADE_TOKEN="bad token", SPARKLING_TRADE_URL="wss://a/v1/ws"))
        self.assertNotIn("bad token", str(caught.exception))

    async def test_saved_privately_and_read_back(self):
        path = Path(self.tmp.name) / "new" / "route.env"
        for token in (TOKEN, "u" * 43):
            route.save_token(token, self.service.url, path)
            self.assertEqual(route.route_credentials(path), (self.service.url, token))
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)

    async def test_status_must_match_the_account_and_the_fee(self):
        status = await asyncio.to_thread(route.service_status, self.service.url, TOKEN)
        route.check_service(status, base.ACCOUNT)
        for bad in (dict(status, account=1), dict(status, fees=dict(perp=dict(maker=51, taker=50))), dict(status, fees={}), []):
            with self.subTest(bad), self.assertRaises(RuntimeError):
                route.check_service(bad, base.ACCOUNT)
        with self.assertRaisesRegex(RuntimeError, "token"):
            await asyncio.to_thread(route.service_status, self.service.url, "w" * 43)

    async def test_no_token_never_means_direct(self):
        env = Path(self.tmp.name) / "key.env"
        env.write_text(f"LIGHTER_NETWORK={NETWORK}\nLIGHTER_ACCOUNT_INDEX=1\nLIGHTER_API_KEY_INDEX=5\nLIGHTER_API_PRIVATE_KEY=x\n")
        env.chmod(0o600)
        with patch.object(sparkling_lighter, "SignerClient", side_effect=AssertionError("direct client")):
            with self.assertRaisesRegex(RuntimeError, "--token"):
                await connect(env, route_file=Path(self.tmp.name) / "none.env")
            with self.assertRaises(ValueError):
                await connect(env, route="auto")


class Client(Case):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        base.seed_policy(self.tmp.name)
        self.ws = base.Socket()
        for name, kw in {
            "sparkling_lighter.request": dict(side_effect=base.fake), "feed.recover": dict(return_value=([], [])),
            "feed.connect": dict(return_value=self.ws),
            "lighter.api.transaction_api.TransactionApi.send_tx": dict(side_effect=AssertionError("REST trade")),
        }.items():
            mock = patch(name, **kw)
            mock.start()
            self.addCleanup(mock.stop)
        key, _, _ = lighter.create_api_key()
        self.c = self.ws.client = RoutedClient(url=API, account_index=base.ACCOUNT, api_private_keys={base.SLOT: key})
        self.addAsyncCleanup(self.c.close)
        await asyncio.wait_for(self.c.start([0], self.tmp.name), 5)
        self.assertFalse(self.c.trading_ready)  # no service yet
        await self.c.start_route(self.service.url, TOKEN)
        self.order = dict(market_index=0, client_order_index=123, base_amount=100, price=300000, is_ask=False, order_type=0, time_in_force=1)

    def sent(self):
        self.assertEqual(self.ws.commands, [], "nothing goes to Lighter directly")
        return [{k: v for k, v in m.items() if k != "id"} for m in self.service.seen]

    async def test_every_method_goes_to_the_service(self):
        c = self.c
        self.assertTrue(c.trading_ready)
        tx, response, error = await c.create_order(**self.order)
        self.assertEqual((tx, error, response.tx_hash, response.volume_quota_remaining), (None, None, HASH, -1))
        await c.create_market_order(0, 124, 100, 300000, True, reduce_only=True)
        big = 12103424247893083
        await c.modify_order(0, big, 7, 8, 9)
        await c.cancel_order(0, big)
        await c.cancel_all_orders(c.CANCEL_ALL_TIF_IMMEDIATE, 0, cancel_all_market_index=0)
        await c.update_leverage(0, c.ISOLATED_MARGIN_MODE, 5)
        await c.update_margin(0, 2.5, c.ISOLATED_MARGIN_ADD_COLLATERAL)
        await c.dead_man(30000, [0])
        leg = dict(market_index=0, client_order_index=125, base_amount=0, price=1, is_ask=True, order_type=2, time_in_force=0, reduce_only=True, trigger_price=2)
        await c.create_grouped_orders(c.GROUPING_TYPE_ONE_TRIGGERS_THE_OTHER, [GroupOrder(**self.order), GroupOrder(**leg)])
        plain = dict(market=0, clientOrderIndex=123, baseAmount=100, price=300000, isAsk=False, orderType=0, timeInForce=1, reduceOnly=False, triggerPrice=0)
        ops = lambda *o: dict(type="orders", ops=list(o))
        self.assertEqual(self.sent(), [
            ops(dict(op="create", **plain)),
            ops(dict(plain, op="create", clientOrderIndex=124, isAsk=True, orderType=1, timeInForce=0, reduceOnly=True, orderExpiry=0)),
            ops(dict(op="modify", market=0, orderIndex=str(big), baseAmount=7, price=8, triggerPrice=9)),
            ops(dict(op="cancel", market=0, orderIndex=str(big))),
            dict(type="cancel-all", market=0),
            ops(dict(op="leverage", market=0, fraction=2000, marginMode="isolated")),
            ops(dict(op="margin", market=0, usdcAmount=2500000, direction="add")),
            {"type": "dead-man", "timeoutMs": 30000, "markets": [0]},
            ops(dict(op="group", type="oto", orders=[plain, dict(market=0, clientOrderIndex=125, baseAmount=0, price=1, isAsk=True, orderType=2, timeInForce=0, reduceOnly=True, triggerPrice=2)])),
        ])

    async def test_after_unknown_orders_wait_and_cancels_pass(self):
        self.service.replies = ["drop"]
        with self.assertRaises(UnknownOutcome):
            await self.c.create_order(**self.order)
        await asyncio.wait_for(self.c.route.ready.wait(), 5)
        self.assertFalse(self.c.trading_ready)
        self.assertEqual([r["client_order_indices"] for r in self.c.unresolved.values()], [[123]])
        with self.assertRaises(UnknownOutcome):
            await self.c.create_order(**self.order)
        await self.c.cancel_order(0, 5)
        self.assertEqual(len(self.sent()), 2)
        self.assertFalse(await self.c.reconcile_pending())
        key = next(iter(self.c.route.journal.rows))
        self.c.route.journal.rows[key]["sent_at"] -= route.UNKNOWN_FOR_MS + 1000
        self.assertTrue(await self.c.reconcile_pending())
        self.assertEqual(self.c.route_outcomes[key]["outcome"], "check")
        self.assertTrue(self.c.trading_ready)

    async def test_what_the_service_sets_is_refused_here(self):
        for extra in (dict(nonce=5), dict(api_key_index=7), dict(self_trade_behavior_mode=1), dict(integrator_taker_fee=1), dict(market_index=9)):
            with self.subTest(extra), self.assertRaises(ValueError):
                await self.c.create_order(**{**self.order, **extra})
        with self.assertRaises(ValueError):
            await self.c.cancel_all_orders(self.c.CANCEL_ALL_TIF_IMMEDIATE, 0)
        with self.assertRaises(RuntimeError):
            self.c.sign_create_order(**self.order)
        with self.assertRaises(RuntimeError):
            await self.c.send_tx(14, "{}")
        self.assertEqual(self.sent(), [])

    async def test_a_stale_book_stops_orders_not_cancels(self):
        with patch.object(type(self.c.stream), "books_ready", False):
            with self.assertRaises(NotReady):
                await self.c.create_order(**self.order)
            await self.c.cancel_order(0, 5)
        self.assertEqual(len(self.sent()), 1)

    async def test_the_token_is_not_shown(self):
        self.assertEqual(set(self.service.headers), {f"Bearer {TOKEN}"})
        self.assertNotIn(TOKEN, repr(vars(self.c.route.journal)) + str(self.c.route.last_error))
        self.assertNotIn(TOKEN, "".join(p.read_text(errors="ignore") for p in Path(self.tmp.name).rglob("route-*")))


if __name__ == "__main__":
    unittest.main()
