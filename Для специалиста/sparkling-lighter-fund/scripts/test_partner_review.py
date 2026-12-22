"""Offline regression tests for connection, journal, limits and history recovery."""

import asyncio
import json
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

import backfill
import feed
import history
import onboard
import test_stream as f
from sparkling_lighter import SignerClient, API


def group(**values):
    return dict(
        dict(
            account_index=f.ACCOUNT,
            order_id="123",
            type="trade",
            role="taker",
            market_id=0,
            first_trade_id="100",
            last_trade_id="101",
            last_timestamp=12345,
            size="1",
            fee="0.05",
            position_size_before=None,
            entry_quote_before=None,
        ),
        **values,
    )


class History(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.ledger = history.Ledger(f.ACCOUNT, temp.name)
        self.addCleanup(self.ledger.close)

    def test_metadata_enrichment_is_order_independent_and_visible(self):
        stream = feed.Stream(f.ACCOUNT, self.ledger)
        stream._commit_history([], [group()], 10)
        enriched = group(position_size_before="0", entry_quote_before="12.345")
        for incoming in [enriched, group(), dict(enriched, position_size_before=None)]:
            stream._tail = stream._commit_history([], [incoming])
            self.assertEqual(self.ledger.recent(True), [enriched])
            self.assertEqual(stream._tail[1], [enriched])
        for incoming in [group(position_size_before="1"), group(entry_quote_before="3"), group(fee=None)]:
            with self.assertRaises(history.AggregateConflict):
                self.ledger.apply([], [incoming])
        self.assertEqual(self.ledger.recent(True), [enriched])

    def test_repair_is_atomic_and_aggregates_only(self):
        db = self.ledger
        db.apply([], [group()], 100, group_high=101)
        db.mark(["pending"], f.SLOT, [8])
        before = db.checkpoint()
        corrected = group(fee="0.06")
        for rows in [[], [group(last_trade_id="99")], [corrected, group()]]:
            with patch("history.request", return_value=dict(code=200, trades=rows)):
                with self.assertRaises(history.AggregateConflict):
                    backfill.backfill(db, lambda: "fixture", repair=True)
            self.assertEqual(db.recent(True), [group()])
            self.assertEqual(db.checkpoint(), before)
        with patch("history.request", return_value=dict(code=200, trades=[corrected])) as read:
            self.assertEqual(backfill.backfill(db, lambda: "fixture", repair=True), (0, 1))
            self.assertEqual(read.call_args.args[0], "/api/v1/aggregatedTrades")
        self.assertEqual(db.recent(True), [corrected])
        self.assertEqual(
            json.loads(db.db.execute("SELECT row FROM aggregate_archive").fetchone()[0]), group()
        )
        self.assertEqual(db.pending(f.SLOT), {"pending": 8})
        self.assertEqual(db.checkpoint(), before)

    def test_repair_preserves_known_optional_data(self):
        self.ledger.apply([], [group(position_size_before="0")])
        self.ledger.apply([], [group(fee="0.07")], repair=True)
        self.assertEqual(self.ledger.recent(True), [group(fee="0.07", position_size_before="0")])

    def test_firewall_and_wizard(self):
        def blocked():
            return HTTPError(
                "mock",
                405,
                "Not Allowed",
                {"Content-Type": "text/html", "X-Cache": "Error from cloudfront"},
                None,
            )

        with patch("history.request", side_effect=blocked()):
            with self.assertRaises(history.HistoryRetry) as exc:
                history.recover(f.ACCOUNT, "fixture", (0, None))
            self.assertEqual(exc.exception.delay, 60)
        for response in [blocked(), dict(code=429), dict(code=23000)]:
            with patch("onboard.request", side_effect=[response]) as call:
                with self.assertRaisesRegex(SystemExit, "shared IP.*60 seconds"):
                    onboard.account(f.ACCOUNT)
                call.assert_called_once()

    def test_renewal_caps_are_explicit(self):
        old = dict(
            account_index=onboard.INTEGRATOR,
            approval_expiry=1000,
            max_perps_taker_fee=90,
            max_perps_maker_fee=80,
            max_spot_taker_fee=50,
        )
        proposed = onboard.approval(dict(approved_integrators=[old]), 100)
        with patch("builtins.input", side_effect=["KEEP", "STANDARD", ""]), patch("builtins.print"):
            self.assertEqual(onboard.choose_caps(proposed), proposed)
            self.assertEqual(
                onboard.choose_caps(proposed),
                dict(**onboard.OURS, approval_expiry=proposed["approval_expiry"]),
            )
            with self.assertRaises(SystemExit):
                onboard.choose_caps(proposed)
        self.assertEqual(proposed["max_spot_taker_fee"], 50)


class Connection(f.Trading):
    async def open_session(self, slot, *, reserve=False):
        socket = f.Socket()
        key, _, err = f.lighter.create_api_key()
        self.assertIsNone(err)
        client = socket.client = SignerClient(url=API, account_index=f.ACCOUNT, api_private_keys={slot: key})
        self.addAsyncCleanup(client.close)
        with patch("feed.connect", return_value=socket):
            await asyncio.wait_for(client.start([0], self.root.name, cancel_only=reserve), 3)
        return client, socket

    async def test_real_conflict_keeps_both_cancellation_paths(self):
        self.c.ledger.apply([], [group()])
        self.history.return_value = ([], [group(fee="0.7")])
        primary, ws = await self.open_session(f.SLOT + 1)
        reserve, other = await self.open_session(f.SLOT + 2, reserve=True)
        self.assertIn("AggregateConflict", primary.stream.last_error)
        self.assertIsNone(reserve.ledger.db)
        for client, sock in ((primary, ws), (reserve, other)):
            self.assertFalse(client.trading_ready)
            with self.assertRaises(RuntimeError):
                await client.create_order(**self.order_params())
            await client.cancel_order(0, 7)
            self.assertEqual(len(sock.commands), 1)

    async def test_nullable_recovery_preserves_trading(self):
        self.c.ledger.apply([], [group()])
        self.history.return_value = ([], [group(position_size_before="0.2", entry_quote_before="0")])
        client, ws = await self.open_session(f.SLOT + 1)
        self.assertTrue(client.trading_ready)
        await client.create_order(**self.order_params())
        self.assertEqual(len(ws.commands), 1)

    async def test_cancel_during_depth_recovery(self):
        self.c.stream.books[0] = feed.Book()
        self.assertFalse(self.c.trading_ready)
        with self.assertRaises(feed.NotReady):
            await self.c.create_order(**self.order_params())
        await self.c.cancel_order(0, 1)
        self.assertEqual(len(self.ws.commands), 1)
        self.assertEqual(self.ws.commands[0]["data"]["tx_info"]["Nonce"], 7)

    async def test_depth_switch_during_journal_write(self):
        mark = self.c._mark

        async def change(*args):
            await mark(*args)
            self.c.stream.book_epoch += 1

        with patch.object(self.c, "_mark", change), self.assertRaises(feed.NotReady):
            await self.c.create_order(**self.order_params())
        self.assertFalse(self.c.unresolved)
        self.assertFalse(self.ws.commands)
        await self.c.cancel_order(0, 1)
        self.assertEqual(self.ws.commands[0]["data"]["tx_info"]["Nonce"], 7)

    async def test_venue_counters_are_observations(self):
        client = self.c

        async def submit(raw):
            ident = json.loads(raw)["data"]["id"]
            digest = next(iter(client.unresolved))
            client.stream.reply(
                dict(
                    id=ident,
                    remaining_send_tx=4999,
                    remaining_cancel_tx=4999,
                    data=dict(code=200, tx_hash=digest, volume_quota_remaining="1017"),
                )
            )

        with patch.object(self.ws, "send", submit):
            for index in (1, 2):
                _, response, err = await client.cancel_order(0, index)
                self.assertIsNone(err)
                self.assertEqual(response.volume_quota_remaining, 1017)
                for name in ("remaining_send_tx", "remaining_cancel_tx"):
                    self.assertEqual(response.additional_properties[name], 4999)
        self.assertEqual(client._next, 9)

    async def test_tier_throttled_cancel_only_and_retry(self):
        def throttled(route, **kw):
            return dict(code=429) if route.endswith("/accountLimits") else f.fake(route, **kw)

        self.http.side_effect = throttled
        client, ws = await self.open_session(f.SLOT + 1)
        self.assertTrue(client.stream.retry_verification)
        self.assertEqual(client.stream._retry_delay, 60)
        self.assertFalse(client.trading_ready)
        await client.cancel_order(0, 7)
        self.assertEqual(len(ws.commands), 1)

    async def test_cancel_after_verification_failures(self):
        for i, path in enumerate(("accountLimits", "account", "orderBooks", "expired", "malformed")):

            def data(route, **kw):
                result = f.fake(route, **kw)
                if route.endswith("/" + path):
                    if path == "accountLimits":
                        return dict(code=200, user_tier="standard")
                    if path == "orderBooks":
                        result["order_books"][0]["status"] = "closed"
                    else:
                        return dict(code=503)
                if route.endswith("/account"):
                    if path == "expired":
                        result["accounts"][0]["approved_integrators"][0]["approval_expiry"] = 1
                    if path == "malformed":
                        return None
                return result

            with self.subTest(path=path):
                self.http.side_effect = data
                client, ws = await self.open_session(f.SLOT + i + 1)
                self.assertFalse(client.trading_ready)
                with self.assertRaises(RuntimeError):
                    await client.create_order(**self.order_params())
                await client.cancel_order(0, 1)
                self.assertEqual(len(ws.commands), 1)
                await client.close()

    async def test_disconnect_and_failed_unsent_cleanup(self):
        mark = self.c._mark
        resolve = self.c.ledger.resolve
        calls = 0

        async def disconnect(*args):
            await mark(*args)
            self.c.stream.invalidate()

        def busy(hashes):
            nonlocal calls
            calls += 1
            if calls < 3:
                raise sqlite3.OperationalError("busy")
            resolve(hashes)

        with patch.object(self.c, "_mark", disconnect), patch.object(self.c.ledger, "resolve", busy):
            with self.assertRaisesRegex(feed.NotReady, "Nothing sent"):
                await self.c.create_order(**self.order_params())
            await asyncio.wait_for(self.c._worker, 3)
        self.assertEqual(calls, 3)
        self.assertFalse(self.c.unresolved)
        self.assertFalse(self.ws.commands)
        self.c.stream.ready.set()
        await self.c.cancel_order(0, 55)
        self.assertEqual(self.ws.commands[0]["data"]["tx_info"]["Nonce"], 7)


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(
        [
            loader.loadTestsFromTestCase(History),
            unittest.TestSuite(Connection(n) for n in sorted(vars(Connection)) if n.startswith("test_")),
        ]
    )
