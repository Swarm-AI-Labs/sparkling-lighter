"""Offline regression scenarios from the 1.6.1 review. Synthetic accounts only."""

import asyncio
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch, AsyncMock, Mock
from contextlib import redirect_stdout
from io import StringIO

import test_stream as f
import history
import onboard
import backfill
import feed
from sparkling_lighter import SignerClient, API
from test_stream import SLOT, ACCOUNT


class Checks(f.Trading):
    async def test_conflict_persists_across_restart_and_rest(self):
        _, resp, _ = await self.c.create_order(**self.order_params())
        h = resp.tx_hash
        self.emit_tx(h, 2, nonce=8)
        self.emit_tx(h, 0, nonce=7)
        await self.c._worker
        self.assertIn(h, self.c.unresolved)
        self.assertFalse(self.c.trading_ready)
        keys = self.c.api_key_dict.copy()
        await self.c.close()
        ws = f.Socket()
        c = ws.client = SignerClient(url=API, account_index=ACCOUNT, api_private_keys=keys)
        self.addAsyncCleanup(c.close)
        self.http.side_effect = lambda path, **kw: (
            dict(code=200, hash=h, nonce=7, status=0) if path.endswith("/tx") else f.fake(path, **kw)
        )
        with patch("feed.connect", return_value=ws):
            await asyncio.wait_for(c.start([0], self.root.name), 3)
            self.assertFalse(await c.reconcile_pending(lookup=True))
            with self.assertRaises(feed.UnknownOutcome):
                await c.cancel_order(0, 2)
            self.assertFalse(ws.commands)

    async def test_transient_history_retry(self):
        first, second = f.Socket(), f.Socket()
        key, _, error = f.lighter.create_api_key()
        self.assertIsNone(error)
        c = first.client = second.client = SignerClient(
            url=API, account_index=ACCOUNT, api_private_keys={SLOT + 1: key}
        )
        self.addAsyncCleanup(c.close)
        self.history.side_effect = [OSError("temporary"), ([], [])]
        original_sleep = asyncio.sleep
        delays = []

        async def fast(seconds):
            delays.append(seconds)
            await original_sleep(0.02)

        with patch("feed.connect", side_effect=[first, second]), patch("feed.asyncio.sleep", fast):
            await asyncio.wait_for(c.start([0], self.root.name), 3)
            self.assertFalse(c.trading_ready)

            async def ready():
                while not c.trading_ready:
                    await original_sleep(0.01)

            await asyncio.wait_for(ready(), 3)
            self.assertEqual(delays[0], 5)
            self.assertEqual(self.history.call_count, 2)

    async def test_rejection_collision_and_cancel(self):
        import threading

        reached, release = asyncio.Event(), threading.Event()
        loop = asyncio.get_running_loop()
        resolve = self.c.ledger.resolve

        def delayed(*args):
            resolve(*args)
            loop.call_soon_threadsafe(reached.set)
            if not release.wait(5):
                raise RuntimeError("Test latch timed out")

        async def reject(frame):
            self.c.stream.reply({"id": json.loads(frame)["data"]["id"], "error": {"code": 21600}})

        with patch.object(self.ws, "send", reject), patch.object(self.c.ledger, "resolve", delayed):
            task = asyncio.create_task(self.c.cancel_order(0, 3))
            try:
                await asyncio.wait_for(reached.wait(), 2)
                (h,) = self.c.unresolved
                self.emit_tx(h, 2, nonce=7)
                task.cancel()
            finally:
                release.set()
            with self.assertRaises(asyncio.CancelledError):
                await task
        await self.c._worker
        self.assertIn(h, self.c.unresolved)
        self.assertIn(h, await self.c.interrupted_submissions())
        self.assertFalse(self.c.trading_ready)

    async def test_ack_write_failure_auto_reconciles(self):
        import sqlite3

        with (
            patch.object(self.c.ledger, "acknowledge", side_effect=sqlite3.OperationalError("locked")),
            self.assertRaises(feed.UnknownOutcome),
        ):
            await self.c.cancel_order(0, 2)
        (h,) = self.c.unresolved
        self.http.side_effect = lambda *a, **kw: dict(code=200, nonce=8)
        self.emit_tx(h, 2, nonce=7)
        await self.c._worker
        self.assertFalse(self.c.unresolved)
        self.assertTrue(self.c.trading_ready)
        self.assertEqual((await self.c.interrupted_submissions())[h]["outcome"], "executed")

    async def test_cold_reserve_only_cancels(self):
        second = f.Socket()
        key, _, error = f.lighter.create_api_key()
        self.assertIsNone(error)
        c = second.client = SignerClient(url=API, account_index=ACCOUNT, api_private_keys={SLOT + 1: key})
        self.addAsyncCleanup(c.close)
        self.history.side_effect = RuntimeError("no history")

        def only_nonce(path, **kw):
            self.assertEqual(path, "/api/v1/nextNonce")
            return f.fake(path, **kw)

        self.http.side_effect = only_nonce
        with patch("feed.connect", return_value=second):
            await asyncio.wait_for(c.start([0], self.root.name, cancel_only=True), 2)
            self.assertFalse(c.trading_ready)
            self.assertIsNone(c.ledger.db)
            with self.assertRaises(feed.NotReady):
                await c.stream.order_book_orders(0)
            self.assertEqual(set(second.subs), set(feed.PRIVATE))
            self.history.assert_not_called()
            with self.assertRaises(feed.NotReady):
                c.stream.snapshot()
            with self.assertRaises(RuntimeError):
                await c.create_order(**self.order_params())
            await c.cancel_order(0, 7)
            self.assertEqual(len(second.commands), 1)
            self.assertEqual(second.commands[0]["data"]["tx_info"]["Nonce"], 7)

    async def test_history_unavailable_preserves_cancel(self):
        second = f.Socket()
        key, _, error = f.lighter.create_api_key()
        self.assertIsNone(error)
        c = second.client = SignerClient(url=API, account_index=ACCOUNT, api_private_keys={SLOT + 1: key})
        self.addAsyncCleanup(c.close)
        self.history.side_effect = RuntimeError("no history")
        with patch("feed.connect", return_value=second):
            await asyncio.wait_for(c.start([0], self.root.name), 3)
            self.assertFalse(c.trading_ready)
            with self.assertRaises(feed.NotReady):
                c.stream.snapshot()
            with self.assertRaises(RuntimeError):
                await c.create_order(**self.order_params())
            await c.cancel_order(0, 7)
            self.assertEqual(len(second.commands), 1)

    async def test_changed_receipt_during_marker_delete(self):
        await self.check_release_race("resolve")

    async def test_changed_receipt_during_outcome_write(self):
        await self.check_release_race("complete_resolution")

    async def test_changed_receipt_during_final_commit(self):
        await self.check_release_race("commit_resolution")

    async def check_release_race(self, method):
        import threading

        reached, release = asyncio.Event(), threading.Event()
        loop = asyncio.get_running_loop()
        resolve = getattr(self.c.ledger, method)

        def delayed(*args):
            resolve(*args)
            loop.call_soon_threadsafe(reached.set)
            if not release.wait(5):
                raise RuntimeError("Test latch timed out")

        _, resp, _ = await self.c.create_order(**self.order_params())
        with patch.object(self.c.ledger, method, delayed):
            self.emit_tx(resp.tx_hash, 0, nonce=7)
            try:
                await asyncio.wait_for(reached.wait(), 2)
                self.emit_tx(resp.tx_hash, 2, nonce=7)
            finally:
                release.set()
            await asyncio.wait_for(self.c._worker, 2)
        self.assertIn(resp.tx_hash, self.c.unresolved)
        self.assertFalse(self.c.trading_ready)
        with self.assertRaises(feed.UnknownOutcome):
            await self.c.cancel_order(0, 12)
        self.assertEqual(len(self.ws.commands), 1)

    async def test_cancel_during_marker_delete(self):
        import threading

        reached, release = asyncio.Event(), threading.Event()
        loop = asyncio.get_running_loop()
        resolve = self.c.ledger.resolve

        def delayed(*args):
            resolve(*args)
            loop.call_soon_threadsafe(reached.set)
            if not release.wait(5):
                raise RuntimeError("Test latch timed out")

        _, resp, _ = await self.c.create_order(**self.order_params())
        with patch.object(self.c.ledger, "resolve", delayed):
            self.emit_tx(resp.tx_hash, 0, nonce=7)
            try:
                await asyncio.wait_for(reached.wait(), 2)
                self.c._worker.cancel()
            finally:
                release.set()
            with self.assertRaises(asyncio.CancelledError):
                await self.c._worker
        self.assertIn(resp.tx_hash, self.c.unresolved)
        await self.c.close()
        self.assertIn(resp.tx_hash, self.c.unresolved)
        ledger = history.Ledger(ACCOUNT, self.root.name)
        self.addCleanup(ledger.close)
        ledger.load_pending(SLOT)
        self.assertIn(resp.tx_hash, ledger.outstanding())

    async def test_expiry_between_sign_and_submit(self):
        original = self.c.send_tx

        async def expire(**kw):
            self.c._verified = None
            return await original(**kw)

        with patch.object(self.c, "send_tx", expire), self.assertRaises(feed.NotReady):
            await self.c.create_order(**self.order_params())
        self.assertFalse(self.c._signed)
        await self.c.cancel_order(0, 14)
        self.assertEqual(self.ws.commands[0]["data"]["tx_info"]["Nonce"], 7)

    async def test_inactive_cancel_wrong_command(self):
        async def reject(frame):
            self.c.stream.reply({"id": json.loads(frame)["data"]["id"], "error": {"code": 21600}})

        with patch.object(self.ws, "send", reject), self.assertRaises(feed.UnknownOutcome):
            await self.c.create_order(**self.order_params())
        self.assertEqual(len(self.c.unresolved), 1)

    async def test_cancel_only_on_missing_approval(self):
        def expired(path, **kw):
            data = f.fake(path, **kw)
            if path.endswith("/account"):
                data["accounts"][0]["approved_integrators"] = []
            return data

        self.http.side_effect = expired
        await self.c._prepare()
        self.assertFalse(self.c.trading_ready)
        with self.assertRaises(RuntimeError):
            await self.c.create_order(**self.order_params())
        await self.c.cancel_order(0, 7)
        self.assertEqual(len(self.ws.commands), 1)

    async def test_ack_and_nonce_mismatch_look_up_by_hash(self):
        await self.c.cancel_order(0, 2)
        (digest,) = self.c._accepted
        self.c._refresh = True

        def lookup(path, **kw):
            if path.endswith("/tx"):
                self.assertEqual(kw["value"], digest)
                return dict(code=200, hash=digest, status=0, nonce=7)
            return f.fake(path, **kw)

        self.http.side_effect = lookup
        self.assertTrue(await self.c.reconcile_pending(lookup=True))
        self.assertTrue(self.c.trading_ready)
        self.assertEqual(
            [x.args[0] for x in self.http.call_args_list],
            ["/api/v1/nextNonce", "/api/v1/tx", "/api/v1/nextNonce"],
        )

    async def test_discard_local_batch(self):
        kind, payload, _, err = self.c.sign_cancel_order(0, 1, nonce=7, api_key_index=SLOT)
        self.assertIsNone(err)
        self.c.discard_signatures()
        with self.assertRaises(ValueError):
            await self.c.send_tx(kind, payload)
        await self.c.cancel_order(0, 2)
        self.assertEqual(len(self.ws.commands), 1)

    async def test_ambiguous_inactive_cancel(self):
        async def reject(frame):
            self.c.stream.reply(
                {"id": json.loads(frame)["data"]["id"], "tx_hash": "contradiction", "error": {"code": 21600}}
            )

        with patch.object(self.ws, "send", reject), self.assertRaises(feed.UnknownOutcome):
            await self.c.cancel_order(0, 22)
        self.assertEqual(len(self.c.unresolved), 1)

    async def test_changed_receipt_during_lookup(self):
        _, resp, _ = await self.c.create_order(**self.order_params())
        reading, release = asyncio.Event(), asyncio.Event()

        async def read(_):
            reading.set()
            await release.wait()
            return 7

        with patch.object(self.c, "_read_nonce", read):
            self.emit_tx(resp.tx_hash, 0, nonce=7)
            await asyncio.wait_for(reading.wait(), 1)
            self.emit_tx(resp.tx_hash, 2, nonce=8)
            release.set()
            await asyncio.wait_for(self.c._worker, 2)
        self.http.side_effect = lambda path, **kw: (
            dict(code=200, hash=resp.tx_hash, status=0, nonce=7)
            if path.endswith("/tx")
            else f.fake(path, **kw)
        )
        self.assertFalse(await self.c.reconcile_pending(lookup=True))
        try:
            await self.c.cancel_order(0, 22)
        except (feed.UnknownOutcome, feed.NotReady):
            pass
        self.assertEqual([x["data"]["tx_info"]["Nonce"] for x in self.ws.commands], [7])

    async def test_consumed_failure_survives_restart(self):
        _, resp, _ = await self.c.create_order(**self.order_params())
        self.http.side_effect = lambda *a, **k: dict(code=200, nonce=8)
        self.emit_tx(resp.tx_hash, 0, nonce=7)
        await asyncio.wait_for(self.c._worker, 1)
        self.assertEqual(self.c._next, 8)
        keys = self.c.api_key_dict.copy()
        await self.c.close()
        self.http.side_effect = f.fake
        alt = f.Socket()
        new = alt.client = SignerClient(url=API, account_index=ACCOUNT, api_private_keys=keys)
        self.addAsyncCleanup(new.close)
        try:
            with patch("feed.connect", return_value=alt):
                await asyncio.wait_for(new.start([0], self.root.name), 2)
                await new.cancel_order(0, 22)
        except (asyncio.TimeoutError, feed.NotReady, feed.UnknownOutcome):
            pass
        self.assertNotIn(7, [x["data"]["tx_info"]["Nonce"] for x in alt.commands])

    async def test_missing_receipt_for_second_ack(self):
        await self.c.cancel_order(0, 1)
        await self.c.cancel_order(0, 2)
        a, b = self.c._accepted
        self.emit_tx(a, 0, nonce=7)
        await asyncio.wait_for(self.c._worker, 1)
        requests = []

        def http(path, **kw):
            requests.append(path)
            if path.endswith("/tx"):
                return dict(
                    code=200,
                    hash=kw["value"],
                    nonce=8 if kw["value"] == b else 7,
                    status=0,
                )
            return f.fake(path, **kw)

        self.http.side_effect = http
        result = await self.c.reconcile_pending(lookup=True)
        self.assertTrue(
            result,
            f"lookup=True failed. Routes: {requests}, ready={self.c.stream.ready.is_set()}, pending={len(self.c.unresolved)}",
        )

    async def test_approval_excludes_busy_key(self):
        self.ws.mode = "mismatch"
        with self.assertRaises(feed.UnknownOutcome):
            await self.c.cancel_order(0, 88)
        self.assertTrue(self.c.unresolved)
        m = Mock()
        m.close = AsyncMock()
        m.check_client.return_value = None
        m.approve_integrator = AsyncMock(return_value=(None, Mock(code=200), None))
        ok = dict(
            approved_integrators=[
                dict(
                    account_index=onboard.INTEGRATOR,
                    approval_expiry=4000000000000,
                    max_perps_taker_fee=50,
                    max_perps_maker_fee=50,
                )
            ]
        )
        with (
            patch.dict(os.environ, SPARKLING_STATE_DIR=self.root.name),
            patch("lighter.SignerClient", return_value=m),
            patch.object(onboard, "check_tier"),
            patch.object(onboard.owner_wallet, "sign_approve_integrator", m.sign_approve_integrator),
            patch.object(onboard, "saved", return_value=(ACCOUNT, SLOT, "test-only")),
            patch.object(onboard, "check_fee_limits"),
            patch.object(onboard, "wallet", return_value=("fixture", ACCOUNT)),
            patch.object(onboard, "account", side_effect=[{}, ok, ok]),
            patch("builtins.input", return_value="APPROVE"),
            patch.object(sys.stdin, "isatty", return_value=True),
            redirect_stdout(StringIO()),
        ):
            try:
                await onboard.main([])
            except (SystemExit, BlockingIOError, RuntimeError):
                pass
        m.sign_approve_integrator.assert_not_called()
        m.send_tx.assert_not_called()

    async def test_emergency_cancel_after_expired_approval(self):
        def expired(path, **kw):
            r = f.fake(path, **kw)
            if path.endswith("/account"):
                r["accounts"][0]["approved_integrators"] = []
            return r

        self.http.side_effect = expired
        try:
            await self.c._prepare()
        except RuntimeError as err:
            self.fail(f"Reconnect prevented before cancellations: {err}")

    async def test_cancel_during_ack_commit(self):
        import threading

        reached, release = asyncio.Event(), threading.Event()
        loop = asyncio.get_running_loop()
        commit = self.c.ledger.acknowledge

        def delayed(*args):
            loop.call_soon_threadsafe(reached.set)
            if not release.wait(5):
                raise RuntimeError("Test latch timed out")
            return commit(*args)

        with patch.object(self.c.ledger, "acknowledge", delayed):
            task = asyncio.create_task(self.c.create_order(**self.order_params()))
            try:
                await asyncio.wait_for(reached.wait(), 2)
                task.cancel()
            finally:
                release.set()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertEqual(len(self.ws.commands), 1)
        self.assertEqual(self.c.ledger.pending(SLOT), self.c.unresolved)
        self.assertFalse(self.c.trading_ready)
        self.assertEqual(
            len(self.c.unresolved),
            1,
            "Caller received no ACK and sees no unresolved hash",
        )

        (h,) = self.c.unresolved
        self.http.side_effect = lambda *a, **k: dict(code=200, nonce=8)
        self.emit_tx(h, 2, nonce=7)
        await self.c._worker
        self.assertFalse(self.c.unresolved)
        result = await self.c.interrupted_submissions()
        self.assertEqual(result[h]["outcome"], "executed")
        self.assertEqual(result[h]["client_order_indexes"], [123])
        await self.c.close()
        ledger = history.Ledger(ACCOUNT, self.root.name)
        self.addCleanup(ledger.close)
        self.assertEqual(ledger.interruptions(SLOT), result)

    async def test_abandoned_signature_then_bad_price(self):
        *_, err = self.c.sign_cancel_order(0, 1, nonce=7, api_key_index=SLOT)
        self.assertIsNone(err)
        with self.assertRaises(ValueError):
            await self.c.create_order(**self.order_params(price=0))
        try:
            await self.c.cancel_order(0, 2)
        except feed.NotReady as exc:
            self.fail(str(exc))
        self.assertEqual([x["data"]["tx_info"]["Nonce"] for x in self.ws.commands], [7])

    async def test_inactive_cancel_response(self):
        async def reject(frame):
            self.c.stream.reply({"id": json.loads(frame)["data"]["id"], "error": {"code": 21600}})

        with patch.object(self.ws, "send", reject):
            try:
                await self.c.cancel_order(0, 22)
            except (feed.UnknownOutcome, feed.Rejected):
                pass
        self.assertEqual(len(self.c.unresolved), 0, "Correlated 21600 left an unresolved cancel")

    async def test_registration_resumption(self):
        env = Path(self.root.name) / "mock.env"
        m = Mock()
        m.close = AsyncMock()
        m.change_api_key = AsyncMock(return_value=(None, "simulated failure"))
        m.check_client.return_value = "slot still empty"
        with (
            patch.dict(os.environ, SPARKLING_STATE_DIR=str(Path(self.root.name) / "wizard")),
            patch.object(onboard, "ENV", env),
            patch.object(onboard, "account", return_value=f.fake("/api/v1/account")["accounts"][0]),
            patch.object(onboard.key_limits, "preauthorize", return_value=("dummy-public", {})),
            patch.object(onboard.owner_wallet, "change_api_key", m.change_api_key),
            patch.object(
                onboard,
                "saved",
                side_effect=lambda: (ACCOUNT, SLOT, "dummy") if env.exists() else None,
            ),
            patch.object(onboard, "get", return_value={"code": 200, "api_keys": []}),
            patch("lighter.SignerClient", return_value=m),
            patch("lighter.create_api_key", return_value=("dummy", "dummy-public", None)),
            patch.object(onboard, "check_fee_limits"),
            patch.object(onboard, "wallet", return_value=("fixture", ACCOUNT)),
            patch("builtins.input", return_value=str(ACCOUNT)),
            patch.object(sys.stdin, "isatty", return_value=True),
            redirect_stdout(StringIO()),
        ):
            os.environ.pop("SPARKLING_FUND_ENV", None)
            with self.assertRaises(SystemExit):
                await onboard.main([])
            self.assertTrue(env.exists())
            self.assertEqual(m.change_api_key.await_count, 1)
            try:
                await onboard.main([])
            except SystemExit:
                pass
            self.assertEqual(
                m.change_api_key.await_count,
                2,
                "Confirmed retry at empty slot skipped registration",
            )


def group(v, order=1):
    return dict(
        account_index=ACCOUNT,
        market_id=0,
        order_id=str(order),
        type="trade",
        role="maker",
        first_trade_id="1",
        last_trade_id=str(v),
        last_timestamp=1793808698879,
        fill_count=v,
    )


class Store(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.TemporaryDirectory()
        self.addCleanup(self.root.cleanup)
        self.a = history.Ledger(ACCOUNT, self.root.name)
        self.b = history.Ledger(ACCOUNT, self.root.name)
        self.addCleanup(self.a.close)
        self.addCleanup(self.b.close)

    def test_incomplete_migration_blocks_reserve(self):
        import sqlite3

        with tempfile.TemporaryDirectory() as root:
            folder = history.state_root(root)
            folder.mkdir(mode=0o700, parents=True, exist_ok=True)
            with sqlite3.connect(folder / f"core-{ACCOUNT}.db") as db:
                db.execute("CREATE TABLE pending(hash TEXT PRIMARY KEY,slot INTEGER,nonce INTEGER)")
                db.execute("INSERT INTO pending VALUES ('old',?,7)", (SLOT,))
            db.close()
            (folder / f"pending-{ACCOUNT}.db").touch()
            with self.assertRaises(RuntimeError):
                history.Ledger(ACCOUNT, root, journal_only=True)
            history.Ledger(ACCOUNT, root).close()
            reserve = history.Ledger(ACCOUNT, root, journal_only=True)
            self.addCleanup(reserve.close)
            reserve.load_pending(SLOT)
            self.assertEqual(reserve.outstanding(), {"old": 7})

    def test_conflicting_writers(self):
        self.a.apply([], [group(1)])
        check = history.check_revision

        ran = False

        def interleave(old, new):
            nonlocal ran
            if new["fill_count"] == 2 and not self.a.db.in_transaction:
                ran = True
                self.b.apply([], [group(3)])
            return check(old, new)

        with patch.object(history, "check_revision", side_effect=interleave):
            self.a.apply([], [group(2)])
        if not ran:
            self.b.apply([], [group(3)])
        self.assertEqual(self.a.recent(True)[0]["fill_count"], 3)

    def test_snapshot_matches_database(self):
        stream = feed.Stream(ACCOUNT, self.a)
        stream._tail = stream._commit_history([], [group(1)], 1793808698879)
        self.b.apply([], [group(6)])
        stream._tail = stream._commit_history([], [group(5)])
        self.assertEqual(stream._tail[1][0]["fill_count"], self.a.recent(True)[0]["fill_count"])

    def test_recover_after_backfill(self):
        fill = dict(
            ask_account_id=ACCOUNT,
            bid_account_id=10,
            market_id=0,
            trade_id=2600,
            timestamp=1793808698879,
        )
        self.a.apply([fill], [])

        def request(path, **kwargs):
            if path.endswith("/trades"):
                return dict(code=200, trades=[fill])
            page = int(kwargs.get("cursor", 0))
            return dict(
                code=200,
                next_cursor=str(page + 1) if page < 25 else None,
                trades=[group(i, i) for i in range(2600 - page * 100, 2500 - page * 100, -1)],
            )

        with (
            patch.object(history, "request", request),
            patch.object(history.time, "sleep"),
        ):
            try:
                history.recover(ACCOUNT, "fixture", self.a.checkpoint())
            except RuntimeError as err:
                self.assertIn("recovery budget", str(err))
            self.assertEqual(backfill.backfill(self.a, "fixture")[1], 2600)
            self.assertEqual(len(self.a.recent(True, 3000)), 2600)
            try:
                history.recover(ACCOUNT, "fixture", self.a.checkpoint())
            except RuntimeError as exc:
                self.fail(str(exc))

    def test_malformed_key_slot_not_available(self):
        try:
            result = onboard.free_slot(dict(code=200, api_keys=[dict(api_key_index=100)]))
        except (ValueError, SystemExit):
            return
        self.assertNotEqual(result, 100)

    def test_partial_fill_gap(self):
        def fill(i):
            return dict(
                ask_account_id=ACCOUNT,
                bid_account_id=10,
                market_id=0,
                trade_id=i,
                timestamp=1793808698000 + i,
            )

        self.a.apply([fill(1), fill(101)], [])

        def request(path, **kw):
            if path.endswith("/trades"):
                last = 100 if kw.get("cursor") else 200
                return dict(
                    code=200,
                    trades=[fill(i) for i in range(last, last - 100, -1)],
                    next_cursor="2" if last == 200 else None,
                )
            return dict(code=200, trades=[])

        with (
            patch.object(history, "request", request),
            patch.object(history.time, "sleep"),
        ):
            backfill.backfill(self.a, "fixture")
        self.assertEqual(len(self.a.recent(False, 300)), 200)

    def test_state_directory_across_working_directories(self):
        from contextlib import contextmanager

        @contextmanager
        def chdir(folder):
            previous = Path.cwd()
            os.chdir(folder)
            try:
                yield
            finally:
                os.chdir(previous)

        dirs = [Path(self.root.name) / name for name in ("bot", "setup")]
        paths = []
        with patch.dict(os.environ, SPARKLING_STATE_DIR="state"):
            for folder in dirs:
                folder.mkdir()
                with chdir(folder):
                    try:
                        paths.append(history.state_root().resolve())
                    except (ValueError, PermissionError):
                        return
        self.assertTrue(
            paths[0] == paths[1],
            "Different lock and journal paths for a relative state directory",
        )


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(
        cls(n) for cls in (Checks, Store) for n in sorted(vars(cls)) if n.startswith("test_")
    )


if __name__ == "__main__":
    unittest.main()
