"""Upgrade and offline recovery without touching any account."""

import asyncio
import json
import sqlite3
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError, URLError

from backfill import backfill
from history import HistoryRetry, Ledger, recover, state_root


class HistoryTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        state_root(self.root).mkdir(exist_ok=True, mode=0o700)
        self.path = state_root(self.root) / "core-1.db"

    def event(self, market=1, event=123):
        return dict(
            account_index=1,
            order_id="0",
            type="market-settlement",
            role="taker",
            market_id=market,
            first_trade_id=str(event),
            last_trade_id=str(event),
            last_timestamp=1793808698879,
            fill_count=1,
            size="2.00",
            usd_amount="123456789.123456789000",
            fee="0.5",
            integrator_fee="0.05",
        )

    def test_settlements_across_markets_and_legacy_row(self):
        ledger = Ledger(1, self.root)
        first = self.event()
        ledger.mark(["unconfirmed"], 1, [7])
        with ledger.db as db:
            db.execute(
                "INSERT INTO grouped VALUES(?,?,?,?,?,?)",
                (
                    "0",
                    first["type"],
                    first["role"],
                    first["last_trade_id"],
                    first["last_timestamp"],
                    json.dumps(first),
                ),
            )
        ledger.close()
        with self.assertWarnsRegex(RuntimeWarning, "Legacy synthetic"):
            ledger = Ledger(1, self.root)
        self.addCleanup(ledger.close)
        batch = [first, self.event(2), self.event(2, 124)]
        for _ in range(2):
            ledger.apply([], batch)
        self.assertCountEqual(ledger.recent(True), batch)
        self.assertEqual(ledger.pending(1), {"unconfirmed": 7})

    def test_aggregate_conflict_is_atomic(self):
        ledger = Ledger(1, self.root)
        self.addCleanup(ledger.close)
        item = self.event()
        ledger.apply([], [item])
        ledger.apply([], [dict(item, size="2")])
        for change in (
            {"size": "5"},
            {"fee": "0.51"},
            {"integrator_fee": "0.01"},
            {"usd_amount": "123456789.123456789001"},
            {"fill_count": 2},
        ):
            with self.assertRaisesRegex(ValueError, "Conflicting aggregate"):
                ledger.apply([], [self.event(2), dict(item, **change)])
            self.assertEqual(ledger.recent(True), [item])

    def test_aggregate_event_revision_and_replay(self):
        ledger = Ledger(1, self.root)
        self.addCleanup(ledger.close)
        older = self.event()
        newer = dict(older, last_trade_id="130", fill_count=2, fee="0.8")
        ledger.apply([], [older, newer, older, newer])
        self.assertEqual(ledger.recent(True), [newer])

    def test_durable_ack_state_beyond_ws_window(self):
        ledger = Ledger(1, self.root)
        hashes = [f"digest-{i}" for i in range(510)]
        ledger.mark(hashes, 1, range(7, 517))
        ledger.acknowledge(1, hashes, 0)
        ledger.close()
        ledger = Ledger(1, self.root)
        self.addCleanup(ledger.close)
        accepted, floor = ledger.load_pending(1)
        self.assertEqual((len(accepted), accepted[hashes[0]], floor), (510, 7, 0))
        ledger.settle(1, [], 516)
        self.assertEqual(ledger.load_pending(1), ({hashes[-1]: 516}, 516))
        self.assertEqual(ledger.load_pending(2), ({}, 0))

    def test_synthetic_without_event_fails_closed(self):
        ledger = Ledger(1, self.root)
        self.addCleanup(ledger.close)
        for field in ("market_id", "first_trade_id"):
            row = self.event()
            del row[field]
            with self.assertRaises(ValueError):
                ledger.apply([], [row])
        self.assertFalse(ledger.recent(True))

    def test_legacy_migration_and_history_replacement(self):
        old = sqlite3.connect(self.path)
        with old:
            old.execute("CREATE TABLE pending(hash TEXT PRIMARY KEY, slot INTEGER, nonce INTEGER)")
            old.execute("INSERT INTO pending VALUES ('h',1,99),('g',2,5)")
        old.close()
        ledger = Ledger(1, self.root)
        self.assertEqual(ledger.pending(1), {"h": 99})
        self.assertEqual(ledger.pending(2), {"g": 5})
        ledger.resolve(["g"])
        ledger.close()
        self.path.rename(self.root / "old.db")
        ledger = Ledger(1, self.root)
        self.addCleanup(ledger.close)
        self.assertEqual(ledger.pending(1), {"h": 99})
        self.assertEqual(ledger.pending(2), {})

    @patch("history.time.sleep")
    @patch("history.request")
    def test_subgroups_do_not_truncate_aggregate_recovery(self, request, sleep):
        # REST sorts orders, not the individual role/type rows within each order.
        newest = dict(self.event(event=130), order_id="7")
        old_role = dict(self.event(event=10), order_id="7", role="maker")
        middle = self.event(event=110)
        overlap = self.event(event=100)
        request.side_effect = [
            dict(code=200, trades=[]),
            dict(code=200, trades=[newest, old_role], next_cursor="a"),
            dict(code=200, trades=[middle], next_cursor="b"),
            dict(code=200, trades=[overlap], next_cursor="c"),
        ]
        fills, groups = recover(1, "token", (140, 1793808698879, 100))
        self.assertEqual(fills, [])
        self.assertEqual(groups, [newest, old_role, middle, overlap])
        self.assertEqual(request.call_count, 4)

    def test_live_delta_never_advances_rest_checkpoint(self):
        ledger = Ledger(1, self.root)
        ledger.apply([], [self.event()], 1793808698879, group_high=123)
        live_time = 1793908698879
        ledger.apply([], [dict(self.event(event=130), last_timestamp=live_time)])
        with self.assertRaises(ValueError):
            ledger.apply([], [self.event(event=140), dict(self.event(), fee="4")], group_high=140)
        ledger.close()
        ledger = Ledger(1, self.root)
        self.addCleanup(ledger.close)
        self.assertEqual(ledger.checkpoint(), (0, 1793808698879, 123))
        missing = dict(self.event(event=128), last_timestamp=live_time - 120000)

        def page(path, **kw):
            visible = (
                path.endswith("aggregatedTrades")
                and kw.get("start_timestamp", 0) <= missing["last_timestamp"]
            )
            return dict(code=200, trades=[missing] if visible else [])

        with patch("history.request", side_effect=page):
            fills, groups = recover(1, "token", ledger.checkpoint())
        self.assertEqual(groups, [missing])
        ledger.apply(fills, groups)
        self.assertEqual(len(ledger.recent(True)), 3)

    @patch("history.time.sleep")
    @patch("history.request")
    def test_startup_classifies_history_errors_without_sleeping(self, request, sleep):
        for response, delay in (
            (dict(code=429), 60),
            (dict(code=429, retry_after=90), 90),
            (HTTPError("mock", 429, "busy", {"Retry-After": "90"}, None), 90),
            (dict(code=405), 60),
            (dict(code=405, retry_after=3), 60),
            (dict(code=23000), 60),
            (dict(code=503), 5),
            (HTTPError("mock", 503, "busy", {"Retry-After": "bad"}, None), 5),
        ):
            with self.subTest(response=response):
                request.side_effect = [response]
                with self.assertRaises(HistoryRetry) as retry:
                    recover(1, "token", (0, None))
                self.assertEqual(retry.exception.delay, delay)
        for response in (dict(code=403), dict(code="429"), HTTPError("mock", 403, "denied", {}, None)):
            request.side_effect = [response]
            with self.assertRaises(RuntimeError) as error:
                recover(1, "token", (0, None))
            self.assertNotIsInstance(error.exception, HistoryRetry)
        sleep.assert_not_called()

    @patch("history.time.sleep")
    @patch("history.request")
    def test_manual_retries_keep_page_and_refresh_auth(self, request, sleep):
        ledger = Ledger(1, self.root)
        self.addCleanup(ledger.close)
        request.side_effect = [
            dict(code=200, trades=[]),
            dict(code=200, trades=[self.event(event=130)], next_cursor="a"),
            HTTPError("mock", 429, "busy", {"Retry-After": "9"}, None),
            URLError(TimeoutError()),
            dict(code=200, trades=[self.event()]),
        ]
        tokens = iter(["t1", "t2", "t3", "t4", "t5"])
        self.assertEqual(backfill(ledger, lambda: next(tokens)), (0, 2))
        self.assertEqual([call.args[0] for call in sleep.call_args_list], [1, 9, 2])
        for i, call in enumerate(request.call_args_list[2:], 3):
            self.assertEqual(call.kwargs["cursor"], "a")
            self.assertEqual(call.kwargs["auth"], f"t{i}")

    @patch("history.time.sleep")
    @patch("history.request")
    def test_manual_retry_limits_and_no_automatic_retry(self, request, sleep):
        ledger = Ledger(1, self.root)
        self.addCleanup(ledger.close)
        request.side_effect = [
            HTTPError("mock", 503, "busy", {"Retry-After": "90"}, None),
            HTTPError("mock", 503, "busy", {}, None),
            dict(code=503),
            dict(code=200, trades=[]),
            dict(code=200, trades=[]),
            dict(code=429),
        ]
        with self.assertRaisesRegex(RuntimeError, "Retry-After"):
            backfill(ledger, "token")
        sleep.assert_not_called()
        self.assertEqual(backfill(ledger, "token"), (0, 0))
        self.assertEqual(sleep.call_count, 2)
        with self.assertRaisesRegex(RuntimeError, "History unavailable"):
            recover(1, "token", ledger.checkpoint())
        self.assertEqual(sleep.call_count, 2)

    @patch("history.time.sleep")
    @patch("history.request")
    def test_backfill_stalled_cursor_preserves_prior_state(self, request, sleep):
        ledger = Ledger(1, self.root)
        self.addCleanup(ledger.close)
        ledger.apply([], [self.event()], 1793808698879, group_high=123)
        before = ledger.checkpoint()
        request.side_effect = [
            dict(code=200, trades=[]),
            dict(code=200, trades=[self.event(event=130)], next_cursor="repeat"),
            dict(code=200, trades=[self.event(event=129)], next_cursor="repeat"),
        ]
        with self.assertRaisesRegex(RuntimeError, "cursor stalled"):
            backfill(ledger, "token")
        self.assertEqual(ledger.checkpoint(), before)
        self.assertEqual(ledger.recent(True), [self.event()])
        self.assertFalse(any(path.is_dir() for path in ledger.folder.iterdir()))

    def test_snapshot_refreshes_unrelated_rows_written_by_second_key(self):
        from feed import Stream

        first = Ledger(1, self.root)
        self.addCleanup(first.close)
        second = Ledger(1, self.root)
        self.addCleanup(second.close)
        stream = Stream(1, first)
        stream._tail = stream._commit_history([], [self.event()], 1793808698879)
        second.apply([], [self.event(event=130)])
        stream._tail = stream._commit_history([], [self.event(event=131)])
        self.assertEqual(stream._tail[1], first.recent(True))
        self.assertEqual(len(stream._tail[1]), 3)

    @patch("history.time.sleep")
    @patch("history.request")
    def test_manual_recovery_crosses_page_limit(self, request, sleep):
        ledger = Ledger(1, self.root)
        self.addCleanup(ledger.close)
        ledger.apply([], [], 1790000000000)
        ledger.mark(["h"], 2, [5])

        def page(path, **kw):
            if path.endswith("aggregatedTrades"):
                return dict(code=200, trades=[])
            n = int(kw.get("cursor", 0))
            fills = [
                dict(trade_id=i, market_id=1, ask_account_id=1, bid_account_id=2, timestamp=1790000000000 + i)
                for i in range(2600 - 100 * n, 2500 - 100 * n, -1)
            ]
            return dict(code=200, trades=fills, next_cursor=str(n + 1) if n < 25 else None)

        request.side_effect = page
        with self.assertRaisesRegex(RuntimeError, "backfill"):
            recover(1, "token", ledger.checkpoint())
        self.assertEqual(backfill(ledger, lambda: "token"), (2600, 0))
        self.assertEqual(ledger.checkpoint()[0], 2600)
        self.assertEqual(len(ledger.recent(limit=3000)), 2600)
        self.assertEqual([r["trade_id"] for _, r in ledger.since(0, 3000)], list(range(1, 2601)))
        self.assertEqual(ledger.pending(2), {"h": 5})

    @patch("history.time.sleep")
    @patch("history.request")
    def test_failed_aggregate_page_keeps_checkpoint(self, request, sleep):
        ledger = Ledger(1, self.root)
        self.addCleanup(ledger.close)
        ledger.mark(["h"], 2, [5])
        request.side_effect = [dict(code=200, trades=[dict(trade_id=1)])] + [dict(code=429)] * 3
        with self.assertRaises(RuntimeError):
            backfill(ledger, lambda: "token")
        self.assertEqual(request.call_count, 4)
        self.assertEqual(ledger.checkpoint(), (0, None))
        self.assertEqual(ledger.pending(2), {"h": 5})


class StartupRecovery(unittest.IsolatedAsyncioTestCase):
    async def test_disconnect_during_http_wait_preserves_cooldown(self):
        from feed import Stream

        with tempfile.TemporaryDirectory() as root:
            ledger = Ledger(1, root)
            stream = Stream(1, ledger)
            started, release = asyncio.Event(), threading.Event()
            loop = asyncio.get_running_loop()

            def response(*args, **kwargs):
                loop.call_soon_threadsafe(started.set)
                if not release.wait(3):
                    raise RuntimeError("latch")
                return dict(code=429, retry_after=90)

            try:
                with patch("history.request", side_effect=response) as request:
                    task = asyncio.create_task(stream._recover_history("token"))
                    await asyncio.wait_for(started.wait(), 2)
                    task.cancel()
                    await asyncio.sleep(0)
                    release.set()
                    with self.assertRaises(HistoryRetry):
                        await asyncio.wait_for(task, 2)
                    self.assertGreater(stream._history_retry_at - time.monotonic(), 85)
                    self.assertEqual(request.call_count, 1)
            finally:
                release.set()
                await stream.close()
                ledger.close()

    async def test_cooldown_survives_socket_loss_then_restores_trading(self):
        from feed import NotReady, Stream
        from test_stream import Socket

        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        ledger = Ledger(1, tmp.name)
        self.addCleanup(ledger.close)

        async def prepare():
            stream.cancel_only = stream.retry_verification = False
            return "token"

        stream = Stream(1, ledger, prepare=prepare)
        self.addAsyncCleanup(stream.close)
        first, second, third = Socket(), Socket(), Socket()
        paused, resume = asyncio.Queue(), asyncio.Event()
        sleep = asyncio.sleep

        async def wait(seconds):
            if seconds > 30:
                paused.put_nowait(seconds)
                await resume.wait()
            else:
                await sleep(0)

        responses = [dict(code=429, retry_after=90), dict(code=200, trades=[]), dict(code=200, trades=[])]
        with (
            patch("feed.connect", side_effect=[first, second, third]),
            patch("history.request", side_effect=responses) as request,
            patch("feed.asyncio.sleep", wait),
        ):
            await stream.start(timeout=3)
            self.assertEqual(await asyncio.wait_for(paused.get(), 3), 90)
            self.assertTrue(stream.cancel_only and stream.retry_verification)
            stream.require()
            with self.assertRaises(NotReady):
                stream.snapshot()
            await first.queue.put(dict(type="shutdown"))
            self.assertGreater(await asyncio.wait_for(paused.get(), 3), 80)
            self.assertEqual(request.call_count, 1)
            self.assertTrue(stream.cancel_only)
            stream.require()
            resume.set()

            async def recovered():
                while not stream.ready.is_set() or stream.cancel_only:
                    await sleep(0.01)

            await asyncio.wait_for(recovered(), 3)
            self.assertEqual(stream.snapshot()["trades"], [])
            self.assertEqual(request.call_count, 3)
