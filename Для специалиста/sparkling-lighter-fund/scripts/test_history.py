"""Upgrade and offline recovery without touching any account."""

import sqlite3
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from backfill import backfill
from history import Ledger, recover, state_root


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
        self.assertEqual(ledger.pending(2), {"h": 5})

    @patch("history.time.sleep")
    @patch("history.request")
    def test_failed_aggregate_page_keeps_checkpoint(self, request, sleep):
        ledger = Ledger(1, self.root)
        self.addCleanup(ledger.close)
        ledger.mark(["h"], 2, [5])
        request.side_effect = [dict(code=200, trades=[dict(trade_id=1)]), dict(code=429)]
        with self.assertRaises(RuntimeError):
            backfill(ledger, lambda: "token")
        self.assertEqual(ledger.checkpoint(), (0, None))
        self.assertEqual(ledger.pending(2), {"h": 5})
