"""Upgrade and offline recovery without touching any account."""

import sqlite3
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
