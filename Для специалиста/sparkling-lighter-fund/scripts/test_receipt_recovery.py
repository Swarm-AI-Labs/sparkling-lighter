"""Offline regression checks for the five additional 1.7.0 audit scenarios."""

import asyncio
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import patch

import test_stream as f
import feed
import history


class Audit(f.Trading):
    async def test_rest_conflict_survives_restart(self):
        self.ws.mode = "mismatch"
        with self.assertRaises(feed.UnknownOutcome):
            await self.c.cancel_order(0, 7)
        (h,) = self.c.unresolved
        self.http.side_effect = [dict(code=200, hash=h, status=2, nonce=7, api_key_index=f.SLOT + 1)]
        self.assertFalse(await self.c.reconcile_pending(lookup=True))
        # Verify the durable state *before* shutdown can flush memory.
        self.assertTrue(
            self.c.ledger.journal.execute(
                "SELECT 1 FROM conflicts WHERE hash=? AND slot=?", (h, f.SLOT)
            ).fetchone()
        )
        keys = self.c.api_key_dict.copy()
        await self.c.close()
        self.http.side_effect = f.fake
        alt = f.Socket()
        c = alt.client = f.SignerClient(url=f.API, account_index=f.ACCOUNT, api_private_keys=keys)
        self.addAsyncCleanup(c.close)
        with patch("feed.connect", return_value=alt):
            await asyncio.wait_for(c.start([0], self.root.name), 3)
            self.http.side_effect = [dict(code=200, hash=h, status=0, nonce=7), dict(code=200, nonce=7)]
            self.assertFalse(await c.reconcile_pending(lookup=True))
            self.assertFalse(c.trading_ready)
            self.http.side_effect = [
                dict(code=200, hash=h, status=2, nonce=7, api_key_index=f.SLOT, account_index=f.ACCOUNT),
                dict(code=200, nonce=8),
            ]
            self.assertTrue(await c.reconcile_pending(lookup=True))
            self.assertEqual(c._next, 8)

    async def test_retired_marker_clean_close(self):
        _, resp, _ = await self.c.cancel_order(0, 1)
        self.emit_tx(resp.tx_hash, 0, nonce=7)
        await self.c._worker
        self.assertTrue(self.c.trading_ready)
        await self.c.close()
        copy = history.Ledger(f.ACCOUNT, self.root.name)
        self.addCleanup(copy.close)
        copy.load_pending(f.SLOT)
        self.assertFalse(copy.outstanding())

    async def test_failure_retains_all_dependents_until_reconciled(self):
        for i in [1, 2, 3]:
            await self.c.cancel_order(0, i)
        a, b, c = self.c._accepted
        self.emit_tx(a, 0, nonce=7)
        self.emit_tx(a, 1, nonce=7)
        self.emit_tx(c, 2, nonce=9)
        await self.c._worker
        self.assertEqual(set(self.c.unresolved), {a, b, c})
        self.assertFalse(self.c.trading_ready)
        self.http.side_effect = [
            dict(code=200, hash=a, status=0, nonce=7),
            dict(code=200, hash=b, status=2, nonce=8),
            dict(code=200, nonce=10),
        ]
        self.assertTrue(await self.c.reconcile_pending(lookup=True))
        self.assertTrue(self.c.trading_ready)
        self.assertEqual(self.c._next, 10)
        self.assertEqual(len(self.ws.commands), 3)

    async def test_conflict_between_rest_receipts(self):
        self.ws.mode = "mismatch"
        with self.assertRaises(feed.UnknownOutcome):
            await self.c.create_order(**self.order_params())
        (h,) = self.c.unresolved
        self.http.side_effect = [
            dict(code=200, hash=h, status=2, nonce=8, api_key_index=f.SLOT, account_index=f.ACCOUNT),
            dict(code=200, hash=h, status=0, nonce=7, api_key_index=f.SLOT, account_index=f.ACCOUNT),
            dict(code=200, nonce=7),
        ]
        self.assertFalse(await self.c.reconcile_pending(lookup=True))
        result = await self.c.reconcile_pending(lookup=True)
        self.ws.mode = "ok"
        if result and self.c.trading_ready:
            await self.c.cancel_order(0, 22)
        self.assertEqual(
            [x["data"]["tx_info"]["Nonce"] for x in self.ws.commands],
            [7],
            "Conflicting REST receipts permitted nonce reuse",
        )

    async def test_failure_overwritten_before_worker(self):
        await self.c.cancel_order(0, 1)
        await self.c.cancel_order(0, 2)
        a, b = self.c._accepted
        self.http.side_effect = lambda *args, **kw: dict(code=200, nonce=9)
        self.emit_tx(a, 0, nonce=7)
        self.emit_tx(a, 1, nonce=7)
        await asyncio.wait_for(self.c._worker, 3)
        self.assertFalse(
            self.c.trading_ready,
            f"Ready despite a superseded failure. Remaining ACKs={len(self.c._accepted)}, pending={len(self.c.unresolved)}",
        )

    async def test_busy_cleanup_releases_slot_and_preserves_marker(self):
        _, resp, _ = await self.c.cancel_order(0, 1)
        self.emit_tx(resp.tx_hash, 0, nonce=7)
        await self.c._worker
        ledger = self.c.ledger
        ledger.journal.execute("PRAGMA busy_timeout=1")
        other = sqlite3.connect(ledger.folder / f"pending-{f.ACCOUNT}.db")
        try:
            other.execute("BEGIN IMMEDIATE")
            with self.assertRaises(sqlite3.OperationalError):
                await self.c.close()
        finally:
            other.close()
        self.assertIsNone(self.c._lock_file)
        copy = history.Ledger(f.ACCOUNT, self.root.name)
        self.addCleanup(copy.close)
        copy.load_pending(f.SLOT)
        self.assertIn(resp.tx_hash, copy.conflicts)

    async def test_close_before_failure_worker(self):
        await self.c.cancel_order(0, 1)
        await self.c.cancel_order(0, 2)
        accepted = self.c._accepted.copy()
        first = next(iter(accepted))
        with patch.object(self.c, "_schedule_check"):
            self.emit_tx(first, 0, nonce=7)
            self.emit_tx(first, 1, nonce=7)
            await self.c.close()
        copy = history.Ledger(f.ACCOUNT, self.root.name)
        self.addCleanup(copy.close)
        copy.load_pending(f.SLOT)
        self.assertEqual(copy.outstanding(), accepted)
        self.assertEqual(sorted(accepted.values()), [7, 8])

    async def test_restart_at_last_commit(self):
        # Copy committed data at the crash boundary. No process is killed.
        _, resp, _ = await self.c.create_order(**self.order_params())
        start, copied = asyncio.Event(), asyncio.Event()
        allow, resume = threading.Event(), threading.Event()
        loop = asyncio.get_running_loop()
        original = self.c.ledger.commit_resolution
        with tempfile.TemporaryDirectory() as newroot:
            reloaded = history.Ledger(f.ACCOUNT, newroot)
            self.addCleanup(reloaded.close)

            def stop(*args):
                loop.call_soon_threadsafe(start.set)
                if not allow.wait(5):
                    raise RuntimeError("latch")
                original(*args)
                self.c.ledger.journal.backup(reloaded.journal)
                loop.call_soon_threadsafe(copied.set)
                if not resume.wait(5):
                    raise RuntimeError("latch")

            with patch.object(self.c.ledger, "commit_resolution", stop):
                self.emit_tx(resp.tx_hash, 0, nonce=7)
                try:
                    await asyncio.wait_for(start.wait(), 3)
                    self.emit_tx(resp.tx_hash, 2, nonce=7)
                    allow.set()
                    await asyncio.wait_for(copied.wait(), 3)
                finally:
                    allow.set()
                    resume.set()
                await asyncio.wait_for(self.c._worker, 3)
            self.assertTrue(self.c.unresolved)
            ack, floor = reloaded.load_pending(f.SLOT)
            self.assertIn(resp.tx_hash, reloaded.conflicts)
            has_marker = resp.tx_hash in ack or resp.tx_hash in reloaded.outstanding()
            self.assertTrue(has_marker or floor >= 8, f"Restart snapshot has no marker and floor={floor}")

    async def test_double_task_cancel(self):
        loop = asyncio.get_running_loop()
        reached = [asyncio.Event(), asyncio.Event()]
        allow = [threading.Event(), threading.Event()]
        commit = self.c.ledger.acknowledge
        mark = self.c.ledger.mark

        def delayed(*args):
            loop.call_soon_threadsafe(reached[0].set)
            if not allow[0].wait(5):
                raise RuntimeError("latch")
            return commit(*args)

        def delayed_mark(*args):
            if reached[0].is_set():
                loop.call_soon_threadsafe(reached[1].set)
                if not allow[1].wait(5):
                    raise RuntimeError("latch")
            return mark(*args)

        with (
            patch.object(self.c.ledger, "acknowledge", delayed),
            patch.object(self.c.ledger, "mark", delayed_mark),
        ):
            task = asyncio.create_task(self.c.create_order(**self.order_params()))
            try:
                for i in range(2):
                    await asyncio.wait_for(reached[i].wait(), 3)
                    task.cancel()
                    allow[i].set()
                with self.assertRaises(asyncio.CancelledError):
                    await task
            finally:
                for event in allow:
                    event.set()
        (h,) = self.c.unresolved
        self.http.side_effect = lambda *args, **kw: dict(code=200, nonce=8)
        self.emit_tx(h, 2, nonce=7)
        await asyncio.wait_for(self.c._worker, 3)
        results = await self.c.interrupted_submissions()
        self.assertTrue(
            h in results or h in self.c.unresolved,
            "After two cancellations and execution both lists are empty",
        )

    async def test_json_rate_limit_during_history(self):
        second = f.Socket()
        key, _, err = f.lighter.create_api_key()
        self.assertIsNone(err)
        c = second.client = f.SignerClient(
            url=f.API, account_index=f.ACCOUNT, api_private_keys={f.SLOT + 1: key}
        )
        self.addAsyncCleanup(c.close)
        with (
            patch("feed.connect", return_value=second),
            patch("feed.recover", history.recover),
            patch("history.request", return_value={"code": 429}),
        ):
            await asyncio.wait_for(c.start([0], self.root.name), 3)
            self.assertTrue(c.stream.cancel_only)
            self.assertTrue(c.stream.retry_verification, "No scheduled recovery for JSON 429")


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(Audit(n) for n in sorted(vars(Audit)) if n.startswith("test_"))


if __name__ == "__main__":
    unittest.main()
