"""Both feeds run locally. No venue, account credentials or money required."""

import asyncio
import io
import tempfile
import time
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

import feed
import market_data
import onboard
import test_stream as f
from fund_config import quota_count


def frame(**changes):
    return dict(
        dict(
            market=0,
            nonce=10,
            snapshot=True,
            bids=[],
            asks=[dict(price="10", size="2")],
            at=int(time.time() * 1000),
        ),
        **changes,
    )


class Data(unittest.TestCase):
    def test_quota_strings_and_display(self):
        for value in (0, "0", "001", "123", 123):
            self.assertEqual(quota_count(value), int(value))
            out = io.StringIO()
            with redirect_stdout(out):
                onboard.show_tier(
                    1, dict(user_tier="plus", volume_quota_remaining=value)
                )
            self.assertIn(f"quota remaining: {int(value)}\n", out.getvalue())
        for value in (
            True,
            False,
            1.0,
            "-1",
            -1,
            "1.1",
            "+0",
            "",
            " 1",
            "１",
            "1" * 100,
            None,
        ):
            self.assertIsNone(quota_count(value))

    def test_frame(self):
        market_data.validate(frame(), 0, None)
        market_data.validate(frame(snapshot=False, begin_nonce=9), 0, 9)
        for changes in (
            dict(at=0),
            dict(market=False),
            dict(market=1),
            dict(nonce=True),
            dict(snapshot=False, begin_nonce=7),
            dict(asks=None),
            dict(bids=[dict(price="nan", size="1")]),
        ):
            with self.assertRaises(ValueError):
                market_data.validate(frame(**changes), 0, 9)

    def test_network(self):
        self.assertEqual(market_data.enabled("auto"), feed.NETWORK == "mainnet")
        self.assertFalse(market_data.enabled("direct"))
        with self.assertRaises(ValueError):
            market_data.enabled("https://example.org")


class Routing(unittest.IsolatedAsyncioTestCase):
    async def open_stream(self, ws, reader):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        ledger = f.Ledger(f.ACCOUNT, tmp.name)
        self.addCleanup(ledger.close)
        stream = feed.Stream(f.ACCOUNT, ledger, [0], history=False, builder=True)
        for name, value in (("feed.connect", ws), ("market_data.read_book", reader)):
            mock = (
                patch(name, return_value=value)
                if name == "feed.connect"
                else patch(name, new=value)
            )
            mock.start()
            self.addCleanup(mock.stop)
        self.addAsyncCleanup(stream.close)
        await stream.start(3)
        return stream

    async def test_unavailable_or_testnet(self):
        calls = []

        async def offline(market, _):
            calls.append(market)
            raise OSError()

        ws = f.Socket()
        stream = await self.open_stream(ws, offline)
        self.assertEqual(calls, [0] if feed.NETWORK == "mainnet" else [])
        self.assertEqual(stream.book_sources[0], "direct")
        self.assertEqual(ws.subs.count("order_book"), 1)

    @unittest.skipUnless(feed.NETWORK == "mainnet", "mainnet routing")
    async def test_one_way_fallback_no_stale_depth_or_replay(self):
        drop, waiting, resume = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def relay(market, consume):
            self.assertEqual(market, 0)
            consume(frame())
            consume(
                frame(
                    snapshot=False,
                    begin_nonce=10,
                    nonce=11,
                    asks=[dict(price="10", size="3")],
                )
            )
            await drop.wait()
            raise OSError()

        class Slow(f.Socket):
            async def send(self, raw):
                if "order_book" in raw:
                    waiting.set()
                    await resume.wait()
                await super().send(raw)

        ws = Slow()
        stream = await self.open_stream(ws, relay)
        self.assertNotIn("order_book", ws.subs)
        self.assertEqual(stream.book_sources[0], "sparkling")
        self.assertEqual(
            (await stream.order_book_orders(0)).asks[0].remaining_base_amount, "3"
        )
        drop.set()
        await asyncio.wait_for(waiting.wait(), 1)
        self.assertTrue(stream.ready.is_set())
        self.assertFalse(stream.books_ready)
        with self.assertRaises(feed.NotReady):
            await stream.order_book_orders(0)
        resume.set()
        await asyncio.wait_for(stream.subscribed.wait(), 1)
        self.assertTrue(stream.books_ready)
        self.assertEqual(stream.book_sources[0], "direct")
        self.assertEqual(stream.books[0].nonce, 10)
        self.assertEqual(ws.subs.count("order_book"), 1)
        self.assertEqual(ws.commands, [])
