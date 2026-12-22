"""Offline regression suite. No live credentials, sockets, HTTP submissions or orders."""

import asyncio
import json
import tempfile
import unittest
from sparkling_terms import load

TEST_ID, TEST_FEE = load()
from unittest.mock import patch

import lighter
from feed import Book, NotReady, UnknownOutcome
from history import Ledger, recover
from sparkling_lighter import API, SignerClient

ACCOUNT, SLOT = 12345, 100


def fake(path, **kw):
    if path == "/api/v1/accountLimits":
        return dict(code=200, user_tier="plus")
    if path == "/api/v1/account":
        return dict(
            code=200,
            accounts=[
                dict(
                    index=ACCOUNT,
                    approved_integrators=[
                        dict(
                            account_index=TEST_ID,
                            approval_expiry=4000000000000,
                            max_perps_taker_fee=TEST_FEE,
                            max_perps_maker_fee=TEST_FEE,
                        )
                    ],
                )
            ],
        )
    if path == "/api/v1/orderBooks":
        return dict(code=200, order_books=[dict(market_id=0, market_type="perp", status="active")])
    if path == "/api/v1/nextNonce":
        return dict(code=200, nonce=7)
    raise AssertionError(path)


class Socket:
    def __init__(self):
        self.queue = asyncio.Queue()
        self.commands = []
        self.subs = []
        self.mode = "ok"

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        pass

    async def recv(self):
        return '{"type":"connected"}'

    def __aiter__(self):
        return self

    async def __anext__(self):
        return json.dumps(await self.queue.get())

    async def send(self, payload):
        msg = json.loads(payload)
        if msg["type"] == "subscribe":
            name, number = msg["channel"].split("/")
            assert ("auth" in msg) == (name in ("account_all_orders", "account_tx"))
            self.subs.append(name)
            await self.queue.put(
                dict(
                    type="subscribed/" + name,
                    channel=name + ":" + number,
                    stats={},
                    orders={},
                    txs=[],
                    trades=[],
                    order_book=dict(
                        nonce=10,
                        asks=[dict(price="10.00", size="1.00")],
                        bids=[dict(price="9.00", size="2.00")],
                    ),
                )
            )
            return
        if msg["type"] == "pong":
            return
        data = msg["data"]
        self.commands.append(msg)
        if self.mode == "drop":
            await self.queue.put(dict(type="shutdown"))
            return
        batch = msg["type"] == "jsonapi/sendtxbatch"
        txs = [json.loads(x) for x in json.loads(data["tx_infos"])] if batch else [data["tx_info"]]
        hashes = [h for h, n in sorted(self.client.unresolved.items(), key=lambda i: i[1])]
        assert len(txs) == len(hashes)
        for tx in txs:
            if tx.get("L2TxAttributes"):
                assert tx["L2TxAttributes"] == {"1": TEST_ID, "2": TEST_FEE, "3": TEST_FEE}
        if self.mode == "mismatch":
            hashes = ["wrong"]
        await self.queue.put(dict(id="stray", data=dict(code=200, tx_hash="other")))
        await self.queue.put(
            dict(
                type=msg["type"], id=data["id"], data=dict(code=200, tx_hash=hashes if batch else hashes[0])
            )
        )


class Trading(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.root = tempfile.TemporaryDirectory()
        self.addCleanup(self.root.cleanup)
        self.ws = Socket()

        def replace(name, **kw):
            mock = patch(name, **kw)
            self.addCleanup(mock.stop)
            return mock.start()

        self.http = replace("sparkling_lighter.request", side_effect=fake)
        self.history = replace("feed.recover", return_value=([], []))
        replace("feed.connect", return_value=self.ws)
        replace(
            "lighter.api.transaction_api.TransactionApi.send_tx", side_effect=AssertionError("REST trade")
        )
        replace(
            "lighter.api.transaction_api.TransactionApi.next_nonce",
            side_effect=AssertionError("REST nonce"),
        )
        key, _, err = lighter.create_api_key()
        self.assertIsNone(err)
        self.c = self.ws.client = SignerClient(url=API, account_index=ACCOUNT, api_private_keys={SLOT: key})
        self.addAsyncCleanup(self.c.close)
        await asyncio.wait_for(self.c.start([0], self.root.name), 3)
        self.http.reset_mock()
        self.history.reset_mock()

    async def test_local_rejection_preserves_cancel_nonce(self):
        for args in ({"integrator_taker_fee": TEST_FEE+1}, {"integrator_account_index": TEST_ID+1}):
            with self.assertRaises(ValueError):
                await self.c.create_order(
                    0,
                    1,
                    100,
                    300000,
                    False,
                    self.c.ORDER_TYPE_LIMIT,
                    self.c.ORDER_TIME_IN_FORCE_GOOD_TILL_TIME,
                    **args,
                )
        self.assertFalse(self.ws.commands)
        self.assertFalse(self.c.unresolved)
        await self.c.cancel_order(0, 2)
        self.assertEqual(self.ws.commands[0]["data"]["tx_info"]["Nonce"], 7)

    async def test_parallel_cancels(self):
        await asyncio.gather(*(self.c.cancel_order(0, i) for i in range(1, 51)))
        self.assertEqual([m["data"]["tx_info"]["Nonce"] for m in self.ws.commands], list(range(7, 57)))

    async def test_stale_waiter(self):
        self.c.stream.invalidate()
        with self.assertRaises(NotReady):
            await asyncio.wait_for(self.c.stream.changed(self.c.stream.revision), 0.2)

    async def test_stale_order_not_sent(self):
        self.c.stream.invalidate()
        with self.assertRaises(NotReady):
            await self.c.cancel_order(0, 1)
        self.assertFalse(self.ws.commands)
        self.assertEqual(self.c.nonce_manager.nonce[SLOT], 6)

    async def test_orders_and_cancels(self):
        c = self.c
        self.assertEqual(len(self.ws.subs), 7)
        self.assertEqual(await c.get_best_price(0, False), 1000)
        await c.create_order(
            0, 1, 100, 300000, False, c.ORDER_TYPE_LIMIT, c.ORDER_TIME_IN_FORCE_GOOD_TILL_TIME
        )
        await c.create_market_order(0, 2, 100, 300000, False)
        await c.modify_order(0, 1, 100, 300000)
        await c.cancel_order(0, 1)
        await c.cancel_all_orders(c.CANCEL_ALL_TIF_IMMEDIATE, 0)
        self.assertEqual([m["type"] for m in self.ws.commands], ["jsonapi/sendtx"] * 5)
        self.assertEqual([m["data"]["tx_info"]["Nonce"] for m in self.ws.commands], list(range(7, 12)))
        self.http.assert_not_called()
        self.history.assert_not_called()
        self.assertFalse(c.unresolved)

    async def test_batch_and_replay(self):
        c = self.c
        pairs = [c.sign_cancel_order(0, i + 1, nonce=7 + i, api_key_index=SLOT) for i in range(2)]
        args = ([v[0] for v in pairs], [v[1] for v in pairs])
        await c.send_tx_batch(*args)
        self.assertEqual(self.ws.commands[0]["type"], "jsonapi/sendtxbatch")
        self.assertEqual(json.loads(self.ws.commands[0]["data"]["tx_types"]), args[0])
        with self.assertRaises(ValueError):
            await c.send_tx_batch(*args)
        self.assertEqual(len(self.ws.commands), 1)

    async def test_bad_ack(self):
        self.ws.mode = "mismatch"
        with self.assertRaises(UnknownOutcome):
            await self.c.cancel_order(0, 1)
        self.assertTrue(self.c.unresolved)
        with self.assertRaises(UnknownOutcome):
            await self.c.cancel_order(0, 2)
        self.assertEqual(len(self.ws.commands), 1)

    async def test_shutdown_mid_request(self):
        self.ws.mode = "drop"
        with self.assertRaises(UnknownOutcome):
            await self.c.cancel_order(0, 1)
        self.assertEqual(list(self.c.unresolved.values()), [7])
        self.assertFalse(self.c.stream.ready.is_set())
        with self.assertRaises(NotReady):
            self.c.stream.snapshot()
        second = Ledger(ACCOUNT, self.root.name)
        self.assertEqual(second.pending(SLOT), self.c.unresolved)
        second.db.close()

    async def test_fill_merge(self):
        c = self.c.stream

        def emit(name, **kw):
            c.apply(dict(type="update/" + name, channel=f"{name}:{ACCOUNT}", **kw))

        emit("account_all", assets={"1": {"balance": "9"}}, positions={"0": {"sign": 1, "position": "2"}})
        emit("account_all", assets=None, positions={"0": {"position": "3"}})
        for _ in range(2):
            emit(
                "account_all_trades",
                trades={
                    "0": [
                        dict(
                            market_id=0,
                            trade_id_str="9007199254740993",
                            timestamp=1737072000111,
                            ask_account_id=ACCOUNT,
                            bid_account_id=2,
                        )
                    ]
                },
            )
        for i in [2, 3, 2]:
            emit(
                "account_aggregated_trades",
                trades=[
                    dict(
                        account_index=ACCOUNT,
                        order_id="2",
                        type="trade",
                        role="maker",
                        last_trade_id=str(i),
                        last_timestamp=1737072000111,
                        fill_count=i,
                    )
                ],
            )
        state = c.snapshot()
        self.assertEqual(state["account"]["assets"]["1"]["balance"], "9")
        self.assertEqual(state["account"]["positions"]["0"], dict(sign=1, position="3"))
        self.assertEqual(len(state["trades"]), 1)
        cursor, fill = c.ledger.since(0)[0]
        self.assertEqual(fill["trade_id_str"], "9007199254740993")
        self.assertFalse(c.ledger.since(cursor))
        self.assertEqual(state["aggregatedTrades"][0]["fill_count"], 3)

    async def test_timeout_and_late_reply(self):
        from unittest.mock import AsyncMock

        send = AsyncMock()
        with patch.object(self.ws, "send", send):
            with self.assertRaises(UnknownOutcome):
                await self.c.stream.rpc("jsonapi/sendtx", {}, "sample", timeout=0.02)
            self.assertEqual(send.await_count, 1)
            sent = json.loads(send.await_args.args[0])
            self.c.stream.reply({"id": sent["data"]["id"], "tx_hash": "sample", "code": 200})
            self.assertFalse(self.c.stream.pending)

    async def test_orders_and_txs(self):
        stream = self.c.stream
        for status in ("open", "filled"):
            order = dict(order_id="9", market_index=0, status=status)
            stream.apply(
                dict(
                    type="update/account_all_orders",
                    channel=f"account_all_orders:{ACCOUNT}",
                    orders={"0": [order]},
                )
            )
            self.assertEqual(bool(stream.orders), status == "open")
        stream.apply(
            dict(
                type="update/account_tx", channel=f"account_tx:{ACCOUNT}", txs=[dict(hash="test", status=2)]
            )
        )
        self.assertEqual(stream.txs["test"]["status"], 2)

    async def test_gap(self):
        b = Book()
        b.apply(dict(nonce=8), True)
        with self.assertRaises(NotReady):
            b.apply(dict(begin_nonce=7, nonce=9), False)

    async def test_overlapping_history(self):
        pages = [
            dict(code=200, trades=[dict(trade_id=14)], next_cursor="x"),
            dict(code=200, trades=[dict(trade_id=10)], next_cursor="y"),
            dict(code=200, trades=[]),
        ]
        with patch("history.request", side_effect=pages), patch("history.time.sleep"):
            fills, groups = recover(ACCOUNT, None, (10, 1737072000111))
            self.assertEqual([r["trade_id"] for r in fills], [14, 10])
            self.assertEqual(groups, [])


if __name__ == "__main__":
    unittest.main()
