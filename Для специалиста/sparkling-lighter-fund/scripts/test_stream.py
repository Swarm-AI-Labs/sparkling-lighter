"""Offline regression suite. No live credentials, sockets, HTTP submissions or orders."""

import asyncio
from functools import wraps
import sqlite3
from websockets.exceptions import ConnectionClosedError
import json
import tempfile
import warnings
import time
import key_limits
from history import state_root
import unittest
from sparkling_terms import load

TEST_ID, TEST_FEE = load().integrator_account_index, load().perps_fee_ticks
from unittest.mock import patch

import lighter
from feed import LIVE_GROUPS, Rejected, Book, NotReady, UnknownOutcome
from history import Ledger, recover
from sparkling_lighter import API, SignerClient, GroupOrder, TradingUnavailable, _verify

ACCOUNT, SLOT = 12345, 100


PUBLIC = "ab" * 20  # an ECDSA key as Lighter shows it
SCHNORR = "ab" * 40
LIMITS = dict(market_ids=[0], allowed_ips=["192.0.2.1"], valid_until=int(time.time()) + 86400, series=[])


def seed_policy(root, slot=SLOT, limits=LIMITS):
    folder = state_root(root)
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    (folder / f"policy-{ACCOUNT}-{slot}.sha256").write_text(key_limits.fingerprint(ACCOUNT, slot, PUBLIC, limits))


def fake(path, **kw):
    if path == "/api/v1/apikeys":
        return dict(code=200, api_keys=[dict(account_index=ACCOUNT, api_key_index=kw["api_key_index"],
                                              public_key=PUBLIC, restrictions=LIMITS.copy())])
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
            dict(type=msg["type"], id=data["id"], data=dict(code=200, tx_hash=hashes if batch else hashes[0]))
        )


class Trading(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.root = tempfile.TemporaryDirectory()
        self.addCleanup(self.root.cleanup)
        for slot in range(SLOT, SLOT + 7):
            seed_policy(self.root.name, slot)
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

    def order_params(self, **params):
        return dict(
            dict(
                market_index=0,
                client_order_index=123,
                base_amount=100,
                price=300000,
                is_ask=False,
                order_type=0,
                time_in_force=1,
            ),
            **params,
        )

    async def test_order_input_never_wraps(self):
        for field, values in {
            "price": (2**32 + 300000, 2**32, -1, 0, 1.1, True, "300000"),
            "trigger_price": (-1, 2**32, 0.5),
            "base_amount": (-1, 0, 2**48, 2**64 + 1, False),
            "is_ask": (-1, 2, 0.5, "1"),
            "reduce_only": (2, 1.0),
            "order_type": (256, -1),
            "time_in_force": (2**32, 3),
            "market_index": (True, 2**64, 255),
            "client_order_index": (-1, 2**48),
            "order_expiry": (-2, 2**63),
            "skip_nonce": (1, 256),
            "self_trade_behavior_mode": (256,),
            "api_key_index": (256 + SLOT, 255.0),
            "nonce": (-1.0, True),
        }.items():
            for value in values:
                with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                    await self.c.create_order(**self.order_params(**{field: value}))
        self.assertFalse(self.c.unresolved)
        self.assertFalse(self.c._signed)
        self.assertFalse(self.ws.commands)
        await self.c.cancel_order(0, 55)
        self.assertEqual(self.ws.commands[0]["data"]["tx_info"]["Nonce"], 7)

    async def test_unconfirmed_policy_declines_orders_but_keeps_cancellations(self):
        for slot, change in enumerate((
            {"market_ids": []}, {"allowed_ips": []}, {"valid_until": 0},
            {"allowed_ips": ["192.0.2.99"]}, {"market_ids": [0, 1]}, {"series": [{"tag": "other"}]},
        ), SLOT + 1):
            with self.subTest(change=change):
                def altered(path, **kw):
                    data = fake(path, **kw)
                    if path.endswith("/apikeys"):
                        data["api_keys"][0]["restrictions"].update(change)
                    return data
                self.http.side_effect = altered
                key, _, _ = lighter.create_api_key()
                ws = Socket()
                c = ws.client = SignerClient(url=API, account_index=ACCOUNT, api_private_keys={slot: key})
                try:
                    with patch("feed.connect", return_value=ws):
                        await asyncio.wait_for(c.start([0], self.root.name), 3)
                        self.assertFalse(c.trading_ready)
                        with self.assertRaises(RuntimeError):
                            await c.create_order(**self.order_params())
                        await c.cancel_order(0, 7)
                        self.assertEqual(len(ws.commands), 1)
                finally:
                    await c.close()

    async def test_pin_bound_to_public_key_and_rechecked(self):
        self.assertTrue(self.c.trading_ready)
        def rotated(path, **kw):
            data = fake(path, **kw)
            if path.endswith("/apikeys"):
                data["api_keys"][0]["public_key"] = "cd" * 20
            return data
        self.http.side_effect = rotated
        await self.c._prepare()
        self.assertFalse(self.c.trading_ready)
        self.assertTrue(self.c.stream.cancel_only)

    async def test_schnorr_key_trades_only_until_its_end(self):
        self.assertTrue(self.c.trading_ready)
        late = dict(LIMITS, valid_until=key_limits.SCHNORR_END + 60 * 86400)
        for now, public, ready in (
            (key_limits.SCHNORR_END - 60, SCHNORR, True),
            (key_limits.SCHNORR_END, SCHNORR, False),
            (key_limits.SCHNORR_END, PUBLIC, True),
        ):
            with self.subTest(now=now, public=public), patch("sparkling_lighter.time.time", return_value=now), patch(
                "sparkling_lighter._permissions", return_value=(public, late)
            ), warnings.catch_warnings(record=True) as seen:
                warnings.simplefilter("always")
                if ready:
                    expiry = _verify(ACCOUNT, "token", SLOT, None)[2]
                    self.assertEqual(expiry // 1000, key_limits.SCHNORR_END if public == SCHNORR else late["valid_until"])
                    self.assertEqual(bool(seen), public == SCHNORR)
                else:
                    with self.assertRaises(TradingUnavailable):
                        _verify(ACCOUNT, "token", SLOT, None)

    async def test_key_expiry_limits_active_session(self):
        self.assertLess(self.c._verified[1], self.c.approval_expires_at_ms)
        with patch("sparkling_lighter.time.time", return_value=LIMITS["valid_until"]):
            self.assertFalse(self.c.trading_ready)
            with self.assertRaises(RuntimeError):
                self.c._fields([0], {})
        self.assertFalse(self.ws.commands)

    async def test_unsigned_price_bounds_preserved(self):
        for price in (1, 2**31, 2**32 - 1):
            _, r, err = await self.c.create_order(**self.order_params(price=price))
            self.assertIsNone(err)
            self.assertIsNotNone(r)
            self.assertEqual(self.ws.commands[-1]["data"]["tx_info"]["Price"], price)

    async def test_modify_and_cancel_reject_overflow(self):
        for args in [(0, 1, 1, 2**32 + 42), (0, 1, 1, -1), (0, 1, 1, 42, 2**32 + 1), (0, 2**60, 100, 42)]:
            with self.assertRaises(ValueError):
                await self.c.modify_order(*args)
        with self.assertRaises(ValueError):
            await self.c.cancel_order(0, 2**64 + 5)
        with self.assertRaises(ValueError):
            await self.c.cancel_all_orders(0, 0, 2**64 + 255)
        with self.assertRaises(ValueError):
            self.c.sign_cancel_order(0, 1, nonce=2**64 + 7, api_key_index=SLOT)
        self.assertFalse(self.ws.commands)
        await self.c.cancel_order(0, 1)
        self.assertEqual(self.ws.commands[-1]["data"]["tx_info"]["Nonce"], 7)

    async def test_signed_fields_checked_before_send(self):
        method = lighter.SignerClient.sign_create_order

        @wraps(method)
        def changed(client, *args, **kwargs):
            kind, payload, digest, error = method(client, *args, **kwargs)
            data = json.loads(payload)
            data["Price"] += 1
            return kind, json.dumps(data), digest, error

        with (
            patch.object(lighter.SignerClient, "sign_create_order", changed),
            self.assertRaisesRegex(ValueError, "Price"),
        ):
            await self.c.create_order(**self.order_params())
        self.assertFalse(self.ws.commands)
        self.assertFalse(self.c._signed)
        await self.c.cancel_order(0, 55)
        self.assertEqual(self.ws.commands[0]["data"]["tx_info"]["Nonce"], 7)

    async def test_group_before_native_conversion(self):
        from lighter.signer_client import CreateOrderTxReq
        from dataclasses import replace

        group = [
            GroupOrder(0, 10 + i, 100, 300000, True, kind, 0, True, 300000, -1)
            for i, kind in enumerate((2, 4))
        ]
        for bad in [
            replace(group[0], price=2**32 + 300000),
            replace(group[0], is_ask=257),
            CreateOrderTxReq(Price=2**32 + 300000),
        ]:
            with self.assertRaises(ValueError):
                await self.c.create_grouped_orders(2, [bad, group[1]])
        self.assertFalse(self.ws.commands)
        _, resp, err = await self.c.create_grouped_orders(2, group)
        self.assertIsNone(err)
        self.assertIsNotNone(resp)
        tx = self.ws.commands[0]["data"]["tx_info"]
        self.assertEqual(tx["Nonce"], 7)
        self.assertEqual([o["Price"] for o in tx["Orders"]], [300000, 300000])
        self.assertEqual(len({o["OrderExpiry"] for o in tx["Orders"]}), 1)

    def test_group_defaults_share_one_timestamp_before_signing(self):
        from dataclasses import replace
        from order_checks import group_fields

        orders = [
            GroupOrder(0, 10 + i, 100, 300000, True, kind, 0, True, 300000) for i, kind in enumerate((2, 4))
        ]

        with patch("order_checks.time.time", return_value=1700000000) as clock:
            rows = group_fields(orders)
            clock.assert_called_once_with()
            expected = 1700000000000 + 28 * 86400000
            self.assertEqual([o["OrderExpiry"] for o in rows], [expected, expected])
            explicit = group_fields([replace(o, order_expiry=expected - 1000) for o in orders])
            self.assertEqual([o["OrderExpiry"] for o in explicit], [expected - 1000] * 2)

    async def test_command_debug_omits_signatures(self):
        with patch("logging.debug") as log:
            await self.c.create_order(**self.order_params())
            await self.c.modify_order(0, 123, 100, 300000)
            await self.c.cancel_order(0, 123)
            await self.c.cancel_all_orders(0, 0)
        for msg in self.ws.commands:
            sig = msg["data"]["tx_info"]["Sig"]
            self.assertTrue(bool(sig) and all(sig not in str(c) for c in log.call_args_list))

    async def test_stp_error_does_not_consume_nonce(self):
        for name in ("self_trade_behavior_mode", "self_trade_equality_mode"):
            _, resp, error = await self.c.create_order(**self.order_params(**{name: 1}))
            self.assertIsNone(resp)
            self.assertTrue(error)
        self.assertFalse(self.ws.commands)
        await self.c.cancel_order(0, 1)
        self.assertEqual(self.ws.commands[0]["data"]["tx_info"]["Nonce"], 7)

    async def test_independent_emergency_slot(self):
        # Both sockets share an account, database and state directory.
        alt = Socket()
        key, _, err = lighter.create_api_key()
        self.assertIsNone(err)
        backup = alt.client = SignerClient(url=API, account_index=ACCOUNT, api_private_keys={SLOT + 1: key})
        self.addAsyncCleanup(backup.close)
        with patch("feed.connect", return_value=alt):
            await backup.start([0], self.root.name)
        self.ws.mode = "mismatch"
        with self.assertRaises(UnknownOutcome):
            await self.c.cancel_order(0, 9)
        pending = self.c.unresolved
        self.assertTrue(pending)
        with self.assertRaises(UnknownOutcome):
            await self.c.cancel_order(0, 10)
        await backup.cancel_order(0, 10)
        await self.c.stream.close()
        await backup.cancel_order(0, 11)
        self.assertEqual(self.c.unresolved, pending)
        self.assertFalse(backup.unresolved)
        self.assertEqual(
            [(m["data"]["tx_info"]["ApiKeyIndex"], m["data"]["tx_info"]["Nonce"]) for m in alt.commands],
            [(SLOT + 1, 7), (SLOT + 1, 8)],
        )

    async def test_restart_after_ack_does_not_reuse_unverified_nonce(self):
        _, resp, _ = await self.c.create_order(**self.order_params())
        original = self.c
        await original.close()
        ws = Socket()
        client = ws.client = SignerClient(
            url=API, account_index=ACCOUNT, api_private_keys=original.api_key_dict.copy()
        )
        self.addAsyncCleanup(client.close)
        with patch("feed.connect", return_value=ws):
            await client.start([0], self.root.name)
        self.assertEqual(client.unresolved, {resp.tx_hash: 7})
        with self.assertRaises(UnknownOutcome):
            await client.cancel_order(0, 22)
        self.assertFalse(ws.commands)
        client.stream.apply(
            dict(
                type="update/account_tx",
                channel=f"account_tx:{ACCOUNT}",
                txs=[dict(hash=resp.tx_hash, nonce=7, status=0)],
            )
        )
        await client._worker
        await client.cancel_order(0, 22)
        self.assertEqual([x["data"]["tx_info"]["Nonce"] for x in ws.commands], [7])

    async def test_after_ack_commit_error_remains_uncertain(self):
        with (
            patch.object(self.c.ledger, "acknowledge", side_effect=sqlite3.OperationalError("locked")),
            self.assertRaises(UnknownOutcome),
        ):
            await self.c.cancel_order(0, 2)
        self.assertEqual(list(self.c.unresolved.values()), [7])
        self.assertEqual(self.c.unresolved, self.c.ledger.pending(SLOT))
        self.assertEqual(len(self.ws.commands), 1)

    async def test_ack_failed_consumed_and_reconnect(self):
        _, resp, _ = await self.c.create_order(**self.order_params())

        def consumed(path, **kw):
            return dict(code=200, nonce=8) if path.endswith("nextNonce") else fake(path, **kw)

        self.http.side_effect = consumed
        self.emit_tx(resp.tx_hash, 0, nonce=7)
        await self.c._worker
        await self.c._prepare()
        await self.c.cancel_order(0, 12)
        self.assertEqual([m["data"]["tx_info"]["Nonce"] for m in self.ws.commands], [7, 8])

    async def test_synthetic_history_snapshot_identity(self):
        if not LIVE_GROUPS:
            self.assertIsNone(self.c.stream.snapshot()["aggregatedTrades"])
            return
        rows = [
            dict(
                account_index=ACCOUNT,
                market_id=m,
                order_id="0",
                type="market-settlement",
                role="taker",
                first_trade_id=str(i),
                last_trade_id=str(i),
                last_timestamp=1793808698879 + i,
                fill_count=1,
            )
            for m, i in ((0, 11), (1, 11), (1, 12))
        ]
        for _ in range(2):
            self.c.stream.apply(
                dict(
                    type="update/account_aggregated_trades",
                    channel=f"account_aggregated_trades:{ACCOUNT}",
                    trades=rows,
                )
            )
            await asyncio.wait_for(self.c.stream._history_queue.join(), 1)
        self.assertEqual(len(self.c.stream.snapshot()["aggregatedTrades"]), 3)
        self.assertEqual(len(self.c.ledger.recent(True)), 3)

    async def test_outer_refusal_with_nested_message(self):
        async def reject(frame):
            self.c.stream.reply(
                {"id": json.loads(frame)["data"]["id"], "code": 21739, "data": {"message": "margin"}}
            )

        with patch.object(self.ws, "send", reject), self.assertRaises(Rejected):
            await self.c.cancel_order(0, 1)
        self.assertFalse(self.c.unresolved)
        await self.c.cancel_order(0, 2)
        self.assertEqual(self.ws.commands[0]["data"]["tx_info"]["Nonce"], 7)

    async def test_conflicting_outer_hash(self):
        async def reject(frame):
            self.c.stream.reply(
                {"id": json.loads(frame)["data"]["id"], "tx_hash": "other", "data": {"code": 21739}}
            )

        with patch.object(self.ws, "send", reject), self.assertRaises(UnknownOutcome):
            await self.c.cancel_order(0, 1)
        self.assertTrue(self.c.unresolved)

    async def test_ack_floor_after_later_failure(self):
        await self.c.cancel_order(0, 1)
        await self.c.cancel_order(0, 2)
        a, b = self.c._accepted
        self.emit_tx(a, 2)
        self.emit_tx(b, 0)
        await self.c._worker
        self.assertFalse(await self.c.reconcile_pending())
        with self.assertRaises(UnknownOutcome):
            await self.c.cancel_order(0, 3)
        self.http.side_effect = lambda *a, **k: dict(code=200, nonce=8)
        self.assertTrue(await self.c.reconcile_pending())
        await self.c.cancel_order(0, 4)
        self.assertEqual(self.ws.commands[-1]["data"]["tx_info"]["Nonce"], 8)

    async def test_receipt_updated_during_http(self):
        await self.c._mark(["pending"], [7])
        started = asyncio.Event()
        resume = asyncio.Event()

        async def read(token):
            started.set()
            await resume.wait()
            return 7

        with patch.object(self.c, "_read_nonce", read):
            self.emit_tx("pending", 0)
            await asyncio.wait_for(started.wait(), 1)
            self.emit_tx("pending", 2)
            resume.set()
            await asyncio.wait_for(self.c._worker, 1)
        self.assertEqual(self.c.unresolved, {"pending": 7})

    async def test_late_refusal_stale_cursor(self):
        await self.c._mark(["pending"], [8])
        self.c._on_refusal("pending")
        await self.c._worker
        self.assertEqual(self.c.unresolved, {"pending": 8})

    async def test_busy_db_yields_to_event_loop(self):
        journal = self.c.ledger.journal
        other = sqlite3.connect(journal.execute("PRAGMA database_list").fetchone()[2])
        try:
            other.execute("BEGIN IMMEDIATE")
            task = asyncio.create_task(self.c.cancel_order(0, 1))
            for _ in range(5):
                await asyncio.sleep(0.01)
                self.assertFalse(task.done())
                self.assertFalse(self.ws.commands)
        finally:
            other.close()
        await asyncio.wait_for(task, 1)
        self.assertEqual(self.ws.commands[0]["data"]["tx_info"]["Nonce"], 7)

    async def test_cancel_during_journal_write(self):
        import threading

        entered = threading.Event()
        release = threading.Event()
        original = self.c.ledger.mark

        def hold(*args):
            entered.set()
            if not release.wait(1):
                raise AssertionError("event loop blocked by SQLite")
            original(*args)

        with patch.object(self.c.ledger, "mark", hold):
            task = asyncio.create_task(self.c.cancel_order(0, 1))
            self.assertTrue(await asyncio.to_thread(entered.wait, 1))
            task.cancel()
            await asyncio.sleep(0.01)
            release.set()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertFalse(self.c.unresolved)
        self.assertFalse(self.ws.commands)
        self.assertFalse(self.c._signed)
        await self.c.cancel_order(0, 2)
        self.assertEqual(self.ws.commands[0]["data"]["tx_info"]["Nonce"], 7)

    async def test_locked_history_does_not_stop_ws_ack(self):
        db = sqlite3.connect(self.c.ledger.db.execute("PRAGMA database_list").fetchone()[2])
        try:
            db.execute("BEGIN IMMEDIATE")
            self.c.stream.apply(
                dict(
                    type="update/account_all_trades",
                    channel=f"account_all_trades:{ACCOUNT}",
                    trades=[
                        dict(
                            market_id=0,
                            trade_id=1,
                            timestamp=1737072000111,
                            ask_account_id=ACCOUNT,
                            bid_account_id=2,
                        )
                    ],
                )
            )
            with self.assertRaises(NotReady):
                self.c.stream.snapshot()
            await asyncio.wait_for(self.c.cancel_order(0, 5), 0.8)
        finally:
            db.close()
        await asyncio.wait_for(self.c.stream._history_queue.join(), 1)
        self.assertEqual(self.c.stream.snapshot()["trades"][0]["trade_id"], 1)

    async def test_network_pair_and_fixed_fee(self):
        from sparkling_terms import NETWORK, WS_URL

        self.assertEqual(self.c.chain_id, 300 if NETWORK == "testnet" else 304)
        self.assertEqual(TEST_FEE, 50)
        self.assertEqual(WS_URL, API.replace("https:", "wss:") + "/stream")
        with self.assertRaises(ValueError):
            SignerClient(
                url=API,
                chain_id=300 if NETWORK == "mainnet" else 304,
                account_index=ACCOUNT,
                api_private_keys={},
            )
        self.assertEqual(self.c.ledger.folder.name == "testnet", NETWORK == "testnet")

    async def test_local_rejection_preserves_cancel_nonce(self):
        for args in ({"integrator_taker_fee": TEST_FEE + 1}, {"integrator_account_index": TEST_ID + 1}):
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

    async def test_correlated_rejection_then_cancel(self):
        for code in (21739, 21301, 23000, 21104):

            async def reject(frame):
                ident = json.loads(frame)["data"]["id"]
                if code == 21739:
                    self.c.stream.reply({"error": {"code": code, "id": ident}})
                else:
                    self.c.stream.reply({"id": ident, "code": code})

            with patch.object(self.ws, "send", reject), self.assertRaises(Rejected) as cm:
                await self.c.create_order(
                    0,
                    1,
                    100,
                    300000,
                    False,
                    self.c.ORDER_TYPE_LIMIT,
                    self.c.ORDER_TIME_IN_FORCE_GOOD_TILL_TIME,
                )
            self.assertEqual(cm.exception.code, code)
            self.assertFalse(self.c.unresolved)
            self.assertFalse(self.c._signed)
            self.assertEqual(self.c.nonce_manager.nonce[SLOT], 6)
        await self.c.cancel_order(0, 25)
        self.assertEqual(self.ws.commands[-1]["data"]["tx_info"]["Nonce"], 7)

    async def test_ambiguous_server_error_is_not_rejection(self):
        async def error(frame):
            ident = json.loads(frame)["data"]["id"]
            self.c.stream.reply({"id": ident, "error": {"code": 29500}})

        with patch.object(self.ws, "send", error), self.assertRaises(UnknownOutcome):
            await self.c.cancel_order(0, 1)
        self.assertEqual(list(self.c.unresolved.values()), [7])

    async def test_busy_pending_rolls_back(self):
        db = self.c.ledger.journal
        self.assertGreaterEqual(db.execute("PRAGMA busy_timeout").fetchone()[0], 1000)
        db.execute("PRAGMA busy_timeout=1")
        other = sqlite3.connect(db.execute("PRAGMA database_list").fetchone()[2])
        try:
            other.execute("BEGIN IMMEDIATE")
            with self.assertRaises(sqlite3.OperationalError):
                await self.c.cancel_order(0, 1)
            self.assertFalse(self.ws.commands)
            self.assertFalse(self.c._signed)
            self.assertFalse(self.c.unresolved)
            self.assertEqual(self.c.nonce_manager.nonce[SLOT], 6)
        finally:
            other.close()
        await self.c.cancel_order(0, 2)
        self.assertEqual(self.ws.commands[0]["data"]["tx_info"]["Nonce"], 7)

    async def test_batch_mark_failure_drops_signatures(self):
        pairs = [self.c.sign_cancel_order(0, n, nonce=n, api_key_index=SLOT) for n in (7, 8)]
        with patch.object(self.c.ledger, "mark", side_effect=sqlite3.OperationalError("locked")):
            with self.assertRaises(sqlite3.OperationalError):
                await self.c.send_tx_batch([x[0] for x in pairs], [x[1] for x in pairs])
        self.assertFalse(self.ws.commands)
        self.assertFalse(self.c._signed)
        await self.c.cancel_order(0, 3)
        self.assertEqual(self.ws.commands[0]["data"]["tx_info"]["Nonce"], 7)

    async def test_history_lock_does_not_block_cancel(self):
        other = sqlite3.connect(self.c.ledger.db.execute("PRAGMA database_list").fetchone()[2])
        try:
            other.execute("BEGIN IMMEDIATE")
            await self.c.cancel_order(0, 3)
            self.assertEqual(len(self.ws.commands), 1)
        finally:
            other.close()

    def emit_tx(self, digest, status, **fields):
        self.c.stream.apply(
            dict(
                type="update/account_tx",
                channel=f"account_tx:{ACCOUNT}",
                txs=[dict(hash=digest, status=status, **fields)],
            )
        )

    async def test_wait_for_late_execution(self):
        started = asyncio.Event()

        async def slow_send(frame):
            started.set()
            await asyncio.Event().wait()

        with patch.object(self.ws, "send", slow_send):
            task = asyncio.create_task(self.c.cancel_order(0, 1))
            await asyncio.wait_for(started.wait(), 1)
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(task, 0.02)
        (digest,) = self.c.unresolved
        self.emit_tx(digest, 1)
        await self.c._worker
        self.assertTrue(self.c.unresolved)
        self.emit_tx(digest, 2, api_key_index=SLOT + 1)
        await self.c._worker
        self.assertTrue(self.c.unresolved)
        self.emit_tx(digest, 2, api_key_index=SLOT)
        await self.c._worker
        self.assertTrue(self.c.unresolved, "stale nextNonce must not unlock an executed tx")
        self.http.side_effect = lambda *a, **k: dict(code=200, nonce=8)
        self.emit_tx(digest, 2, api_key_index=SLOT, account_index=ACCOUNT, nonce=7)
        await self.c._worker
        self.assertFalse(self.c.unresolved)
        await self.c.cancel_order(0, 2)
        self.assertEqual([x["data"]["tx_info"]["Nonce"] for x in self.ws.commands], [8])

    async def test_event_before_connection_closed(self):
        async def fail(frame):
            (digest,) = self.c.unresolved
            self.emit_tx(digest, 0)
            raise ConnectionClosedError(None, None)

        with patch.object(self.ws, "send", fail), self.assertRaises(UnknownOutcome):
            await self.c.cancel_order(0, 1)
        await self.c._worker
        self.assertFalse(self.c.unresolved)
        await self.c.cancel_order(0, 2)
        self.assertEqual(self.ws.commands[0]["data"]["tx_info"]["Nonce"], 7)

    async def test_consumed_failure_by_hash_after_disconnect(self):
        async def fail(frame):
            raise ConnectionClosedError(None, None)

        with patch.object(self.ws, "send", fail), self.assertRaises(UnknownOutcome):
            await self.c.cancel_order(0, 1)
        (h,) = self.c.unresolved
        self.http.side_effect = [dict(code=21500)]
        self.assertFalse(await self.c.reconcile_pending(lookup=True))
        self.http.side_effect = [dict(code=200, hash=h, status=0), dict(code=200, nonce=8)]
        self.assertTrue(await self.c.reconcile_pending(lookup=True))
        await self.c.cancel_order(0, 2)
        self.assertEqual(self.ws.commands[0]["data"]["tx_info"]["Nonce"], 8)

    async def test_partial_batch_needs_all_receipts(self):
        self.c.ledger.mark(["a", "b"], SLOT, [7, 8])
        self.emit_tx("a", 2)
        await self.c._worker
        self.assertEqual(len(self.c.unresolved), 2)
        self.http.side_effect = lambda *a, **k: dict(code=200, nonce=8)
        self.emit_tx("b", 0)
        await self.c._worker
        self.assertFalse(self.c.unresolved)
        await self.c.cancel_order(0, 4)
        self.assertEqual(self.ws.commands[-1]["data"]["tx_info"]["Nonce"], 8)

    async def test_sequencer_failure_after_ack(self):
        await self.c.cancel_order(0, 1)
        (h,) = self.c._accepted
        self.emit_tx(h, 0)
        await self.c._worker
        await self.c.cancel_order(0, 2)
        self.assertEqual([x["data"]["tx_info"]["Nonce"] for x in self.ws.commands], [7, 7])

    async def test_reconnect_after_ack_without_execution(self):
        await self.c.cancel_order(0, 1)
        (digest,) = self.c._accepted
        await self.c._prepare()
        self.assertEqual(self.c.unresolved, {digest: 7})
        with self.assertRaises(UnknownOutcome):
            await self.c.cancel_order(0, 2)
        self.emit_tx(digest, 0)
        await self.c._worker
        await self.c.cancel_order(0, 3)
        self.assertEqual(self.ws.commands[-1]["data"]["tx_info"]["Nonce"], 7)

    async def test_api_batch_rejection_releases_all_nonces(self):
        async def reject(frame):
            self.c.stream.reply({"id": json.loads(frame)["data"]["id"], "error": {"code": 21739}})

        pairs = [self.c.sign_cancel_order(0, n, nonce=n, api_key_index=SLOT) for n in (7, 8)]
        with patch.object(self.ws, "send", reject), self.assertRaises(Rejected):
            await self.c.send_tx_batch([x[0] for x in pairs], [x[1] for x in pairs])
        self.assertFalse(self.c.unresolved)
        self.assertFalse(self.c._signed)
        await self.c.cancel_order(0, 2)
        self.assertEqual(self.ws.commands[0]["data"]["tx_info"]["Nonce"], 7)

    async def test_unmatched_error_never_releases_nonce(self):
        async def error(frame):
            self.c.stream.reply({"id": json.loads(frame)["data"]["id"], "code": 21739, "tx_hash": "other"})

        with patch.object(self.ws, "send", error), self.assertRaises(UnknownOutcome):
            await self.c.cancel_order(0, 1)
        self.assertTrue(self.c.unresolved)
        self.emit_tx("unrelated", 2)
        self.assertFalse(await self.c.reconcile_pending())

    async def test_wait_for_late_rejection(self):
        sent = asyncio.get_running_loop().create_future()

        async def submit(frame):
            sent.set_result(json.loads(frame)["data"]["id"])

        with patch.object(self.ws, "send", submit):
            task = asyncio.create_task(self.c.cancel_order(0, 9))
            ident = await asyncio.wait_for(sent, 1)
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(task, 0.02)
        self.assertTrue(self.c.unresolved)
        self.c.stream.reply({"id": ident, "error": {"code": 21739}})
        await self.c._worker
        self.assertFalse(self.c.unresolved)
        await self.c.cancel_order(0, 10)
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
        self.assertEqual(len(self.ws.subs), 7 if LIVE_GROUPS else 6)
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
        second.close()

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
        for i in [2, 3, 2] if LIVE_GROUPS else []:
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
        await asyncio.wait_for(c._history_queue.join(), 2)
        state = c.snapshot()
        self.assertEqual(state["account"]["assets"]["1"]["balance"], "9")
        self.assertEqual(state["account"]["positions"]["0"], dict(sign=1, position="3"))
        self.assertEqual(len(state["trades"]), 1)
        cursor, fill = (await c.ledger.since_async(0))[0]
        self.assertEqual(fill["trade_id_str"], "9007199254740993")
        self.assertFalse(await c.ledger.since_async(cursor))
        if LIVE_GROUPS:
            self.assertEqual(state["aggregatedTrades"][0]["fill_count"], 3)
        else:
            self.assertIsNone(state["aggregatedTrades"])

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
            dict(type="update/account_tx", channel=f"account_tx:{ACCOUNT}", txs=[dict(hash="test", status=2)])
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
