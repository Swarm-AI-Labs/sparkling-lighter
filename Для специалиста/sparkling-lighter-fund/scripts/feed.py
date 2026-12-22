"""Lighter Core WS snapshots, deltas and RPC. One event loop owns the state."""

import asyncio
import copy
import json
import random
import time
import uuid
from decimal import Decimal
from types import SimpleNamespace
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed

from history import recover

URL = "wss://mainnet.zklighter.elliot.ai/stream"
PUBLIC = ("account_all", "user_stats", "account_all_trades", "account_aggregated_trades")
PRIVATE = ("account_all_orders", "account_tx")


class NotReady(RuntimeError):
    pass


# Lighter's documented API-side validation errors. Don't treat arbitrary
# 4xx/5xx, "tx not found", serialization failures or future codes as rejection.
API_REJECTIONS = frozenset(
    {
        400,
        403,
        405,
        422,
        429,
        20001,
        20008,
        20011,
        20012,
        20013,
        20558,
        *range(21100, 21164),
        *range(21200, 21235),
        21236,
        *range(21300, 21306),
        21307,
        21308,
        21309,
        21400,
        21401,
        21501,
        *range(21504, 21509),
        *range(21511, 21517),
        *range(21518, 21522),
        *range(21700, 21730),
        *range(21733, 21746),
        21747,
        21748,
        21751,
        21752,
        21753,
        23000,
        30000,
        30001,
        30007,
        30008,
        30009,
        30010,
        30013,
    }
)


def rejected(result):
    code = result.get("code")
    return type(code) is int and not result.get("tx_hash") and code in API_REJECTIONS


class Rejected(RuntimeError):
    """Correlated API rejection before queueing. No nonce was consumed."""

    def __init__(self, code):
        self.code = code
        super().__init__(f"Lighter rejected the request (code {code})")


class UnknownOutcome(RuntimeError):
    pass


def rows(data):
    if data is None:
        return []
    if isinstance(data, dict):
        return [item for group in data.values() for item in group]
    if not isinstance(data, list):
        raise ValueError("Bad feed rows")
    return data


def merge(target, delta):
    for k, v in delta.items():
        if v is None:
            continue
        if isinstance(v, dict) and isinstance(target.get(k), dict):
            merge(target[k], v)
        else:
            target[k] = v


class Book:
    def __init__(self):
        self.bids, self.asks = {}, {}
        self.nonce = None

    def apply(self, data, snapshot):
        if snapshot:
            self.bids.clear()
            self.asks.clear()
        elif self.nonce is None or int(data["begin_nonce"]) != self.nonce:
            raise NotReady("Order book gap")
        for name in ("bids", "asks"):
            side = getattr(self, name)
            for change in data.get(name) or []:
                price, size = Decimal(change["price"]), Decimal(change["size"])
                if not size:
                    side.pop(price, None)
                elif price > 0 and size > 0:
                    side[price] = (change["price"], change["size"])
                else:
                    raise NotReady("Invalid depth")
        self.nonce = int(data["nonce"])

    def depth(self, limit):
        def side(levels, reverse):
            return [
                SimpleNamespace(price=levels[p][0], remaining_base_amount=levels[p][1])
                for p in sorted(levels, reverse=reverse)[:limit]
            ]

        return SimpleNamespace(bids=side(self.bids, True), asks=side(self.asks, False))


class Stream:
    def __init__(self, account, ledger, markets=(), prepare=None, history=True):
        self.account, self.ledger, self.prepare = account, ledger, prepare
        self.markets, self.history = tuple(dict.fromkeys(markets)), history
        self.channels = {f"{name}:{account}" for name in PUBLIC + (PRIVATE if prepare else ())}
        self.channels.update(f"order_book:{m}" for m in self.markets)
        self.ready, self.signal = asyncio.Event(), asyncio.Event()
        self.pending = {}
        self.on_tx = None
        self.on_refusal = None
        self._last_request = None
        self.generation = self.revision = 0
        self.ws = self.runner = self.last_error = None

    def notify(self):
        self.revision += 1
        self.signal.set()
        self.signal = asyncio.Event()

    def invalidate(self):
        self.ready.clear()
        for future in self.pending.values():
            if not future.done():
                future.set_exception(UnknownOutcome("Socket closed. Reconcile pending hashes."))
        self.notify()

    def require(self):
        if not self.ready.is_set() or getattr(self.ws, "close_code", None) is not None:
            raise NotReady("Waiting for fresh WebSocket snapshots and reconciliation")

    def snapshot(self, limit=100):
        self.require()
        return dict(
            revision=self.revision,
            generation=self.generation,
            account=copy.deepcopy(self.state),
            stats=copy.deepcopy(self.stats),
            orders=copy.deepcopy(self.orders),
            transactions=copy.deepcopy(self.txs),
            trades=self.ledger.recent(False, limit),
            aggregatedTrades=self.ledger.recent(True, limit),
        )

    async def changed(self, revision):
        while self.revision == revision:
            self.require()
            await self.signal.wait()
        self.require()
        return self.revision

    async def order_book_orders(self, market_index, limit=100, **kw):
        self.require()
        if market_index not in self.books:
            raise NotReady("Subscribe to this order book at connect()")
        return self.books[market_index].depth(limit)

    async def start(self, timeout=60):
        self.runner = asyncio.create_task(self.run())
        try:
            await asyncio.wait_for(self.ready.wait(), timeout)
        except BaseException:
            await self.close()
            raise

    async def close(self):
        self.invalidate()
        if self.runner:
            self.runner.cancel()
            await asyncio.gather(self.runner, return_exceptions=True)
            self.runner = None

    async def run(self):
        delay = 1
        while True:
            try:
                started = time.monotonic()
                token = await self.prepare() if self.prepare else None
                async with connect(
                    URL,
                    open_timeout=10,
                    close_timeout=2,
                    ping_interval=20,
                    ping_timeout=10,
                    max_size=16 * 1024 * 1024,
                    max_queue=128,
                    additional_headers={"Authorization": token} if token else None,
                ) as ws:
                    try:
                        await self.session(ws, token)
                    finally:
                        self.invalidate()
                        self.ws = None
            except Exception as exc:
                self.last_error = type(exc).__name__
                if isinstance(exc, NotReady) or "recovery budget" in str(exc):
                    self.last_error = str(exc)
                if time.monotonic() - started > 60:
                    delay = 1
                status = getattr(getattr(exc, "response", None), "status_code", None) or getattr(
                    exc, "code", None
                )
                if status in (405, 429) or isinstance(exc, Throttled) or "recovery budget" in str(exc):
                    delay = 60
                await asyncio.sleep(delay + random.uniform(0, delay / 3))
                delay = min(60, delay * 2)

    async def session(self, ws, token):
        self.ws = ws
        self.waiting = set(self.channels)
        self.state, self.stats, self.orders, self.txs = {}, {}, {}, {}
        self.books = {m: Book() for m in self.markets}
        self.buffer = ([], [])
        self.subscribed = asyncio.Event()
        hello = json.loads(await asyncio.wait_for(ws.recv(), 10))
        if hello.get("type") != "connected":
            raise NotReady("No handshake")
        started = int(time.time() * 1000)
        reader = asyncio.create_task(self.receive(ws))

        async def prime():
            for channel in sorted(self.channels):
                name, index = channel.split(":")
                message = dict(type="subscribe", channel=f"{name}/{index}")
                if name in PRIVATE:
                    message["auth"] = token
                await ws.send(json.dumps(message))
            try:
                await asyncio.wait_for(self.subscribed.wait(), 15)
            except asyncio.TimeoutError:
                raise NotReady("Missing snapshots: " + ",".join(sorted(self.waiting))) from None
            fills, groups = [], []
            if self.history:
                fills, groups = await asyncio.to_thread(
                    recover, self.account, token, self.ledger.checkpoint()
                )
            if reader.done() or getattr(ws, "close_code", None) is not None:
                raise NotReady("Disconnected during recovery")
            self.ledger.apply(fills + self.buffer[0], groups + self.buffer[1], started)
            self.buffer = None
            self.generation += 1
            self.last_error = None
            self.ready.set()
            self.notify()

        setup = asyncio.create_task(prime())
        try:
            await asyncio.wait((reader, setup), return_when=asyncio.FIRST_COMPLETED)
            if reader.done():
                await reader
            await setup
            await reader
        finally:
            self.invalidate()
            reader.cancel()
            setup.cancel()
            await asyncio.gather(reader, setup, return_exceptions=True)

    async def receive(self, ws):
        try:
            async for data in ws:
                msg = json.loads(data)
                kind = msg.get("type", "")
                if kind == "ping":
                    await ws.send('{"type":"pong"}')
                elif kind == "shutdown":
                    raise NotReady("Server restart")
                elif kind.startswith(("update/", "subscribed/")):
                    self.apply(msg)
                elif kind != "pong":
                    self.reply(msg)
            raise NotReady("Stream ended")
        finally:
            self.invalidate()

    def apply(self, msg):
        prefix, name = msg["type"].split("/", 1)
        channel = msg["channel"]
        if channel not in self.channels or channel.split(":")[0] != name:
            raise NotReady("Unexpected channel")
        initial = prefix == "subscribed"
        if not initial and channel in self.waiting:
            raise NotReady("Missing snapshot")
        if name == "account_all":
            if int(msg.get("account", self.account)) != self.account:
                raise NotReady("Wrong account")
            if initial:
                self.state.clear()
            merge(self.state, {k: v for k, v in msg.items() if k not in ("type", "channel", "trades")})
        elif name == "user_stats":
            if initial:
                self.stats.clear()
            merge(self.stats, msg["stats"])
        elif name in ("account_all_trades", "account_aggregated_trades"):
            records = rows(msg["trades"])
            i = int(name == "account_aggregated_trades")
            if self.buffer is not None:
                self.buffer[i].extend(records)
                if len(self.buffer[i]) > 20000:
                    raise NotReady("Recovery buffer full")
            elif records:
                self.ledger.apply([] if i else records, records if i else [])
        elif name == "account_all_orders":
            if initial:
                self.orders.clear()
            for order in rows(msg["orders"]):
                key = (int(order["market_index"]), str(order.get("order_id") or order["order_index"]))
                if order["status"] in ("in-progress", "open", "pending"):
                    self.orders[key] = order
                else:
                    self.orders.pop(key, None)
        elif name == "account_tx":
            for tx in rows(msg.get("txs")):
                self.txs[tx["hash"]] = tx
                if self.on_tx:
                    self.on_tx(tx)
                if len(self.txs) > 500:
                    self.txs.pop(next(iter(self.txs)))
        elif name == "order_book":
            self.books[int(channel.split(":")[1])].apply(msg["order_book"], initial)
        if initial:
            self.waiting.discard(channel)
            if not self.waiting:
                self.subscribed.set()
        if self.ready.is_set():
            self.notify()

    def reply(self, msg):
        payload = msg.get("data") or msg.get("result") or msg
        if isinstance(payload, str):
            payload = json.loads(payload)
        err = msg.get("error") or payload.get("error")
        detail = err if isinstance(err, dict) else {}
        ids = [x for x in (msg.get("id"), payload.get("id"), detail.get("id")) if x is not None]
        if len(set(ids)) > 1:
            raise NotReady("Conflicting WebSocket reply identifiers")
        ident = ids[0] if ids else None
        last = self._last_request
        correlated = last is not None and ident == last[0]
        if err:
            code = detail.get("code", payload.get("code"))
            if ident not in self.pending and not correlated:
                if code in (23000, 429, 405):
                    raise Throttled("WS throttled")
                raise NotReady(f"WebSocket error {code}")
            payload = {
                "code": code,
                "tx_hash": payload.get("tx_hash") or msg.get("tx_hash") or detail.get("tx_hash"),
                "error": True,
            }
        if correlated:
            self._last_request = None
            if self.on_refusal and rejected(payload):
                self.on_refusal(last[1])
        future = self.pending.get(ident)
        if future and not future.done():
            future.set_result(payload)

    async def rpc(self, command, payload, expected, timeout=10):
        self.require()
        socket = self.ws
        ident = uuid.uuid4().hex
        future = asyncio.get_running_loop().create_future()
        self.pending[ident] = future
        # The signer serializes RPCs. Retain only the last ID and hashes so a
        # definitive rejection can arrive after caller cancellation.
        self._last_request = (ident, expected)

        async def submit():
            await socket.send(json.dumps(dict(type=command, data=dict(id=ident, **payload))))
            return await future

        try:
            result = await asyncio.wait_for(submit(), timeout)
            code = result.get("code")
            # Only a correlated API business refusal is definitive. Gateway failures,
            # missing codes and contradictory hashes never release a nonce.
            if rejected(result):
                raise Rejected(code)
            if code != 200 or result.get("error") or result.get("tx_hash") != expected:
                raise UnknownOutcome(f"Unverified acknowledgement (code {code}). Reconcile hashes.")
            return result
        except (asyncio.TimeoutError, OSError, ConnectionClosed) as exc:
            raise UnknownOutcome("No acknowledgement. Check pending hashes before continuing.") from exc
        finally:
            self.pending.pop(ident, None)
            if not future.done():
                future.cancel()
            elif not future.cancelled():
                future.exception()


class Throttled(RuntimeError):
    pass
