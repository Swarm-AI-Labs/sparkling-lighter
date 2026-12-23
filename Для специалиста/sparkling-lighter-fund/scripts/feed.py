"""Lighter Core WS snapshots, deltas and RPC. One event loop owns the state."""

import asyncio
import copy
import market_data
from fund_config import quota_count
import json
import logging
import random
import sqlite3
import threading
import time
import uuid
from decimal import Decimal
from types import SimpleNamespace
from market_data import NoRedirectSocket as connect
from websockets.exceptions import ConnectionClosed

from history import drain_task, recover, trade_id, group_key, group_watermark, AggregateConflict, HistoryRetry

from sparkling_terms import WS_URL as URL, NETWORK

# Core testnet returns error 30005 for account_aggregated_trades.
LIVE_GROUPS = NETWORK == "mainnet"
PUBLIC = ("account_all", "user_stats", "account_all_trades") + (
    ("account_aggregated_trades",) if LIVE_GROUPS else ()
)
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


def rejected(result, single_cancel=False):
    code = result.get("code")
    return (
        type(code) is int
        and not result.get("tx_hash")
        and (code in API_REJECTIONS or (single_cancel and code == 21600))
    )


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
    def __init__(self, account, ledger, markets=(), prepare=None, history=True, *, builder=False):
        self.builder = builder and NETWORK == "mainnet"
        self.book_sources = {}
        self.book_epoch = 0
        self.books = {}
        self.account, self.ledger, self.prepare = account, ledger, prepare
        self.markets, self.history = tuple(dict.fromkeys(markets)), history
        self.channels = {f"{name}:{account}" for name in PUBLIC + (PRIVATE if prepare else ())}
        self.channels.update(f"order_book:{m}" for m in self.markets)
        self.cancel_only = False
        self.retry_verification = False
        self._retry_delay = 5
        self._history_retry_at = 0
        self.submission_busy = lambda: False
        self._full_channels = self.channels.copy()
        self.ready, self.signal = asyncio.Event(), asyncio.Event()
        self.pending = {}
        self.on_tx = None
        self.on_refusal = None
        self._last_request = None
        self._history_queue = asyncio.Queue(maxsize=256)
        self._history_dirty = False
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
        if self.cancel_only:
            raise NotReady("Cancellation-only connection has no trading snapshot")
        if self._history_dirty:
            raise NotReady("Waiting for history commit")
        if not 1 <= limit <= 10000:
            raise ValueError("Invalid history window")
        return dict(
            revision=self.revision,
            generation=self.generation,
            account=copy.deepcopy(self.state),
            stats=copy.deepcopy(self.stats),
            orders=copy.deepcopy(self.orders),
            transactions=copy.deepcopy(self.txs),
            trades=copy.deepcopy(self._tail[0][:limit]),
            aggregatedTrades=copy.deepcopy(self._tail[1][:limit]) if LIVE_GROUPS else None,
        )

    async def changed(self, revision):
        while self.revision == revision:
            self.require()
            await self.signal.wait()
        self.require()
        return self.revision

    @property
    def books_ready(self):
        return all(book.nonce is not None for book in self.books.values())

    async def order_book_orders(self, market_index, limit=100, **kw):
        self.require()
        if self.cancel_only or market_index not in self.books:
            raise NotReady("Subscribe to this order book at connect()")
        if self.books[market_index].nonce is None:
            raise NotReady("Waiting for new depth snapshot")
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
                    logger=logging.Logger("sparkling.websocket", level=logging.WARNING),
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
                if isinstance(exc, (NotReady, AggregateConflict)) or "recovery budget" in str(exc):
                    self.last_error = str(exc)
                if time.monotonic() - started > 60:
                    delay = 1
                status = getattr(getattr(exc, "response", None), "status_code", None) or getattr(
                    exc, "code", None
                )
                if status in (405, 429) or isinstance(exc, Throttled) or "recovery budget" in str(exc):
                    delay = 60
                if isinstance(exc, HistoryRetry):
                    delay = max(delay, exc.delay)
                await asyncio.sleep(delay + random.uniform(0, delay / 3))
                delay = min(60, delay * 2)

    def _commit_history(self, fills, groups, started=None, group_high=0):
        before, after = self.ledger.apply(fills, groups, started, group_high=group_high)
        if started is not None or before != getattr(self, "_tail_version", None):
            # Another writer may already have stored a newer revision. Read
            # both views from one SQLite snapshot before resuming delta merges.
            self._tail_version, tail = self.ledger.read_tail()
            return tail
        self._tail_version = after
        # Merge a committed batch into the bounded snapshot, including late fills.
        result = []
        for grouped, incoming in enumerate((fills, groups)):
            previous = self._tail[grouped]
            if not incoming:
                result.append(previous)
                continue
            if grouped:
                identity = group_key

                def order(row):
                    return (int(row["last_timestamp"]), int(row["last_trade_id"]))
            else:

                def identity(row):
                    return (int(row["market_id"]), trade_id(row))

                def order(row):
                    return (int(row["timestamp"]), trade_id(row))

            items = {identity(row): row for row in previous}
            for row in incoming:
                key = identity(row)
                if key not in items or (grouped and order(row)[1] > order(items[key])[1]):
                    items[key] = row
            result.append(sorted(items.values(), key=order, reverse=True)[:10000])
        return tuple(result)

    async def _write_history(self):
        while True:
            batch = [await self._history_queue.get()]
            while not self._history_queue.empty():
                batch.append(self._history_queue.get_nowait())
            fills, groups = [], []
            for i, records in batch:
                (fills, groups)[i].extend(records)
            self._tail = await self.ledger.run(self._commit_history, fills, groups)
            for _ in batch:
                self._history_queue.task_done()
            self._history_dirty = not self._history_queue.empty()
            self.notify()

    async def _recover_history(self, token):
        checkpoint = await self.ledger.run(self.ledger.checkpoint)
        stop = threading.Event()
        try:
            # A disconnect stops pagination, but the current HTTP response can
            # still impose a cooldown on the next socket.
            return await drain_task(
                asyncio.to_thread(recover, self.account, token, checkpoint, stop=stop),
                on_cancel=stop.set,
            )
        except HistoryRetry as exc:
            self._retry_delay = max(self._retry_delay, exc.delay)
            self._history_retry_at = time.monotonic() + self._retry_delay
            raise

    async def _public_book(self, ws, market):
        channel = f"order_book:{market}"

        def consume(data):
            self.book_sources[market] = "sparkling"
            self.apply(dict(type=("subscribed/" if data["snapshot"] else "update/") + "order_book",
                            channel=channel, order_book=data))

        try:
            await market_data.read_book(market, consume)
        except Exception as exc:
            # No request or peer-provided text in diagnostics.
            logging.getLogger(__name__).info("Public book fallback (%s)", type(exc).__name__)
        # Reset before yielding. The trading socket and its pending RPCs stay intact.
        self.book_epoch += 1
        self.books[market] = Book()
        self.book_sources[market] = "recovering"
        self.waiting.add(channel)
        self.subscribed.clear()
        self.notify()
        await ws.send(json.dumps(dict(type="subscribe", channel=f"order_book/{market}")))
        await asyncio.Future()

    async def session(self, ws, token):
        self._history_queue = asyncio.Queue(maxsize=256)
        self._history_dirty = False
        self.ws = ws
        # A dropped socket during the cooldown must not trigger an early history read.
        remaining = self._history_retry_at - time.monotonic()
        if self.prepare and not self.cancel_only and remaining > 0:
            self.cancel_only = self.retry_verification = True
            self._retry_delay = max(5, remaining)
        self.channels = (
            {f"{name}:{self.account}" for name in PRIVATE} if self.cancel_only else self._full_channels
        )
        self.waiting = set(self.channels)
        self.state, self.stats, self.orders, self.txs = {}, {}, {}, {}
        self.books = {m: Book() for m in self.markets}
        self.book_sources = {m: "connecting" for m in self.markets}
        self.buffer = ([], [])
        self.subscribed = asyncio.Event()
        hello = json.loads(await asyncio.wait_for(ws.recv(), 10))
        if hello.get("type") != "connected":
            raise NotReady("No handshake")
        started = int(time.time() * 1000)
        reader = asyncio.create_task(self.receive(ws))

        book_tasks = []
        if self.builder and not self.cancel_only:
            book_tasks = [asyncio.create_task(self._public_book(ws, m)) for m in self.markets]

        async def prime():
            for channel in sorted(self.channels):
                name, index = channel.split(":")
                if name == "order_book" and book_tasks:
                    continue
                message = dict(type="subscribe", channel=f"{name}/{index}")
                if name in PRIVATE:
                    message["auth"] = token
                await ws.send(json.dumps(message))
            try:
                await asyncio.wait_for(self.subscribed.wait(), 15)
            except asyncio.TimeoutError:
                raise NotReady("Missing snapshots: " + ",".join(sorted(self.waiting))) from None
            if self.cancel_only:
                if reader.done() or getattr(ws, "close_code", None) is not None:
                    raise NotReady("Disconnected during authentication")
                self.buffer = None
                self.generation += 1
                self.ready.set()
                self.notify()
                return
            fills, groups = [], []
            if self.history:
                fills, groups = await self._recover_history(token)
            if reader.done() or getattr(ws, "close_code", None) is not None:
                raise NotReady("Disconnected during recovery")
            buffered, self.buffer = self.buffer, None
            self._tail = await self.ledger.run(
                self._commit_history,
                fills + buffered[0],
                groups + buffered[1],
                started,
                group_watermark(groups),
            )
            if reader.done() or getattr(ws, "close_code", None) is not None:
                raise NotReady("Disconnected during history commit")
            self.generation += 1
            self.last_error = None
            self.ready.set()
            self.notify()

        async def retry_when_idle():
            # The private socket remains usable during backoff. Do not start
            # a planned reconnect while an order or cancellation is in flight.
            await asyncio.sleep(self._retry_delay)
            self._history_retry_at = 0
            self._retry_delay = min(60, self._retry_delay * 2)
            while self.pending or self.submission_busy():
                await asyncio.sleep(0.1)
            self.invalidate()
            raise NotReady("Retrying trading checks after a transient failure")

        async def initialize():
            try:
                await prime()
                if not self.cancel_only:
                    self._retry_delay = 5
                    await self._write_history()
            except Exception as exc:
                if (
                    not self.prepare
                    or self.waiting
                    or reader.done()
                    or getattr(ws, "close_code", None) is not None
                ):
                    raise
                # Both private snapshots are authenticated. An unavailable
                # history must not take away the emergency cancellation path.
                self.cancel_only = True
                self.buffer = None
                self.last_error = f"History unavailable ({type(exc).__name__})"
                if not self.ready.is_set():
                    self.generation += 1
                    self.ready.set()
                self.notify()
                self.retry_verification = isinstance(exc, (HistoryRetry, OSError, sqlite3.OperationalError))
                if getattr(exc, "code", None) in (405, 429):
                    self._retry_delay = 60
            if self.retry_verification:
                await retry_when_idle()
            await asyncio.Future()  # cancelled when the private reader exits

        setup = asyncio.create_task(initialize())
        tasks = [reader, setup, *book_tasks]
        try:
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                await task
        finally:
            self.invalidate()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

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
                    if kind.endswith("/order_book"):
                        market = int(msg["channel"].split(":")[1])
                        source = self.book_sources.get(market)
                        if source == "sparkling" or (source == "connecting" and self.builder):
                            continue
                        if kind == "subscribed/order_book":
                            self.book_sources[market] = "direct"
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
            if self.cancel_only:
                return
            records = rows(msg["trades"])
            i = int(name == "account_aggregated_trades")
            if self.buffer is not None:
                self.buffer[i].extend(records)
                if len(self.buffer[i]) > 20000:
                    raise NotReady("Recovery buffer full")
            elif records:
                if self._history_queue.full():
                    raise NotReady("History writer overloaded")
                self._history_dirty = True
                self._history_queue.put_nowait((i, records))
                return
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
        parts = [msg]
        for field in ("data", "result"):
            value = msg.get(field)
            if isinstance(value, str):
                try:
                    value = json.loads(value)
                except ValueError:
                    raise NotReady("Malformed WebSocket reply") from None
            if isinstance(value, dict):
                parts.append(value)
        errors = [part["error"] for part in parts if part.get("error")]
        parts.extend(err for err in errors if isinstance(err, dict))
        ids = [p["id"] for p in parts if p.get("id") is not None]
        if ids and any(i != ids[0] for i in ids):
            raise NotReady("Conflicting WebSocket reply identifiers")
        ident = ids[0] if ids else None
        last = self._last_request
        correlated = last is not None and ident == last[0]
        codes = [p["code"] for p in parts if "code" in p]
        hashes = [p["tx_hash"] for p in parts if p.get("tx_hash") is not None]
        code = codes[0] if codes else None
        if errors and ident not in self.pending and not correlated:
            if code in (23000, 429, 405):
                raise Throttled("WS throttled")
            raise NotReady(f"WebSocket error {code}")
        if (
            any(type(c) is not int or c != code for c in codes)
            or any(h != hashes[0] for h in hashes)
            or (hashes and code != 200)
        ):
            payload = {"code": None, "error": True}
        else:
            payload = {**parts[-1], "code": code}
            # Optional observations may be sent on the WS envelope instead of data.
            # Do not infer a maximum or grant permission to trade from a counter.
            for field in ("remaining_send_tx", "remaining_cancel_tx", "volume_quota_remaining"):
                readings = [p[field] for p in parts if field in p]
                if field == "volume_quota_remaining":
                    readings = [quota_count(v) for v in readings]
                if readings and all(type(v) is int and v >= 0 and v == readings[0] for v in readings):
                    payload[field] = readings[0]
                else:
                    payload.pop(field, None)
            if hashes:
                payload["tx_hash"] = hashes[0]
            if errors:
                payload["error"] = True
        if correlated:
            self._last_request = None
            if self.on_refusal and rejected(payload, last[2]):
                self.on_refusal(last[1])
        future = self.pending.get(ident)
        if future and not future.done():
            future.set_result(payload)

    async def rpc(self, command, payload, expected, timeout=10, *, single_cancel=False):
        self.require()
        socket = self.ws
        ident = uuid.uuid4().hex
        future = asyncio.get_running_loop().create_future()
        self.pending[ident] = future
        # The signer serializes RPCs. Retain only the last ID and hashes so a
        # definitive rejection can arrive after caller cancellation.
        self._last_request = (ident, expected, single_cancel)

        async def submit():
            await socket.send(json.dumps(dict(type=command, data=dict(id=ident, **payload))))
            return await future

        try:
            result = await asyncio.wait_for(submit(), timeout)
            code = result.get("code")
            # Only a correlated API business refusal is definitive. Gateway failures,
            # missing codes and contradictory hashes never release a nonce.
            if rejected(result, single_cancel):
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
