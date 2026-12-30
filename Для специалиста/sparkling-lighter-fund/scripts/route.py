"""Orders through Sparkling's trading service. Account data still comes straight from Lighter.

The service signs with its own dedicated key and adds the fee. This side holds a token,
never that key. Nothing here falls back to the direct route.
"""

import asyncio
import getpass
import json
import logging
import os
import random
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path

from websockets.asyncio.client import connect as open_socket
from websockets.exceptions import WebSocketException
from websockets.protocol import State

from feed import NotReady, Rejected, UnknownOutcome
from fund_config import ENV, UA, NoRedirect, credential_fields, request
from sparkling_terms import NETWORK, PERPS_FEE_TICKS

ROUTE_ENV = Path(os.environ.get("SPARKLING_ROUTE_ENV") or ENV.with_name(f"{NETWORK}-route.env")).expanduser()
DEFAULT_URL = {"mainnet": "wss://lighter.more.tech/v1/ws"}
REPLY_TIMEOUT = 60
# Lighter refuses a signed transaction after about 10 minutes. Two more cover the queue and the clocks.
UNKNOWN_FOR_MS = 12 * 60_000
NOT_FOUND = 21500


class Busy(NotReady):
    """Not sent. The same request may be repeated."""


class RouteClosed(NotReady):
    """Not sent. New orders are closed until the reason is gone."""

    def __init__(self, reason):
        self.reason = reason
        super().__init__(f"Sparkling closed the request ({reason})")


def _checked_token(token):
    if not 32 <= len(token) <= 256 or not token.isascii() or not token.isalnum():
        raise ValueError("Invalid Sparkling token")
    return token


def _checked_url(url):
    parts = urllib.parse.urlsplit(url)
    local = parts.scheme == "ws" and parts.hostname == "127.0.0.1"
    if (
        not (parts.scheme == "wss" or local)
        or not parts.hostname
        or parts.username
        or parts.query
        or parts.fragment
        or parts.path != "/v1/ws"
    ):
        raise ValueError("SPARKLING_TRADE_URL must look like wss://host/v1/ws")
    return url


def route_credentials(path=None):
    fields = credential_fields(path or ROUTE_ENV)
    if fields is None:
        raise RuntimeError(
            'Run sh scripts/setup.sh --token first, or trade directly with connect(route="direct").'
        )
    url = fields.get("SPARKLING_TRADE_URL") or DEFAULT_URL.get(NETWORK)
    if not url:
        raise ValueError(f"Set SPARKLING_TRADE_URL for {NETWORK}")
    return _checked_url(url), _checked_token(fields.get("SPARKLING_TRADE_TOKEN", ""))


def save_token(token, url="", path=None):
    path = Path(path or ROUTE_ENV)
    lines = [f"LIGHTER_NETWORK={NETWORK}", f"SPARKLING_TRADE_TOKEN={_checked_token(token)}"]
    if url:
        lines.append(f"SPARKLING_TRADE_URL={_checked_url(url)}")
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    _replace(path, "\n".join(lines) + "\n")


def _replace(path, text):
    """Whole or not at all, mode 600."""
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=".route-")
    try:
        with os.fdopen(fd, "w") as file:
            file.write(text)
            file.flush()
            os.fsync(file.fileno())
        os.replace(name, path)
    except BaseException:
        Path(name).unlink(missing_ok=True)
        raise


def service_status(url, token):
    """What the service says about this token. Blocking."""
    parts = urllib.parse.urlsplit(url)
    scheme = "https" if parts.scheme == "wss" else "http"
    req = urllib.request.Request(
        f"{scheme}://{parts.netloc}/v1/status", headers={**UA, "authorization": f"Bearer {token}"}
    )
    try:
        with urllib.request.build_opener(NoRedirect).open(req, timeout=15) as result:
            return json.load(result)
    except urllib.error.HTTPError as exc:
        if exc.code == 401:
            raise RuntimeError("Sparkling did not accept the token.") from None
        raise NotReady(f"Sparkling is unavailable (HTTP {exc.code})") from None
    except (OSError, ValueError) as exc:
        raise NotReady(f"Sparkling is unavailable ({type(exc).__name__})") from None


def check_service(status, account_index):
    if not isinstance(status, dict) or status.get("account") != account_index:
        raise RuntimeError("The Sparkling token belongs to another Lighter account.")
    fees = (status.get("fees") or {}).get("perp") or {}
    if any(type(fees.get(k)) is not int or not 0 <= fees[k] <= PERPS_FEE_TICKS for k in ("maker", "taker")):
        raise RuntimeError("Sparkling reports a perps fee above the agreed one. Nothing was sent.")


class Journal:
    """Requests whose outcome is not known yet. Written before the request leaves."""

    def __init__(self, path):
        self.path = Path(path)
        self.rows = json.loads(self.path.read_text()) if self.path.exists() else {}
        if not isinstance(self.rows, dict):
            raise ValueError("Damaged route journal. Reconcile orders with Lighter first.")

    def put(self, key, row):
        rows = {**self.rows, key: row}
        _replace(self.path, json.dumps(rows))
        self.rows = rows

    def drop(self, key):
        if key in self.rows:
            rows = {k: v for k, v in self.rows.items() if k != key}
            _replace(self.path, json.dumps(rows))
            self.rows = rows


class Route:
    def __init__(self, url, token, journal):
        self.url, self._token = url, token
        self.journal = Journal(journal)
        self.ready = asyncio.Event()
        self.last_error = None
        self._ws = self._runner = None
        self._waiting = {}
        self._inflight = set()
        self._tasks = set()

    async def start(self, timeout=15):
        self._runner = asyncio.create_task(self._run())
        try:
            await asyncio.wait_for(self.ready.wait(), timeout)
        except asyncio.TimeoutError:
            raise NotReady(f"Sparkling is unavailable ({self.last_error or 'no connection'})") from None

    async def close(self):
        if self._runner:
            self._runner.cancel()
            await asyncio.gather(self._runner, return_exceptions=True)
            self._runner = None
        self._lost()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    def _lost(self):
        self.ready.clear()
        self._ws = None
        waiting, self._waiting = self._waiting, {}
        for future in waiting.values():
            if not future.done():
                future.set_exception(UnknownOutcome("Connection to Sparkling lost before the answer."))

    async def _run(self):
        delay = 1
        while True:
            try:
                async with open_socket(
                    self.url,
                    logger=logging.Logger("sparkling.route", level=logging.WARNING),
                    open_timeout=10,
                    close_timeout=2,
                    ping_interval=20,
                    ping_timeout=10,
                    max_size=1024 * 1024,
                    user_agent_header=UA["user-agent"],
                    additional_headers={"Authorization": f"Bearer {self._token}"},
                ) as ws:
                    self._ws, delay = ws, 1
                    self.ready.set()
                    async for raw in ws:
                        self._answer(raw)
                self.last_error = "closed"
            except (OSError, asyncio.TimeoutError, WebSocketException) as exc:
                status = getattr(getattr(exc, "response", None), "status_code", None)
                self.last_error = f"HTTP {status}" if status else type(exc).__name__
            finally:
                self._lost()
            await asyncio.sleep(delay + random.uniform(0, delay / 3))
            delay = min(30, delay * 2)

    def _answer(self, raw):
        try:
            data = json.loads(raw)
        except (ValueError, RecursionError):
            return
        key = data.get("id") if isinstance(data, dict) else None
        future = self._waiting.pop(key, None) if isinstance(key, str) else None
        if future and not future.done():
            future.set_result(data)

    @property
    def unresolved(self):
        """Outcome not known. New orders wait until reconcile() settles these."""
        return {k: dict(v) for k, v in self.journal.rows.items() if k not in self._inflight}

    async def send(self, body, *, repeatable=False, note=None):
        """The answer of the service. `repeatable`: a second copy does no harm, so nothing is journalled."""
        key = uuid.uuid4().hex
        text = json.dumps({"id": key, **body}, allow_nan=False)
        self._inflight.add(key)
        task = asyncio.create_task(self._exchange(key, text, repeatable, note))
        self._tasks.add(task)
        task.add_done_callback(self._finished)
        try:
            # The request outlives a caller that gave up: its answer still settles the journal.
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            self._inflight.discard(key)
            raise

    def _finished(self, task):
        self._tasks.discard(task)
        if not task.cancelled():
            task.exception()  # its caller may be gone

    async def _exchange(self, key, text, repeatable, note):
        try:
            ws = self._ws
            if ws is None or ws.state is not State.OPEN:
                raise Busy("No connection to Sparkling. Nothing sent.")
            if not repeatable:
                self.journal.put(key, dict(note or {}, sent_at=int(time.time() * 1000)))
            future = asyncio.get_running_loop().create_future()
            self._waiting[key] = future
            try:
                await ws.send(text)
                data = await asyncio.wait_for(future, REPLY_TIMEOUT)
            except (OSError, asyncio.TimeoutError, WebSocketException):
                raise UnknownOutcome("No answer from Sparkling. Do not repeat the order.") from None
            finally:
                self._waiting.pop(key, None)
                if future.done() and not future.cancelled():
                    future.exception()
            return self._settle(key, data, repeatable)
        finally:
            self._inflight.discard(key)

    def _settle(self, key, data, repeatable):
        status, reason = data.get("status"), data.get("error")
        if status in (200, 400, 401, 409, 413, 422, 429, 503):
            self.journal.drop(key)
        if status == 200:
            return data
        if status == 422:
            raise Rejected(data["code"] if type(data.get("code")) is int else 0)
        if status == 409:
            raise RouteClosed(str(data.get("reason") or reason or "closed"))
        if status in (400, 413):
            raise ValueError(f"Sparkling refused the request: {data.get('message') or reason}")
        if status == 401:
            raise RuntimeError("Sparkling did not accept the token.")
        if status in (429, 503):
            raise Busy(f"Sparkling did not take the request ({reason or status}). Repeat later.")
        error = UnknownOutcome("Outcome unknown. Do not repeat the order; call reconcile_pending().")
        hashes = data.get("hashes")
        error.hashes = tuple(h for h in hashes if isinstance(h, str)) if isinstance(hashes, list) else ()
        if not repeatable:
            row = dict(self.journal.rows[key], hashes=list(error.hashes))
            if type(data.get("expiresAt")) is int:
                row["expires_at"] = data["expiresAt"]
            self.journal.put(key, row)
        raise error

    async def reconcile(self):
        """Settle what can be settled. Returns {id: record with "outcome"}; the rest stays unresolved.

        executed / failed: Lighter confirms every hash. expired: Lighter never got it and can no
        longer take it. check: no hash came back, or the hashes differ; nothing more can happen,
        look the order up by its client_order_index.
        """
        done = {}
        for key, row in self.unresolved.items():
            now = time.time() * 1000
            hashes = row.get("hashes") or []
            until = row["expires_at"] + 60_000 if "expires_at" in row else row["sent_at"] + UNKNOWN_FOR_MS
            if hashes:
                found = {await asyncio.to_thread(lookup, h) for h in hashes}
                if None in found or ("missing" in found and now <= until):
                    continue
                outcome = {"missing": "expired"}.get(*found, *found) if len(found) == 1 else "check"
            elif now > until:
                outcome = "check"
            else:
                continue
            self.journal.drop(key)
            done[key] = dict(row, outcome=outcome)
        return done


def lookup(digest):
    """executed, failed, missing, or None when Lighter gave no final answer."""
    try:
        tx = request("/api/v1/tx", by="hash", value=digest)
    except urllib.error.HTTPError as exc:
        try:
            tx = json.loads(exc.read(4096))
        except (OSError, ValueError):
            return None
    except (OSError, ValueError):
        return None
    if not isinstance(tx, dict):
        return None
    if tx.get("code") == NOT_FOUND:
        return "missing"
    if tx.get("hash") != digest:
        return None
    return {0: "failed", 2: "executed"}.get(tx.get("status")) if type(tx.get("status")) is int else None


if __name__ == "__main__":
    if sys.argv[1:] != ["--token"] or not sys.stdin.isatty():
        sys.exit("Run sh setup.sh --token personally in an interactive terminal.")
    try:
        site = "" if NETWORK in DEFAULT_URL else input("Адрес сервера Sparkling (wss://…/v1/ws): ").strip()
        save_token(getpass.getpass("Токен Sparkling (ввод не виден): ").strip(), site)
        link, secret = route_credentials()
        state = service_status(link, secret)
    except (ValueError, OSError, RuntimeError) as error:
        sys.exit(str(error))
    print(f"Токен сохранён: {ROUTE_ENV}\nСчёт {state.get('account')} | готов: {state.get('ready')} | {state.get('reason') or 'ok'}")
