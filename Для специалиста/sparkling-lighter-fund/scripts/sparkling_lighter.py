"""Fund SDK adapter for Lighter Core perps. Call await connect() inside the event loop."""

import asyncio
import sqlite3
from market_data import enabled as use_builder
from contextlib import asynccontextmanager
from sparkling_terms import CHAIN_ID, NETWORK
from lighter.nonce_manager import OptimisticNonceManager
import time
import warnings
import json
import fcntl
import inspect
import key_limits
from feed import Stream, NotReady, Rejected, UnknownOutcome, Throttled
from history import Ledger, drain_task
from lighter.models.resp_send_tx import RespSendTx
from lighter.models.resp_send_tx_batch import RespSendTxBatch

import lighter
from lighter.transactions import CreateOrder, CreateGroupedOrders, CancelOrder
from order_checks import (
    GroupOrder as GroupOrder,
    U48,
    integer,
    signing_request,
    check_payload,
    trading_method,
)

from fund_config import API, ENV, credentials, request, valid_until
from route import ROUTE_ENV, Route, check_service, route_credentials, service_status
from onboard import fee_eligible, TERMS, INTEGRATOR, INTEGRATOR_FEE

OURS = dict(
    integrator_account_index=INTEGRATOR,
    integrator_taker_fee=INTEGRATOR_FEE,
    integrator_maker_fee=INTEGRATOR_FEE,
)


class TradingUnavailable(RuntimeError):
    """Authentication still permits a private cancellation session."""


def _read_metadata(path, **params):
    result = request(path, **params)
    if isinstance(result, dict) and result.get("code") in (405, 429, 23000):
        raise Throttled("Lighter temporarily limited account verification.")
    return result


def _permissions(index, slot, token, folder):
    result = _read_metadata("/api/v1/apikeys", auth=token, account_index=index, api_key_index=slot)
    public, limits = key_limits.parse(result, index, slot)
    key_limits.check_pin(folder, index, slot, public, limits)
    return public, limits


def _verify(index, token, slot, folder):
    info = _read_metadata("/api/v1/accountLimits", auth=token, account_index=index)
    if info.get("code") != 200 or not fee_eligible(info.get("user_tier") or ""):
        raise TradingUnavailable(
            "Client tier ineligible or unverified for partner fees. Stop and check setup."
        )
    result = _read_metadata("/api/v1/account", auth=token, by="index", value=index)
    if (
        result.get("code") != 200
        or not result.get("accounts")
        or int(result["accounts"][0]["index"]) != index
    ):
        raise TradingUnavailable("Account unconfirmed.")
    expiry = valid_until(result["accounts"][0], int(time.time() * 1000), TERMS)
    if not expiry:
        raise TradingUnavailable("Sparkling approval insufficient. Run setup in Terminal.")
    books = _read_metadata("/api/v1/orderBooks", auth=token)
    markets = frozenset(
        int(row["market_id"])
        for row in books.get("order_books", [])
        if row["market_type"] == "perp" and row["status"] == "active"
    )
    if books.get("code") != 200 or not markets:
        raise TradingUnavailable("No verified perp markets.")
    public, limits = _permissions(index, slot, token, folder)
    allowed = markets.intersection(limits["market_ids"])
    if not allowed:
        raise TradingUnavailable("No allowed perpetual markets.")
    end = limits["valid_until"]
    if key_limits.is_schnorr(public):
        end = min(end, key_limits.SCHNORR_END)
        if end <= time.time():
            raise TradingUnavailable("Schnorr key retired. Run sh scripts/setup.sh --rotate.")
        warnings.warn("Schnorr key: Lighter retires it on 2027-01-15. Run sh scripts/setup.sh --rotate.")
    return expiry, allowed, end * 1000


class _WsNonces(OptimisticNonceManager):
    """The pinned SDK reserves the nonce before validation but only rolls back returned errors."""

    def __init__(self, client):
        super().__init__(client.account_index, client.api_client, [client.slot])
        self.client = client

    @asynccontextmanager
    async def lock(self, api_key):
        async with super().lock(api_key):
            client = self.client
            client.stream.require()
            if client._blocked():
                await client.reconcile_pending()
                if client._blocked():
                    raise UnknownOutcome("Reconcile pending transactions before using this key")
                client.stream.require()
            before = self.nonce[api_key]
            generation = client.stream.generation
            prior = set(client._signed)
            try:
                yield
            except BaseException:
                # A signature created by this failed SDK call cannot be sent
                # later. Preserve pre-existing manual signatures. Only roll back
                # a local reservation if no durable submission is outstanding.
                if (
                    client.ledger is not None
                    and client.stream.generation == generation
                    and self.nonce.get(api_key) == client._next == before + 1
                    and not client.unresolved
                ):
                    for k in client._signed.keys() - prior:
                        if client._signed[k][1] == before + 1:
                            del client._signed[k]
                    self.nonce[api_key] = before
                raise


class SignerClient(lighter.SignerClient):
    def _no_funds(self, *args, **kwargs):
        raise PermissionError("This trading client cannot sign withdrawals or transfers.")

    sign_withdraw = sign_transfer = sign_transfer_same_master_account = _no_funds

    async def withdraw(self, *args, **kwargs):
        self._no_funds()

    transfer = transfer_same_master_account = withdraw

    def __init__(self, url, account_index, api_private_keys, **kwargs):
        integer("account_index", account_index, 0, U48 - 1)
        if len(api_private_keys) != 1:
            raise ValueError("Use one API key per client")
        integer("api_key_index", next(iter(api_private_keys)), 0, 254)
        if url != API or kwargs.pop("chain_id", CHAIN_ID) != CHAIN_ID:
            raise ValueError("Signer network does not match the selected environment")
        super().__init__(
            url=url,
            account_index=account_index,
            api_private_keys=api_private_keys,
            chain_id=CHAIN_ID,
            **kwargs,
        )

    _verified = None
    _approval_expiry = None
    stream = None
    ledger = None
    _lock_file = None

    async def start(self, markets=(), state_dir=None, *, cancel_only=False, market_data="direct"):
        builder = use_builder(market_data) and not cancel_only
        if self.stream is not None:
            raise RuntimeError("Client already started")
        self._closed_pending = {}
        self._settling = {}
        self._reserve = cancel_only
        self.slot = next(iter(self.api_key_dict))
        self._submission_lock = asyncio.Lock()
        self.ledger = await asyncio.to_thread(Ledger, self.account_index, state_dir, journal_only=cancel_only)
        self._lock_file = (self.ledger.folder / f"{self.account_index}-{self.slot}.lock").open("a")
        fcntl.flock(self._lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        self._accepted, self._floor = await self.ledger.run(self.ledger.load_pending, self.slot, journal=True)
        self._conflicts = self.ledger.conflicts.copy()
        self._next = max(self._floor, max(self._accepted.values(), default=-1) + 1)
        self._signed = {}
        self.stream = Stream(self.account_index, self.ledger, markets, prepare=self._prepare, builder=builder)
        self._refresh = False
        # The stream exposes only the most recent receipt. Keep failures until
        # all affected ACKs are durably quarantined, independent of that cache.
        self._failed_acks = {}
        self._unsent = set()
        self._worker = None
        self._wake = asyncio.Event()
        self.stream.submission_busy = self._submission_lock.locked
        self.stream.on_tx = self._on_tx
        self.stream.on_refusal = self._on_refusal
        self._refused = set()
        self.order_api = self.stream
        self.nonce_manager = _WsNonces(self)
        try:
            await self.stream.start()
        except asyncio.TimeoutError:
            raise NotReady(
                f"WebSocket startup timed out ({self.stream.last_error or 'snapshots pending'})"
            ) from None

    def _blocked(self):
        return bool(self._outstanding or self._refresh or self._wake.is_set())

    async def _mark(self, hashes, nonces):
        await self.ledger.run(self.ledger.mark, hashes, self.slot, nonces, journal=True)

    async def _resolve(self, hashes):
        await self.ledger.run(self.ledger.resolve, hashes, journal=True)

    async def _prepare(self):
        async with self._submission_lock:
            self._signed.clear()
            self._verified = None
            token = self._auth_token()
            self.stream.retry_verification = False
            if not self._reserve:
                try:
                    await self._verify_trading(token)
                except (
                    TradingUnavailable,
                    OSError,
                    Throttled,
                    ValueError,
                    TypeError,
                    KeyError,
                    AttributeError,
                ) as exc:
                    self.stream.retry_verification = isinstance(exc, (OSError, Throttled))
                    if isinstance(exc, Throttled) or getattr(exc, "code", None) in (405, 429):
                        self.stream._retry_delay = 60
                    self.stream.last_error = type(exc).__name__
            if self._verified and set(self.stream.markets) - self._verified[2]:
                self._verified = None
                self.stream.last_error = "Invalid perp market"
            self.stream.cancel_only = self._verified is None
            nonce = await self._read_nonce(token)
            if nonce < self._floor:
                raise NotReady("Server nonce behind executed transactions")
            if nonce < self._next:
                # A sequencer failure may have rolled the cursor back while offline.
                # Preserve the affected ACKs as unknown so the socket can reconnect
                # and receive account_tx without making those nonces reusable.
                affected = {h: n for h, n in self._accepted.items() if n >= nonce}
                pending = self._outstanding
                if nonce not in affected.values() and nonce not in pending.values():
                    raise NotReady("Server nonce behind acknowledged submissions")
                await self._quarantine(affected)
            self._reset_nonce(nonce)
            if self._refresh:
                self._schedule_check()
            return token

    async def _read_nonce(self, token):
        reply = await asyncio.to_thread(
            _read_metadata,
            "/api/v1/nextNonce",
            auth=token,
            account_index=self.account_index,
            api_key_index=self.slot,
        )
        if reply.get("code") != 200 or type(reply.get("nonce")) is not int or reply["nonce"] < 0:
            raise NotReady("Cannot verify nonce")
        return reply["nonce"]

    def _reset_nonce(self, nonce):
        self._signed.clear()
        self._next = nonce
        self.nonce_manager.nonce[self.slot] = nonce - 1

    def _on_tx(self, tx):
        # The reader must not await the submission lock: it also delivers RPC replies.
        h = tx["hash"]
        if h not in self._accepted and h not in self._outstanding:
            return
        # Block a new reservation immediately, even before the worker gets the lock.
        n = self._accepted.get(h, self._outstanding.get(h))
        if not self._matches(tx, h, n) or h in self._refused:
            # Cache eviction, a second event or reconnect cannot erase this
            # identity conflict before the reconciliation worker sees it.
            self._conflicts[h] = n
            self._refresh = True
        elif self._terminal(tx, h, n):
            if tx["status"] == 2:
                self._floor = max(self._floor, n + 1)
                if h in self._accepted and h not in self._outstanding and not self._refresh:
                    # Execution consumes all earlier numbers for this key. Persist
                    # the checkpoint with the next ACK. Until then the durable
                    # accepted row forces reconciliation after a process restart.
                    self._accepted = {digest: i for digest, i in self._accepted.items() if i >= self._floor}
                    return
            else:
                self._failed_acks[h] = n
                self._refresh = True
        elif h in self._accepted:
            # Even a pending or mismatched update can supersede a failure
            # while we await nextNonce. Force a fresh receipt comparison.
            if not self._refresh and not self._wake.is_set():
                return
        self._schedule_check()

    def _on_refusal(self, expected):
        self._refused = set(expected if isinstance(expected, list) else [expected])
        self._schedule_check()

    def _schedule_check(self):
        self._wake.set()
        if self._worker is None or self._worker.done():
            self._worker = asyncio.create_task(self._reconcile_events())

    async def _reconcile_events(self):
        attempts = 0
        while self._wake.is_set():
            try:
                await self.reconcile_pending()
            except Exception as exc:
                # The durable marker or refresh barrier remains set on failure.
                self.stream.last_error = f"Nonce reconciliation: {type(exc).__name__}"
                if self._unsent and isinstance(exc, sqlite3.OperationalError) and attempts < 3:
                    await asyncio.sleep(0.1 * 2**attempts)
                    attempts += 1
                    self._wake.set()

    def _terminal(self, tx, digest, nonce):
        return self._matches(tx, digest, nonce) and type(tx.get("status")) is int and tx["status"] in (0, 2)

    def _matches(self, tx, digest, nonce):
        if not isinstance(tx, dict) or tx.get("hash") != digest:
            return False
        for key, value in (
            ("account_index", self.account_index),
            ("api_key_index", self.slot),
            ("nonce", nonce),
        ):
            if key in tx and str(tx[key]) != str(value):
                return False
        return True

    async def _quarantine(self, affected):
        """Move ACKs and their dependent nonces back to the durable lookup queue."""
        pending = self._outstanding
        missing = {h: n for h, n in affected.items() if h not in pending}
        if missing:
            await self._mark(missing, missing.values())
        for h in affected:
            self._accepted.pop(h, None)

    async def _quarantine_failed_acks(self):
        # The socket cache can overwrite a failure before the worker runs.
        for h, n in self._accepted.items():
            tx = self.stream.txs.get(h)
            if self._terminal(tx, h, n) and tx["status"] == 0:
                self._failed_acks[h] = n
        if self._failed_acks:
            self._refresh = True
            first = min(self._failed_acks.values())
            await self._quarantine({h: n for h, n in self._accepted.items() if n >= first})

    async def _release_checked(self, pending, results, nonce, *, rejected=False):
        # Keep correlation on the event loop even after SQLite has deleted
        # pending but before control resumes here. The resolving table protects
        # a process restart during the same interval.
        def changed():
            if rejected:
                return any(h in self.stream.txs or h in self._conflicts for h in pending)
            return self._wake.is_set() or nonce < self._floor

        self._settling = pending
        released = False
        try:
            await self.ledger.run(self.ledger.stage_resolution, self.slot, pending, journal=True)
            await self._resolve(pending)
            if not changed():
                await self.ledger.run(self.ledger.complete_resolution, self.slot, results, journal=True)
                if not changed():
                    # Keep correlating updates through the final disk write.
                    await self.ledger.run(
                        self.ledger.commit_resolution, self.slot, tuple(pending), journal=True
                    )
                    if not changed():
                        # The journal retains the guard for reusable nonces
                        # until the next durable reservation or clean exit.
                        self.ledger.confirm_resolution(self.slot, pending)
                        for h in pending:
                            self._conflicts.pop(h, None)
                            self._failed_acks.pop(h, None)
                        released = True
            return released
        finally:
            if not released:
                missing = {h: n for h, n in pending.items() if h not in self.ledger.outstanding()}
                if missing:
                    await self._mark(missing, missing.values())
            self._settling = {}

    async def _clear_unsent(self):
        # Only the path before stream.rpc can establish non-delivery. Never
        # reconstruct this evidence from a missing venue receipt on restart.
        self._unsent.intersection_update(self._outstanding)
        if self._unsent:
            collisions = self._unsent.intersection(self.stream.txs) | self._unsent.intersection(
                self._conflicts
            )
            for h in collisions:
                self._conflicts[h] = self._outstanding[h]
            safe = self._unsent - collisions
            if safe:
                try:
                    await self._resolve(safe)
                finally:
                    self._unsent.intersection_update(self._outstanding)
            self._unsent.clear()

    async def reconcile_pending(self, *, lookup=False):
        """Check account_tx, optionally querying missing receipts by hash. Never replay."""
        async with self._submission_lock:
            self._wake.clear()
            await self._clear_unsent()
            if self._conflicts:
                self._refresh = True
                await self.ledger.run(
                    self.ledger.flag_conflicts, self.slot, self._conflicts.copy(), journal=True
                )
                await self._quarantine(self._conflicts.copy())
            await self._quarantine_failed_acks()
            for h, n in list(self._accepted.items()):
                tx = self.stream.txs.get(h)
                if self._terminal(tx, h, n) and tx["status"] == 2:
                    self._floor = max(self._floor, n + 1)
                    del self._accepted[h]
            if not self._outstanding and not self._refresh:
                return True
            token = self._auth_token()
            while True:
                pending = self._outstanding
                refused = bool(pending and self._refused == set(pending))
                if refused and (
                    self._refused.intersection(self.stream.txs) or self._refused.intersection(self._conflicts)
                ):
                    return False
                results = {}
                for h, n in pending.items():
                    if refused:
                        results[h] = "rejected"
                        continue
                    tx = self.stream.txs.get(h)
                    if lookup and (tx is None or (self._matches(tx, h, n) and not self._terminal(tx, h, n))):
                        tx = await asyncio.to_thread(request, "/api/v1/tx", auth=token, by="hash", value=h)
                        if not isinstance(tx, dict) or tx.get("code") != 200:
                            return False
                    if tx is not None and not self._matches(tx, h, n):
                        self._conflicts[h] = n
                        self._refresh = True
                        await self.ledger.run(self.ledger.flag_conflicts, self.slot, {h: n}, journal=True)
                        return False
                    if not self._terminal(tx, h, n):
                        return False
                    if h in self._conflicts and (tx["status"] != 2 or "nonce" not in tx):
                        return False
                    results[h] = "executed" if tx["status"] == 2 else "failed"
                    if tx["status"] == 2:
                        self._floor = max(self._floor, n + 1)
                nonce = await self._read_nonce(token)
                if self._wake.is_set() or nonce < self._floor:
                    return False
                behind = {h: n for h, n in self._accepted.items() if n >= nonce}
                if not behind:
                    break
                self._refresh = True
                await self._quarantine(behind)
                if not lookup or self._wake.is_set():
                    return False
                # A nonce mismatch can reveal missing ACK receipts even when
                # the pending queue was initially empty. Each pass removes ACKs.
            if pending and nonce < min(pending.values()):
                return False
            self._refresh = True
            # A failed tx may still consume its number. Persist only numbers
            # below the verified cursor for which we have a terminal result.
            if not refused:
                consumed = [n + 1 for n in pending.values() if n < nonce]
                self._floor = max([self._floor, *consumed])
            # Commit the floor before releasing any pending marker. If this
            # process stops between commits, restart will re-check that marker.
            await self.ledger.run(self.ledger.settle, self.slot, (), self._floor, journal=True)
            if self._wake.is_set() or nonce < self._floor:
                return False
            if pending and not await self._release_checked(pending, results, nonce):
                return False
            self._reset_nonce(nonce)
            self._refresh = False
            return True

    @property
    def approval_expires_at_ms(self):
        """UTC expiry of the last verified approval, or None when unverified."""
        return self._approval_expiry if self._verified else None

    @property
    def trading_ready(self):
        return bool(
            self.stream
            and self.stream.ready.is_set()
            and self.stream.books_ready
            and not self.stream.cancel_only
            and self._verified
            and self._verified[1] > time.time() * 1000
            and not self._blocked()
        )

    def discard_signatures(self):
        """Abandon a locally prepared, unsent batch. Never clear a sent marker."""
        self._signed.clear()

    @property
    def unresolved(self):
        return self._outstanding

    @property
    def _outstanding(self):
        """Transactions this client signed itself."""
        if self.ledger is None:
            return getattr(self, "_closed_pending", {}).copy()
        return {**self._settling, **self.ledger.outstanding()}

    async def interrupted_submissions(self):
        """Hash-indexed outcomes retained across automatic settlement and restart."""
        async with self._submission_lock:
            results = await self.ledger.run(self.ledger.interruptions, self.slot, journal=True)
            for h in self._outstanding.keys() & results.keys():
                results[h]["outcome"] = None
            return results

    async def acknowledge_interruptions(self, hashes):
        """Forget observed outcomes only. Never releases a pending nonce."""
        hashes = tuple(hashes)
        async with self._submission_lock:
            if set(hashes).intersection(self._outstanding):
                raise UnknownOutcome("Reconcile pending operations first")
            await self.ledger.run(self.ledger.forget, self.slot, hashes, journal=True)

    async def _remember_interruption(self, hashes, nonces, kinds, infos):
        details = {}
        for h, n, kind, raw in zip(hashes, nonces, kinds, infos):
            obj = json.loads(raw)
            rows = obj.get("Orders") or [obj]
            details[h] = dict(
                nonce=n,
                tx_type=kind,
                client_order_indexes=[row["ClientOrderIndex"] for row in rows if "ClientOrderIndex" in row],
            )
        try:
            await self.ledger.run(self.ledger.remember, self.slot, details, journal=True)
        except Exception as exc:
            # The original pending hashes remain durable. A local I/O error
            # here must never turn an ambiguous submission into a safe retry.
            self.stream.last_error = f"Interrupted command history: {type(exc).__name__}"

    async def _preserve_interruption(self, hashes, nonces, kinds, infos, *, after_ack=False):
        # The submission lock must cover the entire recovery sequence. A second
        # cancel (e.g. shutdown following a timeout) cannot detach the writer.
        async def persist():
            await self._remember_interruption(hashes, nonces, kinds, infos)
            if after_ack:
                self._refresh = True
                await self._quarantine(dict(zip(hashes, nonces)))
                self._schedule_check()

        await drain_task(persist())

    async def acknowledge_reconciled(self, hashes):
        """Operator-only. Call after independent reconciliation, then close and reconnect."""
        if not hashes or set(hashes) != set(self._outstanding):
            raise ValueError("Specify every reconciled hash for this slot")
        if self._submission_lock.locked():
            raise RuntimeError("Wait for in-flight transactions to finish")
        self._verified = None
        self._signed.clear()
        async with self._submission_lock:
            await self._resolve(hashes)
            await self.ledger.run(
                self.ledger.complete_resolution, self.slot, dict.fromkeys(hashes, "manual"), journal=True
            )
            await self.ledger.run(self.ledger.clear_resolution, self.slot, tuple(hashes), journal=True)
            for h in hashes:
                self._conflicts.pop(h, None)
                self._failed_acks.pop(h, None)

    async def close(self):
        if self.stream:
            await self.stream.close()
        worker = getattr(self, "_worker", None)
        if worker is not None:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)
        if self.ledger:
            async with self._submission_lock:
                if getattr(self, "_conflicts", None):
                    await self.ledger.run(
                        self.ledger.flag_conflicts, self.slot, self._conflicts.copy(), journal=True
                    )
                if getattr(self, "_failed_acks", None):
                    await self._quarantine_failed_acks()
                self._closed_pending = self._outstanding
                try:
                    await self.ledger.run(self.ledger.close)
                finally:
                    # Ledger.close closes its handles even when SQLite cannot
                    # retire a marker. Let a new client reconcile that marker.
                    self.ledger = None
                    await self._close_transport()
            return
        await self._close_transport()

    async def _close_transport(self):
        if self._lock_file:
            self._lock_file.close()
            self._lock_file = None
        await super().close()

    def _auth_token(self):
        if self.url != API or self.chain_id != CHAIN_ID or len(self.api_key_dict) != 1:
            raise RuntimeError("Use one Lighter Core trading key.")
        slot = next(iter(self.api_key_dict))
        token, err = self.create_auth_token_with_expiry(api_key_index=slot)
        if err or not token:
            raise RuntimeError("Trading key authentication failed.")
        return token

    async def _verify_trading(self, token):
        index = self.account_index
        if not self.ledger:
            raise TradingUnavailable("Connect with a confirmed key policy first.")
        expiry, markets, key_expiry = await asyncio.to_thread(_verify, index, token, self.slot, self.ledger.folder)
        self._approval_expiry = expiry
        self._verified = (index, min(expiry, key_expiry), markets)

    async def verify(self):
        self._verified = None
        token = self._auth_token()
        await self._verify_trading(token)
        return token

    def _fields(self, markets, kw):
        if self.stream:
            self.stream.require()
            if self._blocked():
                raise UnknownOutcome("Reconcile pending transactions before trading")
        if self.stream and not self.stream.books_ready:
            raise NotReady("Waiting for new depth snapshot")
        if not self._verified or (self.stream and self.stream.cancel_only):
            raise RuntimeError("Start a verified connection before signing.")
        index, expiry, allowed = self._verified
        if index != self.account_index or expiry <= time.time() * 1000:
            raise RuntimeError("Account changed or approval expired. Verify again.")
        if not markets or any(m not in allowed for m in markets):
            raise ValueError("Only verified active perpetual markets are supported.")
        for field, value in OURS.items():
            if type(kw.get(field, 0)) is not int or kw.get(field, 0) not in (0, value):
                raise ValueError("Conflicting integrator or fee. No order signed.")
        return {**kw, **OURS}

    create_order = trading_method(lighter.SignerClient.create_order, CreateOrder)
    create_grouped_orders = trading_method(lighter.SignerClient.create_grouped_orders, CreateGroupedOrders)
    modify_order = trading_method(lighter.SignerClient.modify_order)
    cancel_order = trading_method(lighter.SignerClient.cancel_order, CancelOrder)
    cancel_all_orders = trading_method(lighter.SignerClient.cancel_all_orders)

    def sign_create_order(self, *args, **kwargs):
        return self._checked_sign(super().sign_create_order, args, kwargs)

    def sign_modify_order(self, *args, **kwargs):
        return self._checked_sign(super().sign_modify_order, args, kwargs)

    def sign_create_grouped_orders(self, *args, **kwargs):
        return self._checked_sign(super().sign_create_grouped_orders, args, kwargs)

    def sign_cancel_order(self, *args, **kwargs):
        return self._checked_sign(super().sign_cancel_order, args, kwargs, cancel=True)

    def sign_cancel_all_orders(self, *args, **kwargs):
        return self._checked_sign(super().sign_cancel_all_orders, args, kwargs, cancel=True)

    def _checked_sign(self, method, args, kwargs, cancel=False):
        if not self.stream:
            raise NotReady("Connect before signing")
        self.stream.require()
        params, expected, markets = signing_request(method, args, kwargs, self.slot)
        if not cancel:
            params = self._fields(markets, params)
        expected.update(AccountIndex=self.account_index, ApiKeyIndex=self.slot)
        started = int(time.time() * 1000)
        result = method(**params)
        kind, payload, digest, error = result
        if not error:
            data = json.loads(payload)
            check_payload(data, expected, started)
            attrs = data.get("L2TxAttributes") or {}
            if attrs.get("8", 0) != params.get("order_version", 0):
                raise ValueError("Signed order version differs from request")
            if attrs.get("5", 255) != params.get("cancel_all_market_index", 255):
                raise ValueError("Signed cancellation scope differs from request")
            if not cancel:
                if (attrs.get("1"), attrs.get("2"), attrs.get("3")) != (
                    INTEGRATOR,
                    INTEGRATOR_FEE,
                    INTEGRATOR_FEE,
                ):
                    raise ValueError("Missing Sparkling attributes")
            if len(self._signed) >= 500:
                raise RuntimeError("Too many unsent signatures")
            self._signed[(kind, payload)] = (digest, int(data["Nonce"]), cancel, self.stream.generation, self.stream.book_epoch)
        return result

    async def send_tx(self, tx_type, tx_info):
        return await self._submit([tx_type], [tx_info], False)

    async def send_tx_batch(self, tx_types, tx_infos):
        return await self._submit(list(tx_types), list(tx_infos), True)

    async def _submit(self, kinds, infos, batch):
        if not self.stream:
            raise NotReady("Use await connect() before trading")
        if not 1 <= len(kinds) <= 50 or len(infos) != len(kinds):
            raise ValueError("Invalid transaction count")
        async with self._submission_lock:
            self.stream.require()
            if self._blocked():
                raise UnknownOutcome("Resolve earlier submission before using this key")
            keys = list(zip(kinds, infos))
            if any(k not in self._signed for k in keys):
                raise ValueError("Expected unsent transactions signed by this client")
            records = [self._signed[k] for k in keys]
            hashes, nonces, cancels, generations, epochs = map(list, zip(*records))
            if any(g != self.stream.generation for g in generations):
                raise NotReady("Stale signatures")
            def stale_depth():
                return not self.stream.books_ready or any(
                    not cancel and epoch != self.stream.book_epoch for cancel, epoch in zip(cancels, epochs)
                )

            if not all(cancels) and (
                self.stream.cancel_only
                or stale_depth()
                or not self._verified
                or self._verified[0] != self.account_index
                or self._verified[1] <= time.time() * 1000
            ):
                raise NotReady("Verify the account before submission")
            if nonces != list(range(self._next, self._next + len(keys))):
                raise NotReady("Nonce mismatch. Reconcile this key before trading.")
            if batch:
                command, payload = (
                    "jsonapi/sendtxbatch",
                    dict(tx_types=json.dumps(kinds), tx_infos=json.dumps(infos)),
                )
            else:
                command, payload = "jsonapi/sendtx", dict(tx_type=kinds[0], tx_info=json.loads(infos[0]))
            try:
                self._refused.clear()
                await self._mark(hashes, nonces)
                # The socket or a previously acknowledged transaction can change
                # while the journal is busy. Nothing has been sent yet.
                self.stream.require()
                if self._refresh or self._wake.is_set() or self.stream.generation != generations[0]:
                    raise NotReady("Submission state changed during journal write")
                if not all(cancels) and (
                    self.stream.cancel_only or stale_depth() or not self._verified or self._verified[1] <= time.time() * 1000
                ):
                    raise NotReady("Approval or market data changed during journal write")
            except BaseException as failure:
                self._reset_nonce(self._next)
                self._unsent.update(set(hashes).intersection(self._outstanding))
                try:
                    await self._clear_unsent()
                except sqlite3.Error:
                    self._schedule_check()
                    if isinstance(failure, asyncio.CancelledError):
                        raise failure
                    raise NotReady("Nothing sent. Waiting for local journal cleanup.") from None
                except asyncio.CancelledError:
                    self._schedule_check()
                    raise
                raise
            self._signed = {k: v for k, v in self._signed.items() if v[1] > nonces[-1]}
            try:
                try:
                    result = await self.stream.rpc(
                        command,
                        payload,
                        hashes if batch else hashes[0],
                        single_cancel=not batch and cancels[0] and "Index" in payload["tx_info"],
                    )
                except Rejected as exc:
                    self._reset_nonce(self._next)
                    self._refresh = self._refresh or exc.code in (21104, 21105)
                    if any(h in self.stream.txs for h in hashes):
                        self._conflicts.update(zip(hashes, nonces))
                    released = await self._release_checked(
                        dict(zip(hashes, nonces)),
                        dict.fromkeys(hashes, "rejected"),
                        self._next,
                        rejected=True,
                    )
                    if not released:
                        self._refresh = True
                        raise UnknownOutcome(
                            "Conflicting receipt and rejection. Check transaction hashes."
                        ) from exc
                    raise
            except Rejected:
                raise
            except (asyncio.CancelledError, Exception) as exc:
                await self._preserve_interruption(hashes, nonces, kinds, infos)
                if isinstance(exc, (asyncio.CancelledError, UnknownOutcome)):
                    exc.hashes = tuple(hashes)
                    raise
                error = UnknownOutcome("No reliable acknowledgement. Check transaction hashes.")
                error.hashes = tuple(hashes)
                raise error from exc
            # A cancellation/timeout before this point intentionally leaves the
            # entire batch journalled. account_tx can arrive before or after ACK.
            self._next += len(keys)
            self.nonce_manager.nonce[self.slot] = max(self._next - 1, self.nonce_manager.nonce[self.slot])
            self._accepted.update(zip(hashes, nonces))
            for h in hashes:
                if h in self.stream.txs:
                    self._on_tx(self.stream.txs[h])
            try:
                response = (RespSendTxBatch if batch else RespSendTx).from_dict(result)
                await self.ledger.run(self.ledger.acknowledge, self.slot, hashes, self._floor, journal=True)
            except (asyncio.CancelledError, Exception) as exc:
                await self._preserve_interruption(hashes, nonces, kinds, infos, after_ack=True)
                if isinstance(exc, asyncio.CancelledError):
                    raise
                error = UnknownOutcome("Accepted, local confirmation failed. Do not retry.")
                error.hashes = tuple(hashes)
                raise error from exc
            return response


GROUPS = {
    lighter.SignerClient.GROUPING_TYPE_ONE_TRIGGERS_THE_OTHER: "oto",
    lighter.SignerClient.GROUPING_TYPE_ONE_CANCELS_THE_OTHER: "oco",
    lighter.SignerClient.GROUPING_TYPE_ONE_TRIGGERS_A_ONE_CANCELS_THE_OTHER: "otoco",
}


def _order(p):
    order = dict(
        market=p["market_index"], clientOrderIndex=p["client_order_index"], baseAmount=p["base_amount"],
        price=p["price"], isAsk=bool(p["is_ask"]), orderType=p["order_type"], timeInForce=p["time_in_force"],
        reduceOnly=bool(p["reduce_only"]), triggerPrice=p["trigger_price"],
    )
    return order if p["order_expiry"] == -1 else {**order, "orderExpiry": p["order_expiry"]}


def _routed(name):
    """The SDK method with the same arguments, sent through Sparkling. Returns (None, response, None)."""
    sdk_method = getattr(lighter.SignerClient, name)
    call = inspect.signature(sdk_method)

    async def send(self, *args, **kwargs):
        bound = call.bind(self, *args, **kwargs)
        bound.apply_defaults()
        p = dict(bound.arguments)
        del p["self"]
        for field, default in (("nonce", -1), ("api_key_index", 255), ("skip_nonce", 0),
                               ("self_trade_behavior_mode", 0), ("self_trade_equality_mode", 0)):
            if p.pop(field, default) != default:
                raise ValueError(f"Sparkling sets {field}. Leave it out.")
        return None, await getattr(self, "_" + name)(p), None

    send.__name__, send.__doc__ = name, sdk_method.__doc__
    return send


class RoutedClient(SignerClient):
    """Orders go through Sparkling. Account data, fills and books are read with the client's own key."""

    route = None

    async def start_route(self, url, token):
        check_service(await asyncio.to_thread(service_status, url, token), self.account_index)
        self.route = Route(url, token, self.ledger.folder / f"route-{self.account_index}.json")
        await self.route.start()

    @property
    def trading_ready(self):
        return bool(super().trading_ready and self.route and self.route.ready.is_set() and not self.route.unresolved)

    @property
    def unresolved(self):
        return {**super().unresolved, **(self.route.unresolved if self.route else {})}

    def _blocked(self):
        return bool(super()._blocked() or (self.route and self.route.unresolved))

    async def reconcile_pending(self, *, lookup=False):
        """True when nothing is unresolved. `route_outcomes` keeps what became of each settled request."""
        self.route_outcomes = {**getattr(self, "route_outcomes", {}), **await self.route.reconcile()}
        return await super().reconcile_pending(lookup=lookup) and not self.route.unresolved

    async def close(self):
        if self.route:
            await self.route.close()
        await super().close()

    def _direct_only(self, *args, **kwargs):
        raise RuntimeError('Signing here needs connect(route="direct").')

    sign_create_order = sign_modify_order = sign_create_grouped_orders = _direct_only
    sign_cancel_order = sign_cancel_all_orders = _direct_only

    async def send_tx(self, tx_type, tx_info):
        self._direct_only()

    async def send_tx_batch(self, tx_types, tx_infos):
        self._direct_only()

    async def send_ops(self, ops):
        """1 to 15 operations of the service in one Lighter batch: all are accepted, or none."""
        ops = list(ops)
        if not self.route:
            raise NotReady("Use await connect() before trading")
        cancels = bool(ops) and all(op["op"] == "cancel" for op in ops)
        # Added margin only lowers risk: the service takes it while new orders are closed.
        if not all(op["op"] == "cancel" or (op["op"] == "margin" and op.get("direction") == "add") for op in ops):
            self._fields([o["market"] for op in ops for o in op.get("orders", [op])], {})
        ids = [o["clientOrderIndex"] for op in ops for o in op.get("orders", [op]) if "clientOrderIndex" in o]
        note = dict(kinds=[op["op"] for op in ops], client_order_indices=ids)
        return self._response(await self.route.send(dict(type="orders", ops=ops), repeatable=cancels, note=note))

    @staticmethod
    def _response(data):
        hashes = data.get("hashes") or []
        return RespSendTx(
            code=200, message=data.get("outcome"), tx_hash=hashes[-1] if hashes else "",
            predicted_execution_time_ms=0, # -1: not reported. 0 would read as an exhausted quota.
            volume_quota_remaining=data["quotaRemaining"] if type(data.get("quotaRemaining")) is int else -1,
            additional_properties={"hashes": hashes},
        )

    async def _create_order(self, p):
        self._fields([p["market_index"]], {k: p[k] for k in OURS})
        return await self.send_ops([dict(op="create", **_order(p))])

    async def _modify_order(self, p):
        self._fields([p["market_index"]], {k: p[k] for k in OURS})
        if p.get("order_version"):
            raise ValueError("Sparkling does not take order_version.")
        return await self.send_ops([dict(
            op="modify", market=p["market_index"], orderIndex=str(p["order_index"]),
            baseAmount=p["base_amount"], price=p["price"], triggerPrice=p["trigger_price"],
        )])

    async def _create_grouped_orders(self, p):
        if not all(isinstance(o, GroupOrder) for o in p["orders"]):
            raise ValueError("Use GroupOrder for every element")
        orders = [_order(vars(o)) for o in p["orders"]]
        self._fields([o["market"] for o in orders], {k: p[k] for k in OURS})
        if p["grouping_type"] not in GROUPS:
            raise ValueError("Unknown grouping type")
        return await self.send_ops([dict(op="group", type=GROUPS[p["grouping_type"]], orders=orders)])

    async def _cancel_order(self, p):
        return await self.send_ops([dict(op="cancel", market=p["market_index"], orderIndex=str(p["order_index"]))])

    async def _cancel_all_orders(self, p):
        if p["time_in_force"] != self.CANCEL_ALL_TIF_IMMEDIATE or p["cancel_all_market_index"] == 255:
            raise ValueError("Cancel one market at once: set cancel_all_market_index. For a timer use dead_man().")
        if not self.route:
            raise NotReady("Use await connect() before trading")
        body = {"type": "cancel-all", "market": p["cancel_all_market_index"]}
        return self._response(await self.route.send(body, repeatable=True))

    async def _update_leverage(self, p):
        mode = {self.CROSS_MARGIN_MODE: "cross", self.ISOLATED_MARGIN_MODE: "isolated"}[p["margin_mode"]]
        return await self.send_ops([dict(
            op="leverage", market=p["market_index"], fraction=int(10_000 / p["leverage"]), marginMode=mode)])

    async def _update_margin(self, p):
        side = {self.ISOLATED_MARGIN_ADD_COLLATERAL: "add", self.ISOLATED_MARGIN_REMOVE_COLLATERAL: "remove"}
        return await self.send_ops([dict(
            op="margin", market=p["market_index"], usdcAmount=int(p["usdc_amount"] * self.USDC_TICKER_SCALE),
            direction=side[p["direction"]])])

    create_order = _routed("create_order")
    modify_order = _routed("modify_order")
    create_grouped_orders = _routed("create_grouped_orders")
    cancel_order = _routed("cancel_order")
    cancel_all_orders = _routed("cancel_all_orders")
    update_leverage = _routed("update_leverage")
    update_margin = _routed("update_margin")

    async def dead_man(self, timeout_ms, markets=None):
        """Sparkling cancels every order on these markets unless this is called again in time. 0 turns it off.

        The timer lives in the memory of the service: a restart there forgets it."""
        body = {"type": "dead-man", "timeoutMs": timeout_ms}
        return await self.route.send(body if markets is None else {**body, "markets": list(markets)}, repeatable=True)


async def connect(
    env_file=ENV, *, markets=(), state_dir=None, cancel_only=False, market_data="auto", route="sparkling", route_file=None
):
    """Return a verified client. Reuse it across orders and close it on shutdown.

    route="sparkling": orders go through Sparkling's service with your token.
    route="direct": this process signs and sends them to Lighter. The route never changes by itself.
    cancel_only=True is always direct: it is there for when the service is not.
    """
    if route not in ("sparkling", "direct"):
        raise ValueError('route must be "sparkling" or "direct"')
    routed = route == "sparkling" and not cancel_only
    link = route_credentials(route_file) if routed else None
    saved = credentials(env_file)
    if not saved:
        raise RuntimeError("Run setup.sh first.")
    index, slot, key = saved
    kind = RoutedClient if routed else SignerClient
    client = kind(url=API, account_index=index, api_private_keys={slot: key})
    try:
        await client.start(markets, state_dir, cancel_only=cancel_only, market_data=market_data)
        if routed:
            await client.start_route(*link)
    except BaseException:
        await client.close()
        raise
    return client


async def _check():
    route = "sparkling" if ROUTE_ENV.exists() else "direct"
    client = await connect(route=route)
    try:
        if client.unresolved:
            raise UnknownOutcome("Outstanding transactions")
        if not client.trading_ready:
            if client.stream.last_error == "History unavailable (AggregateConflict)":
                raise SystemExit(
                    "Aggregate conflict. Check the export and references/integration.md "
                    "before running sh scripts/setup.sh --repair-aggregates."
                )
            raise NotReady("Cancellation only. Check account and approval.")
        print(
            f"Verified | WebSocket ready | account {client.account_index} | {NETWORK} | route {route} | Sparkling {INTEGRATOR} | maker/taker {INTEGRATOR_FEE} ticks"
        )
    finally:
        await client.close()


if __name__ == "__main__":
    try:
        asyncio.run(_check())
    except Exception as exc:
        raise SystemExit(f"Verification failed ({type(exc).__name__}). Check setup status.") from None
