"""One private SQLite ledger per Core account. No credentials or signed payloads."""

import asyncio
from decimal import Decimal, InvalidOperation
from email.utils import parsedate_to_datetime
import itertools
import json
import os
import sqlite3
import warnings
import time
from pathlib import Path
from urllib.error import HTTPError, URLError

from fund_config import request
from sparkling_terms import NETWORK


async def drain_task(work, *, on_cancel=None):
    """Wait for the worker even across repeated cancellation of its caller."""
    task = asyncio.create_task(work)
    interrupted = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            interrupted = True
            if on_cancel is not None:
                on_cancel()
    result = task.result()
    if interrupted:
        raise asyncio.CancelledError
    return result


def state_root(base=None):
    root = Path(
        base or os.environ.get("SPARKLING_STATE_DIR", "~/.local/state/sparkling-lighter-fund")
    ).expanduser()
    if not root.is_absolute():
        raise ValueError("Use an absolute SPARKLING_STATE_DIR or state_dir")
    # Keep the existing mainnet journal visible. A testnet-first install must
    # not let mkdir(parents=True) create this directory with mode 755.
    if NETWORK == "mainnet":
        return root
    root.mkdir(parents=True, mode=0o700, exist_ok=True)
    if root.is_symlink() or root.stat().st_uid != os.getuid() or root.stat().st_mode & 0o022:
        raise PermissionError("Use a state root owned and writable only by you")
    return root / "testnet"


def trade_id(row):
    return int(row.get("trade_id_str") or row["trade_id"])


class AggregateConflict(ValueError):
    """Stop recovery and reconcile the affected rows against the venue."""


def identifier(value):
    if type(value) not in (int, str) or not str(value).isascii() or not str(value).isdecimal():
        raise AggregateConflict("Invalid aggregate identifier")
    return str(int(value))


def group_key(row):
    order = identifier(row.get("order_id"))
    if order == "0":
        # Synthetic settlements have no order. The first trade anchors the event
        # while last_trade_id is a revision number, not part of its identity.
        market = identifier(row.get("market_id"))
        event = identifier(row.get("first_trade_id"))
        if event == "0" or int(event) > int(identifier(row.get("last_trade_id"))):
            raise AggregateConflict("Ambiguous synthetic event")
        order = f"event/{market}/{event}"
    return order, row["type"], row["role"]


OPTIONAL_BEFORE = ("position_size_before", "entry_quote_before")


def check_revision(old, new):
    """Return the canonical row, preserving known metadata for the same revision."""
    for name in ("market_id", "first_trade_id"):
        if name in old and name in new and identifier(old[name]) != identifier(new[name]):
            raise AggregateConflict(f"Conflicting aggregate {name}")
    if int(old["last_trade_id"]) != int(new["last_trade_id"]):
        return new
    merged = old
    for name in (
        "fill_count",
        "size",
        "usd_amount",
        "closed_size",
        "closed_usd_amount",
        "pnl",
        "average_price",
        "fee",
        "integrator_fee",
        "fee_asset_id",
        "allocated_margin_usdc_before",
        "allocated_margin_usdc_after",
        *OPTIONAL_BEFORE,
    ):
        left, right = old.get(name), new.get(name)
        if left is None and right is None:
            continue
        if name in OPTIONAL_BEFORE and (left is None or right is None):
            known = right if left is None else left
            try:
                if not Decimal(str(known)).is_finite():
                    raise InvalidOperation
            except InvalidOperation:
                raise AggregateConflict(f"Invalid aggregate {name}") from None
            if left is None:
                merged = {**merged, name: right}
            continue
        try:
            a, b = Decimal(str(left)), Decimal(str(right))
            if a.is_finite() and b.is_finite() and a == b:
                continue
        except InvalidOperation:
            pass
        raise AggregateConflict(f"Conflicting aggregate {name}. Reconcile history before continuing.")
    return merged


class Ledger:
    def __init__(self, account, root, *, journal_only=False):
        self.account = account
        folder = state_root(root)
        self.folder = folder
        folder.mkdir(parents=True, mode=0o700, exist_ok=True)
        if folder.is_symlink() or folder.stat().st_uid != os.getuid() or folder.stat().st_mode & 0o077:
            raise PermissionError("Use a private state directory (mode 700)")
        path = folder / f"core-{int(account)}.db"
        if path.is_symlink():
            raise PermissionError("Invalid history file")
        journal = folder / f"pending-{int(account)}.db"
        if journal.is_symlink():
            raise PermissionError("Invalid pending file")
        self.db = None
        if not journal_only:
            self.db = sqlite3.connect(path, timeout=5, check_same_thread=False)
            path.chmod(0o600)
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.executescript("""
            CREATE TABLE IF NOT EXISTS fills(seq INTEGER PRIMARY KEY AUTOINCREMENT, market, id TEXT, ts INTEGER, row TEXT, UNIQUE(market,id));
            CREATE INDEX IF NOT EXISTS fills_time ON fills(ts);
            CREATE TABLE IF NOT EXISTS grouped(id TEXT, kind TEXT, role TEXT, last TEXT, ts INTEGER,
                row TEXT, PRIMARY KEY(id,kind,role));
            CREATE INDEX IF NOT EXISTS group_time ON grouped(ts);
            CREATE TABLE IF NOT EXISTS sync(started INTEGER);
            CREATE TABLE IF NOT EXISTS group_sync(singleton INTEGER PRIMARY KEY, last TEXT NOT NULL);
            """)
        # Only the event loop may authorize retirement, after its last
        # receipt check. This set never has to survive a process crash.
        self._retired = set()
        self.journal = sqlite3.connect(journal, timeout=5, check_same_thread=False)
        journal.chmod(0o600)
        try:
            self.journal.execute("PRAGMA journal_mode=WAL")
            self.journal.execute("PRAGMA synchronous=FULL")
            self.journal.execute(
                "CREATE TABLE IF NOT EXISTS pending(hash TEXT PRIMARY KEY, slot INTEGER, nonce INTEGER)"
            )
            self.journal.executescript("""
            CREATE TABLE IF NOT EXISTS accepted(hash TEXT PRIMARY KEY, slot INTEGER, nonce INTEGER, UNIQUE(slot,nonce));
            CREATE TABLE IF NOT EXISTS executed(slot INTEGER PRIMARY KEY, floor INTEGER NOT NULL);
            """)
            self.journal.executescript("""
            CREATE TABLE IF NOT EXISTS migrated(version INTEGER PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS conflicts(hash TEXT PRIMARY KEY, slot INTEGER, nonce INTEGER);
            CREATE TABLE IF NOT EXISTS resolving(hash TEXT PRIMARY KEY, slot INTEGER, nonce INTEGER);
            CREATE TABLE IF NOT EXISTS interrupted(hash TEXT PRIMARY KEY, slot INTEGER, details TEXT, outcome TEXT);
            """)
            if self.db is not None:
                self._migrate()
                with self.journal as db:
                    db.execute("INSERT OR IGNORE INTO migrated VALUES (1)")
                self._rekey_events()
            elif (
                path.exists()
                and not self.journal.execute("SELECT 1 FROM migrated WHERE version=1").fetchone()
            ):
                raise RuntimeError("Migrate legacy pending transactions before opening a reserve key")
            self._markers = {}
            self._writes = asyncio.Lock()
            self._history = asyncio.Lock()
        except BaseException:
            self.close()
            raise

    async def run(self, fn, *args, journal=False):
        """One writer per connection. Never release its lock with a thread still writing."""
        async with self._writes if journal else self._history:
            return await drain_task(asyncio.to_thread(fn, *args))

    def load_pending(self, slot):
        # The caller already owns the exclusive account+slot file lock.
        with self.journal as db:
            # A crash can hide a newer receipt between the final disk write
            # and the event-loop check. A stale failure cannot unlock this nonce.
            db.execute(
                "INSERT OR IGNORE INTO conflicts SELECT hash,slot,nonce FROM resolving "
                "WHERE slot=? AND nonce>=COALESCE((SELECT floor FROM executed WHERE slot=?),0)",
                (slot, slot),
            )
            db.execute("INSERT OR IGNORE INTO pending SELECT * FROM conflicts WHERE slot=?", (slot,))
            db.execute("DELETE FROM accepted WHERE slot=? AND hash IN (SELECT hash FROM conflicts)", (slot,))
            db.execute("INSERT OR IGNORE INTO pending SELECT * FROM resolving WHERE slot=?", (slot,))
            db.execute("DELETE FROM resolving WHERE slot=?", (slot,))
        self.conflicts = dict(self.journal.execute("SELECT hash,nonce FROM conflicts WHERE slot=?", (slot,)))
        self._markers = self.pending(slot)
        accepted = dict(self.journal.execute("SELECT hash,nonce FROM accepted WHERE slot=?", (slot,)))
        row = self.journal.execute("SELECT floor FROM executed WHERE slot=?", (slot,)).fetchone()
        return accepted, row[0] if row else 0

    def outstanding(self):
        return self._markers.copy()

    def _rekey_events(self):
        # Only rows retained by old versions can be migrated. Older overwritten
        # settlements require a new export from the venue.
        if not self.db.execute("SELECT 1 FROM grouped WHERE id='0'").fetchone():
            return
        with self.db as db:
            db.execute("BEGIN IMMEDIATE")
            rows = db.execute("SELECT rowid,row FROM grouped WHERE id='0'").fetchall()
            for rowid, raw in rows:
                row = json.loads(raw)
                key = group_key(row)
                if not key[0].startswith("event/"):
                    raise AggregateConflict("Invalid legacy aggregate")
                db.execute("UPDATE grouped SET id=? WHERE rowid=?", (key[0], rowid))

        if rows:
            warnings.warn(
                "Legacy synthetic aggregates migrated. Reconcile older settlements against a fresh export before reporting.",
                RuntimeWarning,
                stacklevel=2,
            )

    def _migrate(self):
        # Serialize upgrades. Commit the new copy before dropping legacy rows.
        # A crash in between can only leave duplicates, never a lost marker.
        legacy = "SELECT 1 FROM sqlite_master WHERE type='table' AND name='pending'"
        if not self.db.execute(legacy).fetchone():
            return
        with self.db as old:
            old.execute("BEGIN IMMEDIATE")
            if not old.execute(legacy).fetchone():
                return
            with self.journal as new:
                new.execute("BEGIN IMMEDIATE")
                for row in old.execute("SELECT hash,slot,nonce FROM pending"):
                    new.execute("INSERT OR IGNORE INTO pending VALUES (?,?,?)", row)
                    if new.execute("SELECT * FROM pending WHERE hash=?", (row[0],)).fetchone() != row:
                        raise ValueError("Conflicting legacy transaction")
            old.execute("DROP TABLE pending")

    def close(self):
        try:
            if self._retired:
                with self.journal as db:
                    self._prune_retired(db)
                self._retired.clear()
        finally:
            self.journal.close()
            if self.db is not None:
                self.db.close()

    def checkpoint(self):
        row = self.db.execute("SELECT started FROM sync").fetchone()
        latest = self.db.execute(
            "SELECT id,ts FROM fills ORDER BY ts DESC,length(id) DESC,id DESC LIMIT 1"
        ).fetchone()
        fills = (int(latest[0]), latest[1]) if latest else (0, row[0] if row else None)
        groups = self.db.execute("SELECT last FROM group_sync WHERE singleton=1").fetchone()
        return (*fills, int(groups[0])) if groups else fills

    def _version(self):
        # data_version changes on writes by other connections only.
        return self.db.execute("PRAGMA data_version").fetchone()[0], self.db.total_changes

    def read_tail(self):
        with self.db as db:
            db.execute("BEGIN")
            version = self._version()
            return version, (self.recent(False, 10000), self.recent(True, 10000))

    def apply(self, fills, groups, started=None, *, group_high=0, ordered=False, repair=False):
        with self.db as db:
            # A context manager alone doesn't start a transaction before SELECT.
            # Serialize revision comparisons and updates even for group-only batches.
            db.execute("BEGIN IMMEDIATE")
            before = self._version()
            if started is not None:
                db.execute("INSERT INTO sync SELECT ? WHERE NOT EXISTS (SELECT 1 FROM sync)", (started,))
            for r in fills if ordered else sorted(fills, key=trade_id):
                if self.account not in (int(r["ask_account_id"]), int(r["bid_account_id"])):
                    raise ValueError("Unexpected fill account")
                db.execute(
                    "INSERT OR IGNORE INTO fills(market,id,ts,row) VALUES (?,?,?,?)",
                    (int(r["market_id"]), str(trade_id(r)), int(r["timestamp"]), json.dumps(r)),
                )
            if repair:
                # A full venue export must cover every stored identity and revision.
                # Archive and replacement commit together, without touching pending.
                db.execute(
                    "CREATE TABLE IF NOT EXISTS aggregate_archive "
                    "(repair INTEGER, id TEXT, kind TEXT, role TEXT, last TEXT, ts INTEGER, row TEXT)"
                )
                revision = db.execute("SELECT COALESCE(MAX(repair),0)+1 FROM aggregate_archive").fetchone()[0]
                db.execute("INSERT INTO aggregate_archive SELECT ?, * FROM grouped", (revision,))
                db.execute("DELETE FROM grouped")
            for r in groups:
                if int(r["account_index"]) != self.account:
                    raise ValueError("Unexpected aggregate account")
                key = group_key(r)
                last = int(identifier(r["last_trade_id"]))
                prev = db.execute(
                    "SELECT last,row FROM grouped WHERE id=? AND kind=? AND role=?", key
                ).fetchone()
                if prev:
                    old = json.loads(prev[1])
                    r = check_revision(old, r)
                    if int(prev[0]) > last or r is old:
                        continue
                    if int(prev[0]) == last:
                        # The incremental WS tail normally ignores an equal ID.
                        # Reload the committed snapshot after metadata enrichment.
                        before = None
                db.execute(
                    "INSERT OR REPLACE INTO grouped VALUES (?,?,?,?,?,?)",
                    (*key, str(last), int(r["last_timestamp"]), json.dumps(r)),
                )

            if repair:
                missing = db.execute(
                    "SELECT 1 FROM aggregate_archive a LEFT JOIN grouped g USING(id,kind,role) "
                    "WHERE a.repair=? AND (g.last IS NULL OR length(g.last)<length(a.last) "
                    "OR (length(g.last)=length(a.last) AND g.last<a.last)) LIMIT 1",
                    (revision,),
                ).fetchone()
                if missing:
                    raise AggregateConflict(
                        "Incomplete or stale aggregate export. Previous history retained."
                    )
                # A repair may change actual totals, but it must not discard
                # known before-position data merely because REST omits it.
                pairs = db.execute(
                    "SELECT a.row,g.row FROM aggregate_archive a JOIN grouped g USING(id,kind,role,last) "
                    "WHERE a.repair=?",
                    (revision,),
                )
                for previous, current in pairs:
                    old, row = json.loads(previous), json.loads(current)
                    known = {
                        k: old[k] for k in OPTIONAL_BEFORE if row.get(k) is None and old.get(k) is not None
                    }
                    if known:
                        db.execute(
                            "UPDATE grouped SET row=? WHERE id=? AND kind=? AND role=?",
                            (json.dumps({**row, **known}), *group_key(row)),
                        )
            # A live update can arrive ahead of missing groups, so only REST
            # recovery can advance this checkpoint. Commit it with its rows.
            if group_high:
                current = db.execute("SELECT last FROM group_sync WHERE singleton=1").fetchone()
                if not current or group_high > int(current[0]):
                    db.execute("INSERT OR REPLACE INTO group_sync VALUES (1,?)", (str(group_high),))
            return before, self._version()

    def recent(self, grouped=False, limit=100):
        if not 1 <= limit <= 10000:
            raise ValueError("Invalid history window")
        table, col = ("grouped", "last") if grouped else ("fills", "id")
        sql = f"SELECT row FROM {table} ORDER BY ts DESC,length({col}) DESC,{col} DESC LIMIT ?"
        return [json.loads(v) for (v,) in self.db.execute(sql, (limit,))]

    async def since_async(self, after, limit=500):
        return await self.run(self.since, after, limit)

    def since(self, after, limit=500):
        """Read every local fill in insertion order, including late arrivals after recovery."""
        if not 1 <= limit <= 10000:
            raise ValueError("Invalid history window")
        sql = "SELECT rowid,row FROM fills WHERE rowid>? ORDER BY rowid LIMIT ?"
        return [(cursor, json.loads(row)) for cursor, row in self.db.execute(sql, (after, limit))]

    def pending(self, slot):
        return dict(self.journal.execute("SELECT hash,nonce FROM pending WHERE slot=?", (slot,)))

    def mark(self, hashes, slot, nonces):
        entries = [(h, slot, n) for h, n in zip(hashes, nonces, strict=True)]
        with self.journal as db:
            self._prune_retired(db)
            db.executemany("INSERT INTO pending VALUES (?,?,?)", entries)
            db.executemany(
                "UPDATE interrupted SET outcome=NULL WHERE hash=? AND slot=?",
                [(h, slot) for h, _, _ in entries],
            )
            db.executemany("DELETE FROM accepted WHERE hash=? AND slot=? AND nonce=?", entries)
        self._retired.clear()
        self._markers = {**self._markers, **{h: n for h, _, n in entries}}

    @staticmethod
    def _record_floor(db, slot, floor):
        if floor:
            db.execute(
                "INSERT INTO executed VALUES (?,?) ON CONFLICT(slot) DO UPDATE SET floor=max(floor,excluded.floor)",
                (slot, floor),
            )
            db.execute("DELETE FROM accepted WHERE slot=? AND nonce<?", (slot, floor))

    def acknowledge(self, slot, hashes, floor):
        """Atomically transition from uncertain delivery to accepted, awaiting execution."""
        with self.journal as db:
            for h in hashes:
                if (
                    db.execute(
                        "INSERT INTO accepted SELECT * FROM pending WHERE hash=? AND slot=?", (h, slot)
                    ).rowcount
                    != 1
                ):
                    raise RuntimeError("Missing pending transaction")
            db.executemany("DELETE FROM pending WHERE hash=?", [(h,) for h in hashes])
            self._record_floor(db, slot, floor)
        self._markers = {h: n for h, n in self._markers.items() if h not in hashes}

    def settle(self, slot, failed, floor):
        with self.journal as db:
            db.executemany("DELETE FROM accepted WHERE slot=? AND hash=?", [(slot, h) for h in failed])
            self._record_floor(db, slot, floor)

    def flag_conflicts(self, slot, conflicts):
        with self.journal as db:
            db.executemany(
                "INSERT OR IGNORE INTO conflicts VALUES (?,?,?)", [(h, slot, n) for h, n in conflicts.items()]
            )

    def stage_resolution(self, slot, pending):
        # A crash while awaiting the worker must still leave a recoverable hash.
        with self.journal as db:
            db.executemany(
                "INSERT OR REPLACE INTO resolving VALUES (?,?,?)", [(h, slot, n) for h, n in pending.items()]
            )

    def complete_resolution(self, slot, results):
        with self.journal as db:
            for h, outcome in results.items():
                db.execute("UPDATE interrupted SET outcome=? WHERE slot=? AND hash=?", (outcome, slot, h))

    def commit_resolution(self, slot, hashes):
        # Only a persisted execution floor is safe to substitute for a marker
        # while the event loop can still see a conflicting receipt.
        with self.journal as db:
            db.executemany(
                "DELETE FROM resolving WHERE slot=? AND hash=? "
                "AND nonce < (SELECT floor FROM executed WHERE slot=?)",
                [(slot, h, slot) for h in hashes],
            )

    def confirm_resolution(self, slot, hashes):
        # No await or I/O between the caller's final validation and this vote.
        self._retired.update((slot, h) for h in hashes)

    def _prune_retired(self, db):
        # Run in the next mark transaction (or during a clean close). A crash
        # before this point conservatively reopens the prior reconciliation.
        if self._retired:
            db.executemany("DELETE FROM resolving WHERE slot=? AND hash=?", self._retired)
            db.executemany("DELETE FROM conflicts WHERE slot=? AND hash=?", self._retired)

    def clear_resolution(self, slot, hashes):
        """Operator has independently reconciled these submissions."""
        with self.journal as db:
            pairs = [(slot, h) for h in hashes]
            db.executemany("DELETE FROM resolving WHERE slot=? AND hash=?", pairs)
            db.executemany("DELETE FROM conflicts WHERE slot=? AND hash=?", pairs)

    def remember(self, slot, details):
        with self.journal as db:
            db.executemany(
                "INSERT OR REPLACE INTO interrupted VALUES (?,?,?,NULL)",
                [(h, slot, json.dumps(item)) for h, item in details.items()],
            )

    def interruptions(self, slot):
        return {
            h: {**json.loads(raw), "outcome": outcome}
            for h, raw, outcome in self.journal.execute(
                "SELECT hash,details,outcome FROM interrupted WHERE slot=?", (slot,)
            )
        }

    def forget(self, slot, hashes):
        with self.journal as db:
            db.executemany("DELETE FROM interrupted WHERE slot=? AND hash=?", [(slot, h) for h in hashes])

    def resolve(self, hashes):
        hashes = set(hashes)
        with self.journal as db:
            db.executemany("DELETE FROM pending WHERE hash=?", [(h,) for h in hashes])
        self._markers = {h: n for h, n in self._markers.items() if h not in hashes}


def group_watermark(rows):
    return max((int(identifier(row["last_trade_id"])) for row in rows), default=0)


_HISTORY_THROTTLES = (405, 429, 23000)


class HistoryRetry(RuntimeError):
    """Retry recovery on a fresh snapshot after the server cooldown."""

    def __init__(self, delay):
        super().__init__("History unavailable")
        self.delay = delay


def _retry_delay(value, code, attempt, *, backfill):
    throttled = code in _HISTORY_THROTTLES
    if backfill:
        default = 60 if throttled else 2**attempt
    else:
        default = 60 if throttled else 5
    if value is None:
        return default
    raw = str(value).strip()
    try:
        if raw.isascii() and raw.isdecimal():
            delay = float(int(raw))
        else:
            delay = parsedate_to_datetime(raw).timestamp() - time.time()
    except (ValueError, TypeError, OverflowError, OSError):
        if not backfill:
            return default
        raise RuntimeError("Invalid Retry-After for history request") from None
    if backfill and delay > 60:
        raise RuntimeError("Backfill paused. Retry-After exceeds 60 seconds")
    return max(60 if code == 405 else 1, delay)


def _history_page(path, token, params, *, backfill):
    # Only manual backfill retries inline, retaining the cursor and refreshing
    # auth. Startup returns immediately so cancellations stay available.
    for attempt in range(3 if backfill else 1):
        auth = token() if callable(token) else token
        retry_after = None
        try:
            reply = request(path, auth=auth, **params)
        except HTTPError as exc:
            code = exc.code
            retry_after = (exc.headers or {}).get("Retry-After")
            exc.close()
        except (TimeoutError, URLError) as exc:
            if not backfill or (isinstance(exc, URLError) and not isinstance(exc.reason, TimeoutError)):
                raise
            code = None
        else:
            code = reply.get("code") if isinstance(reply, dict) else None
            if type(code) is not int:
                raise RuntimeError("History unavailable")
            if code == 200:
                return reply
            retry_after = reply.get("retry_after")
        temporary = code is None or code in _HISTORY_THROTTLES or code in range(500, 600)
        if attempt == 2 or not temporary:
            raise RuntimeError("History unavailable")
        delay = _retry_delay(retry_after, code, attempt, backfill=backfill)
        if not backfill:
            raise HistoryRetry(delay)
        time.sleep(delay)


def history_pages(account, token, checkpoint, grouped, *, backfill=False, stop=None):
    high, ts = checkpoint[:2]
    group_high = checkpoint[2] if len(checkpoint) > 2 else 0
    path = "/api/v1/aggregatedTrades" if grouped else "/api/v1/trades"
    params = dict(account_index=account, limit=100)
    # No timestamp cutoff on aggregates. A newer live event (or raw fill)
    # doesn't prove the intervening order revisions reached this client.
    if not grouped:
        params.update(sort_by="trade_id", sort_dir="desc")
    cursors = set()
    for page in itertools.count() if backfill else range(25):
        if page:
            time.sleep(1.0 if backfill else 0.35)
        if stop is not None and stop.is_set():
            return
        reply = _history_page(path, token, params, backfill=backfill)
        if not isinstance(reply.get("trades"), list):
            raise RuntimeError("History unavailable")
        batch = reply["trades"]
        cursor = reply.get("next_cursor")
        if cursor and (cursor in cursors or not batch):
            raise RuntimeError("History cursor stalled")
        yield batch
        if not cursor:
            return
        if not backfill:
            if ts is None:
                return
            if grouped:
                # The endpoint sorts *orders*, then flattens subgroups by role.
                # A single old subgroup inside a newer order isn't a page boundary.
                if group_high and group_watermark(batch) <= group_high:
                    return
            elif any(trade_id(r) <= high or (not high and int(r["timestamp"]) < ts - 60000) for r in batch):
                return
        cursors.add(cursor)
        params["cursor"] = cursor
    raise RuntimeError("History gap exceeds recovery budget. Run sh scripts/setup.sh --backfill")


def recover(account, token, checkpoint, *, backfill=False, stop=None):
    """Cold start takes one page. Later recoveries overlap durable checkpoints."""

    def read(grouped):
        pages = history_pages(account, token, checkpoint, grouped, backfill=backfill, stop=stop)
        return [row for page in pages for row in page]

    return read(False), read(True)
