"""One private SQLite ledger per Core account. No credentials or signed payloads."""

import asyncio
import itertools
import json
import os
import sqlite3
import time
from pathlib import Path

from fund_config import request
from sparkling_terms import NETWORK


def state_root(base=None):
    root = Path(
        base or os.environ.get("SPARKLING_STATE_DIR", "~/.local/state/sparkling-lighter-fund")
    ).expanduser()
    # Existing mainnet journals and slot locks must remain visible after upgrade.
    return root if NETWORK == "mainnet" else root / "testnet"


def trade_id(row):
    return int(row.get("trade_id_str") or row["trade_id"])


class Ledger:
    def __init__(self, account, root):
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
        """)
        self.journal = sqlite3.connect(journal, timeout=5, check_same_thread=False)
        journal.chmod(0o600)
        try:
            self.journal.execute("PRAGMA journal_mode=WAL")
            self.journal.execute("PRAGMA synchronous=FULL")
            self.journal.execute(
                "CREATE TABLE IF NOT EXISTS pending(hash TEXT PRIMARY KEY, slot INTEGER, nonce INTEGER)"
            )
            self._migrate()
            self._markers = {}
            self._writes = asyncio.Lock()
            self._history = asyncio.Lock()
        except BaseException:
            self.close()
            raise

    async def run(self, fn, *args, journal=False):
        """One writer per connection. Never release its lock with a thread still writing."""
        async with self._writes if journal else self._history:
            task = asyncio.create_task(asyncio.to_thread(fn, *args))
            interrupted = False
            while not task.done():
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError:
                    interrupted = True
            result = task.result()
            if interrupted:
                raise asyncio.CancelledError
            return result

    def load_pending(self, slot):
        # The caller already owns the exclusive account+slot file lock.
        self._markers = self.pending(slot)

    def outstanding(self):
        return self._markers.copy()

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
        self.journal.close()
        self.db.close()

    def checkpoint(self):
        row = self.db.execute("SELECT started FROM sync").fetchone()
        latest = self.db.execute(
            "SELECT id,ts FROM fills ORDER BY ts DESC,length(id) DESC,id DESC LIMIT 1"
        ).fetchone()
        return (int(latest[0]), latest[1]) if latest else (0, row[0] if row else None)

    def apply(self, fills, groups, started=None):
        with self.db as db:
            if started is not None:
                db.execute("INSERT INTO sync SELECT ? WHERE NOT EXISTS (SELECT 1 FROM sync)", (started,))
            for r in sorted(fills, key=trade_id):
                if self.account not in (int(r["ask_account_id"]), int(r["bid_account_id"])):
                    raise ValueError("Unexpected fill account")
                db.execute(
                    "INSERT OR IGNORE INTO fills(market,id,ts,row) VALUES (?,?,?,?)",
                    (int(r["market_id"]), str(trade_id(r)), int(r["timestamp"]), json.dumps(r)),
                )
            for r in groups:
                if int(r["account_index"]) != self.account:
                    raise ValueError("Unexpected aggregate account")
                key = (str(r["order_id"]), r["type"], r["role"])
                last = int(r["last_trade_id"])
                prev = db.execute(
                    "SELECT last,row FROM grouped WHERE id=? AND kind=? AND role=?", key
                ).fetchone()
                if prev and int(prev[0]) >= last:
                    if int(prev[0]) == last and json.loads(prev[1])["fill_count"] != r["fill_count"]:
                        raise ValueError("Conflicting aggregate")
                    continue
                db.execute(
                    "INSERT OR REPLACE INTO grouped VALUES (?,?,?,?,?,?)",
                    (*key, str(last), int(r["last_timestamp"]), json.dumps(r)),
                )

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
            db.executemany("INSERT INTO pending VALUES (?,?,?)", entries)
        self._markers = {**self._markers, **{h: n for h, _, n in entries}}

    def resolve(self, hashes):
        hashes = set(hashes)
        with self.journal as db:
            db.executemany("DELETE FROM pending WHERE hash=?", [(h,) for h in hashes])
        self._markers = {h: n for h, n in self._markers.items() if h not in hashes}


def recover(account, token, checkpoint, *, backfill=False):
    """Cold start takes one page. Later recoveries overlap the durable fill checkpoint."""
    high, ts = checkpoint

    def read(grouped):
        path = "/api/v1/aggregatedTrades" if grouped else "/api/v1/trades"
        params = dict(account_index=account, limit=100)
        if grouped and ts:
            params["start_timestamp"] = max(1737072000000, ts - 60000)
        if not grouped:
            params.update(sort_by="trade_id", sort_dir="desc")
        rows, cursors = [], set()
        for page in itertools.count() if backfill else range(25):
            if page:
                time.sleep(1.0 if backfill else 0.35)
            reply = request(path, auth=token() if callable(token) else token, **params)
            if reply.get("code") != 200 or not isinstance(reply.get("trades"), list):
                raise RuntimeError("History unavailable")
            batch = reply["trades"]
            rows.extend(batch)
            cursor = reply.get("next_cursor")
            if not cursor or (ts is None and not backfill):
                return rows
            if (
                ts is not None
                and not grouped
                and any(trade_id(r) <= high or (not high and int(r["timestamp"]) < ts - 60000) for r in batch)
            ):
                return rows
            if cursor in cursors or not batch:
                raise RuntimeError("History cursor stalled")
            cursors.add(cursor)
            params["cursor"] = cursor
        raise RuntimeError("History gap exceeds recovery budget. Run sh scripts/setup.sh --backfill")

    return read(False), read(True)
