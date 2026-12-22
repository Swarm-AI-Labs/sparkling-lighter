"""One-shot history repair. Never submit an order or clear a pending marker."""

import asyncio
import fcntl
import json
import os
import sqlite3
import sys
import tempfile
import time
from contextlib import closing
from pathlib import Path

from fund_config import API, credentials
from history import AggregateConflict, Ledger, group_watermark, history_pages
from sparkling_terms import CHAIN_ID


def backfill(ledger, token, *, repair=False):
    started = int(time.time() * 1000)
    # Explicit repair scans both streams to exhaustion, including gaps below
    # a known ID. Spool pages privately without holding the live DB write lock
    # during network waits. Publish only after both scans finish successfully.
    with tempfile.TemporaryDirectory(dir=ledger.folder) as tmp:
        with closing(sqlite3.connect(Path(tmp) / "pages.db")) as stage:
            stage.execute("CREATE TABLE pages (grouped INTEGER, payload TEXT)")
            counts = [0, 0]
            group_high = 0
            for grouped in (True,) if repair else (False, True):
                for batch in history_pages(ledger.account, token, (0, None), grouped, backfill=True):
                    if grouped:
                        group_high = max(group_high, group_watermark(batch))
                    counts[grouped] += len(batch)
                    stage.execute("INSERT INTO pages VALUES (?,?)", (grouped, json.dumps(batch)))

            def rows(grouped):
                # Raw fills are fetched newest first. Insert oldest first for since().
                for (raw,) in stage.execute(
                    "SELECT payload FROM pages WHERE grouped=? ORDER BY rowid DESC", (grouped,)
                ):
                    yield from reversed(json.loads(raw))

            ledger.apply(
                rows(False),
                rows(True),
                None if repair else started,
                group_high=group_high,
                ordered=True,
                repair=repair,
            )
            return tuple(counts)


async def main():
    import lighter

    if sys.argv[1:] not in ([], ["--repair-aggregates"]):
        raise SystemExit("Use sh scripts/setup.sh --backfill or --repair-aggregates")
    repair = bool(sys.argv[1:])
    saved = credentials()
    if not saved:
        raise SystemExit("Set SPARKLING_FUND_ENV to the credentials file.")
    account, slot, key = saved
    if repair:
        print(
            f"Rebuild aggregates from Lighter for account {account}. Check the export first. "
            "Stop history writers. Existing aggregates will be archived."
        )
        if not sys.stdin.isatty() or input("Type REPAIR to continue: ").strip() != "REPAIR":
            raise SystemExit("Repair cancelled.")
    ledger = await asyncio.to_thread(Ledger, account, None)
    root = ledger.folder
    try:
        with (root / f"{account}-{slot}.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            signer = lighter.SignerClient(
                url=API, chain_id=CHAIN_ID, account_index=account, api_private_keys={slot: key}
            )
            try:

                def token():
                    value, err = signer.create_auth_token_with_expiry(api_key_index=slot)
                    if err or not value:
                        raise RuntimeError("Cannot authorize history access")
                    return value

                n, g = await ledger.run(lambda: backfill(ledger, token, repair=repair))
                print(f"Account {account}: {n} fills, {g} groups read. Pending records unchanged.")
            finally:
                await signer.close()
    finally:
        await ledger.run(ledger.close)


if __name__ == "__main__":
    os.umask(0o077)
    try:
        asyncio.run(main())
    except AggregateConflict:
        raise SystemExit(
            "History conflict. Previous data retained. Check the venue export and "
            "references/integration.md before using --repair-aggregates."
        ) from None
    except BlockingIOError:
        raise SystemExit("Stop the client for this key first.") from None
    except Exception as exc:
        raise SystemExit(f"Backfill failed ({type(exc).__name__}). Check connectivity and retry.") from None
