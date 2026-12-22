"""One-shot history repair. Never submit an order or clear a pending marker."""

import asyncio
import fcntl
import os
from sparkling_terms import CHAIN_ID
import time

from fund_config import API, credentials
from history import Ledger, recover


def backfill(ledger, token):
    started = int(time.time() * 1000)
    # Advance neither high-water mark if either feed fails midway.
    fills, groups = recover(ledger.account, token, ledger.checkpoint(), backfill=True)
    ledger.apply(fills, groups, started)
    return len(fills), len(groups)


async def main():
    import lighter

    saved = credentials()
    if not saved:
        raise SystemExit("Set SPARKLING_FUND_ENV to the credentials file.")
    account, slot, key = saved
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

                n, g = await ledger.run(backfill, ledger, token)
                print(f"Account {account}: {n} fills, {g} groups read. Pending records unchanged.")
            finally:
                await signer.close()
    finally:
        await ledger.run(ledger.close)


if __name__ == "__main__":
    os.umask(0o077)
    try:
        asyncio.run(main())
    except BlockingIOError:
        raise SystemExit("Stop the client for this key first.") from None
    except Exception as exc:
        raise SystemExit(f"Backfill failed ({type(exc).__name__}). Check connectivity and retry.") from None
