"""Read-only public WS test. No key, account details or REST requests."""

import asyncio
import sys
import tempfile
from feed import Stream
from history import Ledger


async def watch(account, market):
    with tempfile.TemporaryDirectory() as root:
        ledger = Ledger(account, root)
        stream = Stream(account, ledger, [market], history=False)
        try:
            await stream.start(25)
            snapshot = stream.snapshot()
            print("Public snapshots ready:", len(stream.channels))
            initial = stream.books[market].nonce

            async def tick():
                revision = snapshot["revision"]
                while stream.books[market].nonce == initial:
                    revision = await stream.changed(revision)

            await asyncio.wait_for(tick(), 20)
            book = await stream.order_book_orders(market, 1)
            if not (book.bids and book.asks):
                raise RuntimeError("Empty depth")
            print("WS book updated. No order sent.")
        finally:
            await stream.close()
            ledger.db.close()


if __name__ == "__main__":
    if len(sys.argv) != 3 or not all(i.isdecimal() for i in sys.argv[1:]):
        sys.exit("Usage: python watch.py ACCOUNT_INDEX MARKET_ID")
    asyncio.run(watch(*map(int, sys.argv[1:])))
