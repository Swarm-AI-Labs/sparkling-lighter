"""Read-only public WS test. No credentials. Only the optional market discovery uses REST."""

import asyncio
import sys
import market_data
import tempfile
from feed import Stream
from history import Ledger
from fund_config import request


def public_market(mode="auto"):
    if market_data.enabled(mode):
        try:
            return market_data.eth_market()
        except Exception:
            pass
    reply = request("/api/v1/orderBooks")
    if reply.get("code") != 200:
        raise RuntimeError("Market discovery unavailable")
    return next(
        int(row["market_id"])
        for row in reply["order_books"]
        if row.get("market_type") == "perp" and row.get("status") == "active" and row.get("symbol") == "ETH"
    )


async def watch(account, market=None):
    if market is None:
        market = await asyncio.to_thread(public_market)
    print("Public market", market)
    with tempfile.TemporaryDirectory() as root:
        ledger = await asyncio.to_thread(Ledger, account, root)
        stream = Stream(account, ledger, [market], history=False, builder=True)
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
            print("Book source:", stream.book_sources[market])
            print("WS book updated. No order sent.")
        finally:
            await stream.close()
            await ledger.run(ledger.close)


if __name__ == "__main__":
    if len(sys.argv) not in (2, 3) or not all(i.isdecimal() for i in sys.argv[1:]):
        sys.exit("Usage: python watch.py ACCOUNT_INDEX [MARKET_ID]")
    asyncio.run(watch(*map(int, sys.argv[1:])))
