"""Public mainnet data only. Neither endpoint accepts account or signing credentials."""

import asyncio
import json
import re
import time
import urllib.request
from decimal import Decimal
from websockets.asyncio.client import connect

from fund_config import NoRedirect, UA
from sparkling_terms import NETWORK

HOST = "stream.more.tech"
MAX_BYTES = 2**21
DECIMAL = re.compile(r"[0-9]{1,32}(?:\.[0-9]{1,32})?")


class NoRedirectSocket(connect):
    def process_redirect(self, exc):
        return exc


def enabled(mode):
    if mode not in ("auto", "direct"):
        raise ValueError("market_data must be auto or direct")
    return NETWORK == "mainnet" and mode == "auto"


def fresh(at, limit_ms):
    return type(at) is int and -2000 <= time.time() * 1000 - at <= limit_ms


def eth_market():
    if NETWORK != "mainnet":
        raise ValueError("Mainnet only")
    req = urllib.request.Request(f"https://{HOST}/v1/lighter/perps", headers=UA)
    with urllib.request.build_opener(NoRedirect).open(req, timeout=3) as response:
        data = json.loads(response.read(MAX_BYTES))
    if data["network"] != "mainnet" or not fresh(data["at"], 35000):
        raise ValueError("Invalid catalog")
    (market,) = [row["id"] for row in data["markets"] if row["symbol"] == "ETH"]
    if type(market) is not int or not 0 <= market < 10**9:
        raise ValueError("Invalid market")
    return market


def validate(data, market, previous):
    if (
        type(data["market"]) is not int
        or data["market"] != market
        or not fresh(data["at"], 5000)
        or type(data["snapshot"]) is not bool
        or type(data["nonce"]) is not int
        or data["nonce"] < 0
    ):
        raise ValueError("Invalid market frame")
    if not data["snapshot"] and (
        previous is None
        or type(data["begin_nonce"]) is not int
        or data["begin_nonce"] != previous
        or data["nonce"] < previous
    ):
        raise ValueError("Gap in market stream")
    for side in ("asks", "bids"):
        if not isinstance(data[side], list):
            raise ValueError("Invalid levels")
        for row in data[side]:
            if (
                not DECIMAL.fullmatch(row["price"])
                or not DECIMAL.fullmatch(row["size"])
                or Decimal(row["price"]) <= 0
            ):
                raise ValueError("Invalid level")


async def read_book(market, consume):
    if NETWORK != "mainnet" or type(market) is not int or not 0 <= market < 10**9:
        raise ValueError("Invalid public market")
    url = f"wss://{HOST}/v1/ws/book/lighter/{market}"
    async with NoRedirectSocket(
        url, open_timeout=3, close_timeout=0.25, max_size=MAX_BYTES
    ) as socket:
        previous = None
        while True:
            data = json.loads(
                await asyncio.wait_for(socket.recv(), 3 if previous is None else 5)
            )
            validate(data, market, previous)
            consume(data)
            previous = data["nonce"]
