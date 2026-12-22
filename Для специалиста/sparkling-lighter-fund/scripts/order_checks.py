"""Validate original Python values before the SDK converts them to native integers."""

from dataclasses import dataclass, asdict
from functools import wraps
from inspect import signature
import time

from lighter.signer_client import CreateOrderTxReq, process_api_key_and_nonce

U32 = (1 << 32) - 1
U48 = (1 << 48) - 1
I64 = (1 << 63) - 1
ORDER_INDEX = (1 << 60) - 1
DEFAULT_EXPIRY_MS = 28 * 86400000


def integer(name, value, low, high):
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"{name} must be an integer in [{low}, {high}]")
    return value


def bit(name, value):
    if type(value) not in (int, bool) or value not in (0, 1):
        raise ValueError(f"{name} must be 0 or 1")
    return int(value)


def market(value):
    if integer("market_index", value, 0, U48) == 255:
        raise ValueError("Reserved market index")
    return value


@dataclass(frozen=True)
class GroupOrder:
    market_index: int
    client_order_index: int
    base_amount: int
    price: int
    is_ask: bool
    order_type: int
    time_in_force: int
    reduce_only: bool = False
    trigger_price: int = 0
    order_expiry: int = -1


def price_fields(params):
    return dict(
        Price=integer("price", params["price"], 1, U32),
        TriggerPrice=integer("trigger_price", params["trigger_price"], 0, U32),
    )


def order_fields(params):
    reduce = bit("reduce_only", params["reduce_only"])
    return dict(
        MarketIndex=market(params["market_index"]),
        ClientOrderIndex=integer("client_order_index", params["client_order_index"], 0, U48),
        BaseAmount=integer("base_amount", params["base_amount"], 0 if reduce else 1, U48),
        IsAsk=bit("is_ask", params["is_ask"]),
        Type=integer("order_type", params["order_type"], 0, 6),
        TimeInForce=integer("time_in_force", params["time_in_force"], 0, 2),
        ReduceOnly=reduce,
        **price_fields(params),
        OrderExpiry=integer("order_expiry", params["order_expiry"], -1, I64),
    )


def group_fields(orders):
    if type(orders) not in (tuple, list) or not 1 <= len(orders) <= 3:
        raise ValueError("Expected params group of one to three orders")
    if any(type(o) is not GroupOrder for o in orders):
        raise ValueError("Pass GroupOrder values before ctypes conversion")
    rows = [order_fields(asdict(o)) for o in orders]
    # Resolve the SDK default once. Per-leg clock reads may straddle a
    # millisecond boundary and produce different expiries in the same group.
    expiry = int(time.time() * 1000) + DEFAULT_EXPIRY_MS
    for row in rows:
        if row["OrderExpiry"] == -1:
            row["OrderExpiry"] = expiry
    return rows


def signing_request(method, args, kwargs, slot):
    bound = signature(method).bind(*args, **kwargs)
    bound.apply_defaults()
    params = bound.arguments
    integer("api_key_index", params["api_key_index"], slot, slot)
    integer("skip_nonce", params["skip_nonce"], 0, 0)
    expected = {"Nonce": integer("nonce", params["nonce"], 0, I64)}
    for field in ("self_trade_behavior_mode", "self_trade_equality_mode"):
        if field in params:
            integer(field, params[field], 0, 255)
    if "orders" in params:
        expected["GroupingType"] = integer("grouping_type", params["grouping_type"], 1, 3)
        rows = expected["Orders"] = group_fields(params["orders"])
        params["orders"] = [CreateOrderTxReq(**row) for row in rows]
        markets = [r["MarketIndex"] for r in rows]
    elif "client_order_index" in params:
        expected.update(order_fields(params))
        markets = [params["market_index"]]
    elif "order_index" in params:
        expected.update(
            MarketIndex=market(params["market_index"]),
            Index=integer("order_index", params["order_index"], 1, ORDER_INDEX),
        )
        markets = [params["market_index"]]
        if "price" in params:
            expected.update(
                BaseAmount=integer("base_amount", params["base_amount"], 0, U48),
                **price_fields(params),
            )
            integer("order_version", params["order_version"], 0, I64)
    else:
        expected.update(
            TimeInForce=integer("time_in_force", params["time_in_force"], 0, 2),
            Time=integer("timestamp_ms", params["timestamp_ms"], 0, U48),
        )
        integer("cancel_all_market_index", params["cancel_all_market_index"], 0, U48)
        markets = []
    return params, expected, markets


def check_payload(actual, expected, started):
    if type(actual) is not dict:
        raise ValueError("Invalid signed order")
    for field, value in expected.items():
        got = actual.get(field)
        if field == "Orders":
            if type(got) is not list or len(got) != len(value):
                raise ValueError("Signed order count changed")
            for item, original in zip(got, value):
                check_payload(item, original, started)
        elif field == "OrderExpiry" and value == -1:
            # SDK resolves the default into an absolute expiry during signing.
            duration = DEFAULT_EXPIRY_MS
            integer(field, got, started + duration - 1000, int(time.time() * 1000) + duration + 1000)
        elif type(got) is not int or got != value:
            raise ValueError(f"Signed {field} differs from request")


def trading_method(sdk_method, model=None):
    """Use the SDK's nonce decorator and return types, without its raw TxInfo logs."""
    sign_name = "sign_" + sdk_method.__name__

    @process_api_key_and_nonce
    @wraps(sdk_method)
    async def execute(self, **params):
        kind, payload, _, error = getattr(self, sign_name)(**params)
        if error is not None:
            return None, None, error
        # Decode before sending so invalid local payloads can never look like a network failure.
        try:
            tx = model.from_json(payload) if model else payload
        except Exception:
            self._signed.pop((kind, payload), None)
            raise ValueError("Invalid SDK order response") from None
        response = await self.send_tx(tx_type=kind, tx_info=payload)
        return tx, response, None

    # The SDK recognizes its sentinels by equality. Validate before it can
    # substitute integer defaults for invalid inputs like 255.0 or -1.0.
    call_signature = signature(sdk_method)

    @wraps(sdk_method)
    async def checked(self, *args, **kwargs):
        supplied = call_signature.bind(self, *args, **kwargs).arguments
        integer("api_key_index", supplied.get("api_key_index", 255), 0, 255)
        integer("nonce", supplied.get("nonce", -1), -1, I64)
        return await execute(self, *args, **kwargs)

    return checked
