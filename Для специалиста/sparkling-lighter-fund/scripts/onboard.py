"""Interactive Lighter Core onboarding for one fund account. Run via setup.sh."""

import asyncio
import getpass
import os
import re
import sys
import time
import urllib.error
import warnings

from fund_config import API, ENV, credentials, request, valid_until
from sparkling_terms import load

TERMS = load()
INTEGRATOR, INTEGRATOR_FEE = TERMS
PLUS_MAKER, PLUS_TAKER = 40, 100

get = request
saved = credentials
DAY_MS = 24 * 3600 * 1000
SLOTS = range(100, 250)  # Lighter's own apps hold 0-3, the Sparkling app 251-252
OURS = {
    "max_perps_taker_fee": INTEGRATOR_FEE,
    "max_perps_maker_fee": INTEGRATOR_FEE,
    "max_spot_taker_fee": 0,
    "max_spot_maker_fee": 0,
}


def approval(account, now_ms):
    """The ApproveIntegrator to send, or None when a live one already covers our fee."""
    live = next(
        (
            a
            for a in account.get("approved_integrators") or []
            if a.get("account_index") == INTEGRATOR and a.get("approval_expiry", 0) > now_ms
        ),
        {},
    )
    if (
        live.get("max_perps_taker_fee", 0) >= INTEGRATOR_FEE
        and live.get("max_perps_maker_fee", 0) >= INTEGRATOR_FEE
        and live.get("approval_expiry", 0) > now_ms + 14 * DAY_MS
    ):
        return None
    # An approval replaces the last one, so no limit and no expiry goes below the live one.
    kw = {k: max(v, live.get(k, 0)) for k, v in OURS.items()}
    kw["approval_expiry"] = max(now_ms + 365 * DAY_MS, live.get("approval_expiry", 0))
    return kw


def free_slot(keys):
    """The first key slot of ours that the `apikeys` answer shows empty."""
    if keys.get("code") == 21109:  # the account has no key at all
        used = set()
    elif keys.get("code") == 200 and isinstance(keys.get("api_keys"), list):
        used = {k["api_key_index"] for k in keys["api_keys"] if k.get("public_key", "").strip("0x")}
    else:
        sys.exit("Key slot list unavailable.")
    slot = next((s for s in SLOTS if s not in used), None)
    if slot is None:
        sys.exit("No free trading key slot.")
    return slot


def authed(path, auth, form=None, **params):
    try:
        return request(path, auth=auth, form=form, **params)
    except urllib.error.HTTPError as e:
        sys.exit(f"HTTP {e.code} on {path}. Check status before retrying.")


def account(index):
    r = get("/api/v1/account", by="index", value=index)
    if r.get("code") != 200 or not r.get("accounts") or int(r["accounts"][0]["index"]) != index:
        sys.exit("Account unavailable or mismatched. Setup stopped.")
    return r["accounts"][0]


def wait(what, done, seconds=60):
    end = time.time() + seconds
    while not done():
        if time.time() > end:
            sys.exit(
                f"{what} did not show on Lighter after {seconds} s. Check ./setup.sh --status before repeating setup."
            )
        time.sleep(3)


def tier_info(auth, index):
    info = authed("/api/v1/accountLimits", auth, account_index=index)
    if info.get("code") != 200 or not info.get("user_tier"):
        sys.exit("Could not verify the account tier. Run ./setup.sh --status.")
    return info


def is_plus(tier):
    return tier == "plus"


def show_tier(index, info):
    print(f"Lighter Core account {index} | tier {info.get('user_tier_name') or info['user_tier']}")
    maker, taker = (info.get(f"current_{side}_fee_tick") for side in ("maker", "taker"))
    if type(maker) is int and type(taker) is int:
        print(f"Lighter fees in bps: maker {maker / 100:g}, taker {taker / 100:g}")
        print(
            f"With Sparkling on attributed perps: maker {(maker + INTEGRATOR_FEE) / 100:g}, "
            f"taker {(taker + INTEGRATOR_FEE) / 100:g}"
        )

        if is_plus(info["user_tier"]) and (maker, taker) != (PLUS_MAKER, PLUS_TAKER):
            print("WARNING: Actual Plus rates differ from the example. Review before trading.")
    else:
        print("WARNING: Verify actual exchange rates before trading.")


def ensure_plus(client, index, slot, status_only=False):
    auth, err = client.create_auth_token_with_expiry(api_key_index=slot)
    if err or not auth:
        sys.exit("Could not authenticate with the saved trading key.")
    info = tier_info(auth, index)
    show_tier(index, info)
    tier = info["user_tier"]
    if status_only or is_plus(tier):
        return info
    downgrade = re.fullmatch(r"(?:advanced|premium)(?:_[0-9]+)?", str(tier)) is not None
    if tier not in ("standard", "std") and not downgrade:
        sys.exit("Unrecognized tier. No tier change requested.")

    print("Plus applies to the L1 address, including other keys and subaccounts.")
    print(f"Plus example with Sparkling: maker {(PLUS_MAKER + INTEGRATOR_FEE)/100:g} bps, "
          f"taker {(PLUS_TAKER + INTEGRATOR_FEE)/100:g} bps.")
    print("Plus has a 300 ms taker delay and 4,000 submission requests per minute.")
    if downgrade:
        print("Downgrade from Advanced: pause strategies and review open orders first.")
        print("Wait at least 24 hours since the last tier change. Plus supports up to 16 subaccounts.")
    else:
        print("Leaving Standard resets your L1 volume quota to 1,000.")
    if input(f"Enter account number {index} to switch to Plus, or press Enter to cancel: ").strip() != str(
        index
    ):
        sys.exit("No tier change requested.")

    reply = authed("/api/v1/changeAccountTier", auth, form={"account_index": index, "new_tier": "plus"})
    if reply.get("code") != 200:
        sys.exit(f"Plus not confirmed (code {reply.get('code')}). Run ./setup.sh --status.")

    # Never repeat the write. Only a fresh read confirming Plus counts.
    def confirmed():
        nonlocal info
        updated = tier_info(auth, index)
        if not is_plus(updated["user_tier"]):
            return False
        info = updated
        show_tier(index, updated)
        return True

    wait("Plus activation", confirmed)
    return info


def wallet():
    from eth_account import Account

    with warnings.catch_warnings():
        warnings.simplefilter("error", getpass.GetPassWarning)
        secret = getpass.getpass("Dedicated wallet private key (hidden, local only): ").strip()
    try:
        address = Account.from_key(secret).address
    except Exception:
        sys.exit("Invalid wallet key.")
    result = get("/api/v1/accountsByL1Address", l1_address=address)
    if result.get("code") != 200 or not result.get("sub_accounts"):
        sys.exit("No verified Lighter account. Check the wallet in app.lighter.xyz.")
    # Only the master account is supported by this kit.
    index = min(int(s["index"]) for s in result["sub_accounts"])
    return secret, index


async def register():
    import lighter

    if os.environ.get("SPARKLING_FUND_ENV"):
        sys.exit("The specified credentials file is missing. No key created.")
    secret, index = wallet()
    slot = free_slot(get("/api/v1/apikeys", account_index=index, api_key_index=255))
    print(f"Register a trading key for Lighter Core account {index}, slot {slot}.")
    if input("Type the account number to register the key: ").strip() != str(index):
        sys.exit("Cancelled before registration.")
    ENV.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if (
        ENV.parent.is_symlink()
        or ENV.parent.stat().st_mode & 0o077
        or ENV.parent.stat().st_uid != os.getuid()
    ):
        sys.exit("Use a private configuration directory owned by you with mode 700.")
    key, public, err = lighter.create_api_key()
    if err or not key or not public:
        sys.exit("Could not generate a key.")
    c = lighter.SignerClient(url=API, account_index=index, api_private_keys={slot: key})
    try:
        # Keep the new key recoverable if registration succeeds but the response is lost.
        with os.fdopen(os.open(ENV, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:
            f.write(
                f"LIGHTER_ACCOUNT_INDEX={index}\nLIGHTER_API_KEY_INDEX={slot}\nLIGHTER_API_PRIVATE_KEY={key}\n"
            )
        resp, err = await c.change_api_key(eth_private_key=secret, new_pubkey=public, api_key_index=slot)
        if err or not resp or resp.code != 200:
            sys.exit("Key registration not confirmed. Check this slot in Lighter before retrying.")
        wait("Key registration", lambda: c.check_client() is None)
    finally:
        await c.close()
    return (index, slot, key), secret


async def main(args=None):
    import lighter

    args = sys.argv[1:] if args is None else args
    if args not in ([], ["--status"], ["--plus"]):
        sys.exit("Run sh setup.sh [--status | --plus]")
    readonly = args == ["--status"]
    if not readonly and not sys.stdin.isatty():
        sys.exit("Run setup personally in an interactive terminal.")
    print(f"Lighter Core | Target Plus | Sparkling {INTEGRATOR} | perps maker/taker "
          f"+{INTEGRATOR_FEE/100:g} bp ({INTEGRATOR_FEE} ticks each).")
    have, secret = saved(), None
    if not have:
        if args:
            sys.exit("No saved trading key. Run sh setup.sh for initial setup.")
        have, secret = await register()
    index, slot, key = have
    c = lighter.SignerClient(url=API, account_index=index, api_private_keys={slot: key})
    try:
        if c.check_client():
            sys.exit("Trading key verification failed. Check this slot on Lighter.")
        now = int(time.time() * 1000)
        state = account(index)
        expires = valid_until(state, now, TERMS)
        if readonly:
            info = ensure_plus(c, index, slot, status_only=True)
            print(
                "Sparkling approval active."
                if expires
                else "Sparkling approval missing, expired or insufficient."
            )
            if not expires or not is_plus(info["user_tier"]):
                sys.exit("Not ready. Run sh setup.sh in your terminal.")
        else:
            kw = approval(state, now)
            if kw:
                if args:
                    sys.exit("Approval required or due for renewal. Run sh setup.sh.")
                print(
                    f"Account {index} | Sparkling {INTEGRATOR} | proposed approval limits in ticks and expiry in Unix ms"
                )
                print(kw)
                print(
                    "100 ticks = 1 bp. New approvals last 365 days. Higher existing limits are preserved."
                )
                if input("Type APPROVE to authorize these caps: ").strip() != "APPROVE":
                    sys.exit("Approval cancelled. Tier unchanged.")
                if not secret:
                    secret, matched = wallet()
                    if matched != index:
                        sys.exit("Wallet mismatch. No approval sent.")
                _, resp, err = await c.approve_integrator(
                    eth_private_key=secret, integrator_account_index=INTEGRATOR, **kw
                )
                if err or not resp or resp.code != 200:
                    sys.exit("Approval unconfirmed. Check status before retrying.")
                wait("Approval", lambda: approval(account(index), int(time.time() * 1000)) is None)
            secret = None
            info = ensure_plus(c, index, slot)
            if not is_plus(info["user_tier"]) or not valid_until(account(index), int(time.time() * 1000), TERMS):
                sys.exit("Setup incomplete. Recheck status.")
        print(f"Ready. Account {index} | Plus | Sparkling {INTEGRATOR} | maker/taker +{INTEGRATOR_FEE/100:g} bp.")
    finally:
        await c.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as exc:
        sys.exit(f"Setup stopped ({type(exc).__name__}). Check sh setup.sh --status before retrying.")
