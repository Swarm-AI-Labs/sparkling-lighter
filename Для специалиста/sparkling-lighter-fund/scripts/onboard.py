"""Interactive Lighter Core onboarding for one fund account. Run via setup.sh."""

import asyncio
from contextlib import contextmanager, closing
import fcntl
import logging
import os
import re
import sys
import time
import urllib.error
import key_limits
import owner_wallet

from fund_config import (
    API,
    ENV,
    credential_fields,
    credentials,
    credentials_from_fields,
    quota_count,
    request,
    valid_until,
)
from history import Ledger
from sparkling_terms import load, NETWORK, CHAIN_ID, PERPS_FEE_TICKS

TERMS = load()
INTEGRATOR, INTEGRATOR_FEE = TERMS.integrator_account_index, PERPS_FEE_TICKS


def get(path, **params):
    return authed(path, None, **params)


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
    # Preserve the live expiry. The owner chooses caps separately before signing.
    kw = {k: max(v, live.get(k, 0)) for k, v in OURS.items()}
    kw["approval_expiry"] = max(now_ms + 365 * DAY_MS, live.get("approval_expiry", 0))
    return kw


def choose_caps(proposed):
    if all(proposed[k] == v for k, v in OURS.items()):
        return proposed
    print("Current higher limits would be renewed:", proposed)
    print("STANDARD sets perps to 50/50 and spot to 0/0 ticks. This may affect other integrations.")
    answer = input("Type KEEP to retain the proposed caps or STANDARD to lower them: ").strip()
    if answer == "KEEP":
        return proposed
    if answer == "STANDARD":
        return {**proposed, **OURS}
    sys.exit("Approval cancelled. Limits unchanged.")


def used_slots(keys, account_index=None):
    if not isinstance(keys, dict):
        sys.exit("Key slot list unavailable.")
    if keys.get("code") == 21109 and not keys.get("api_keys"):
        return set()
    if keys.get("code") != 200 or not isinstance(keys.get("api_keys"), list):
        sys.exit("Key slot list unavailable.")
    seen, used = set(), set()
    for row in keys["api_keys"]:
        if not isinstance(row, dict):
            sys.exit("Invalid key record.")
        slot, public = row.get("api_key_index"), row.get("public_key")
        if (
            type(slot) is not int
            or not 0 <= slot <= 254
            or slot in seen
            or (account_index is not None and row.get("account_index") != account_index)
            or not isinstance(public, str)
            or not re.fullmatch(r"(?:0[xX])?(?:[a-fA-F0-9]{40}|[a-fA-F0-9]{66}|[a-fA-F0-9]{80})", public)
        ):
            sys.exit("Incomplete or conflicting key records. Registration stopped.")
        seen.add(slot)
        if int(public, 16) or row.get("transaction_time"):
            used.add(slot)
    return used


def free_slot(keys, account_index=None):
    used = used_slots(keys, account_index)
    slot = next((s for s in SLOTS if s not in used), None)
    if slot is None:
        sys.exit("No free trading key slot.")
    return slot


@contextmanager
def exclusive_slot(index, slot):
    """Use the same account/slot lock and pending journal as the trading client."""
    with closing(Ledger(index, None)) as ledger:
        with (ledger.folder / f"{index}-{slot}.lock").open("a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                sys.exit("Trading key in use. Stop the bot before setup.")
            accepted, floor = ledger.load_pending(slot)
            if ledger.outstanding():
                sys.exit("Unresolved trades. Reconcile this key before setup.")
            yield ledger, accepted, floor


def authed(path, auth, form=None, **params):
    try:
        reply = request(path, auth=auth, form=form, **params)
    except urllib.error.HTTPError as e:
        code = e.code
        e.close()
        if code not in (405, 429):
            sys.exit(f"HTTP {code} on {path}. Check status before retrying.")
    else:
        code = reply.get("code") if isinstance(reply, dict) else None
        if code not in (405, 429, 23000):
            return reply
    sys.exit(
        f"Lighter {code} on {path}. Possible shared IP or API limit. "
        "Pause requests from this IP for at least 60 seconds, respect longer Retry-After, "
        "then run sh scripts/setup.sh --status. Do not resubmit automatically."
    )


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


def fee_eligible(tier):
    # accountLimits renamed premium to advanced. Unknown types fail closed.
    return isinstance(tier, str) and re.fullmatch(r"plus|(?:advanced|premium)(?:_[0-9]+)?", tier) is not None


def show_tier(index, info):
    print(f"Lighter Core account {index} | tier {info.get('user_tier_name') or info['user_tier']}")
    quota = quota_count(info.get("volume_quota_remaining"))
    if quota is not None:
        print(f"Lighter volume quota remaining: {quota}")
    maker, taker = (info.get(f"current_{side}_fee_tick") for side in ("maker", "taker"))
    if type(maker) is int and type(taker) is int:
        print(f"Lighter fees in bps: maker {maker / 100:g}, taker {taker / 100:g}")
        print(
            f"With Sparkling on attributed perps: maker {(maker + INTEGRATOR_FEE) / 100:g}, "
            f"taker {(taker + INTEGRATOR_FEE) / 100:g}"
        )

    else:
        print("WARNING: Verify actual exchange rates before trading.")


def check_tier(client, index, slot):
    auth, err = client.create_auth_token_with_expiry(api_key_index=slot)
    if err or not auth:
        sys.exit("Could not authenticate with the saved trading key.")
    info = tier_info(auth, index)
    show_tier(index, info)
    if not fee_eligible(info["user_tier"]):
        sys.exit("Partner fees require an eligible client tier (Plus or Advanced). No tier change requested.")
    return info


def check_fee_limits():
    config = get("/api/v1/systemConfig")
    for side in ("maker", "taker"):
        maximum = config.get(f"max_integrator_perps_{side}_fee")
        if config.get("code") != 200 or type(maximum) is not int:
            sys.exit("Не удалось проверить максимальную комиссию. Регистрация остановлена.")
        if maximum < INTEGRATOR_FEE:
            sys.exit(f"{NETWORK}: максимум {side} {maximum} тиков, требуется {INTEGRATOR_FEE}. "
                     "Проверьте публичный поток через --prepare. Тариф и ключи не изменены.")


def wallet():
    from eth_utils import to_checksum_address

    address = input("Публичный адрес кошелька L1 (0x…40 символов). Не вводите приватный ключ: ").strip()
    if not re.fullmatch(r"0x[0-9a-fA-F]{40}", address):
        sys.exit("Укажите только публичный адрес кошелька.")
    address = to_checksum_address(address)
    result = get("/api/v1/accountsByL1Address", l1_address=address)
    if result.get("code") != 200 or not result.get("sub_accounts"):
        sys.exit("No verified Lighter account. Check the wallet on the selected network.")
    # Only the master account is supported by this kit.
    index = min(int(s["index"]) for s in result["sub_accounts"])
    return address, index


def available_keys(index):
    return get("/api/v1/apikeys", account_index=index, api_key_index=255)


def confirm_empty_slot(index, slot):
    if slot not in SLOTS or slot in used_slots(available_keys(index), index):
        sys.exit("Key slot unavailable. No key replaced.")


def save_pair(index, slot, key, public, path=None):
    path = path or ENV
    ENV.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if (
        ENV.parent.is_symlink()
        or ENV.parent.stat().st_mode & 0o077
        or ENV.parent.stat().st_uid != os.getuid()
    ):
        sys.exit("Use a private configuration directory owned by you with mode 700.")
    # Keep both halves of this generated pair so an interrupted registration
    # can be resumed without generating another key or replacing another slot.
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:
        f.write(
            f"LIGHTER_NETWORK={NETWORK}\nLIGHTER_ACCOUNT_INDEX={index}\nLIGHTER_API_KEY_INDEX={slot}\n"
            f"LIGHTER_API_PRIVATE_KEY={key}\nLIGHTER_API_PUBLIC_KEY={public}\n"
        )
        f.flush()
        os.fsync(f.fileno())


def saved_public(have, path=None):
    fields = credential_fields(path or ENV)
    if not fields or not fields.get("LIGHTER_API_PUBLIC_KEY") or credentials_from_fields(fields) != have:
        sys.exit("No matching registration pair. Verify the key and slot with Lighter.")
    return fields["LIGHTER_API_PUBLIC_KEY"]


async def register(have=None, *, path=None, replacing=None, limits=None):
    """`replacing` is the account of a key being rotated: its successor goes to `path`."""
    import lighter

    if os.environ.get("SPARKLING_FUND_ENV") and not path:
        sys.exit("External credentials missing or unverified. No key created.")
    if have:
        index, slot, key = have
        public = saved_public(have, path)
        if key_limits.is_schnorr(public.removeprefix("0x")):
            sys.exit("Сохранён незарегистрированный ключ Schnorr. Уберите его файл и создайте ключ заново.")
        confirm_empty_slot(index, slot)
        print(f"Resume registration of the saved key for Lighter Core account {index}, slot {slot}.")
    else:
        owner, index = wallet()
        if replacing is not None and index != replacing:
            sys.exit("Кошелёк другого счёта. Ключ не создан.")
        slot = free_slot(available_keys(index), index)
        print(f"Register a trading key for Lighter Core account {index}, slot {slot}.")
        print("Сначала подпишите ограничения для нового публичного ключа, затем его регистрацию.")
    if input("Type the account number to register the key: ").strip() != str(index):
        sys.exit("Cancelled before registration.")
    if have:
        owner, matched = wallet()
        if matched != index:
            sys.exit("Wallet mismatch. Registration stopped.")
    if approval(account(index), int(time.time() * 1000)):
        sys.exit(APPROVE_GUIDE)
    with exclusive_slot(index, slot) as (_, accepted, floor):
        if accepted or floor:
            sys.exit("Slot has trading history. Verify it manually before registration.")
        if not have:
            key, public, err = lighter.create_api_key()
            if err or not key or not public:
                sys.exit("Could not generate a key.")
        c = lighter.SignerClient(
            url=API,
            chain_id=CHAIN_ID,
            account_index=index,
            api_private_keys={slot: key},
        )
        try:
            # The slot may have changed while waiting for owner confirmation.
            confirm_empty_slot(index, slot)
            if not have:
                save_pair(index, slot, key, public, path)
            elif saved_public(have, path) != public:
                sys.exit("Saved credentials changed during setup.")
            expected = key_limits.preauthorize(
                authed, index, slot, public, owner, owner_wallet.sign, lambda: confirm_empty_slot(index, slot),
                limits,
            )
            resp, err = await owner_wallet.change_api_key(
                c, owner=owner, new_pubkey=public, api_key_index=slot,
                before_send=lambda: confirm_empty_slot(index, slot),
            )
            if err or not resp or resp.code != 200:
                sys.exit("Key registration not confirmed. Check this slot in Lighter before retrying.")
            wait("Key registration", lambda: c.check_client() is None)
            key_limits.confirm(c, authed, index, slot, *expected)
        finally:
            await c.close()
    return (index, slot, key), owner


def confirm_approval(client, index, slot, nonce, digest):
    auth, err = client.create_auth_token_with_expiry(api_key_index=slot)
    if err or not auth:
        sys.exit("Could not verify the submitted approval. Reconcile this key.")

    def executed():
        tx = authed("/api/v1/tx", auth, by="hash", value=digest)
        expected = {"account_index": index, "api_key_index": slot, "nonce": nonce}
        if (
            tx.get("code") != 200
            or tx.get("hash") != digest
            or any(type(tx.get(k)) is not int or tx[k] != v for k, v in expected.items())
            or type(tx.get("status")) is not int
            or tx["status"] not in (1, 2)
        ):
            sys.exit("Approval failed or receipt mismatched. Reconcile this key.")
        return tx["status"] == 2

    def advanced():
        reply = authed("/api/v1/nextNonce", auth, account_index=index, api_key_index=slot)
        if reply.get("code") != 200 or type(reply.get("nonce")) is not int:
            sys.exit("Approval nonce unverified. Reconcile this key.")
        return reply["nonce"] > nonce

    wait("Approval execution", executed)
    wait("Approval nonce", advanced)
    wait("Approval", lambda: approval(account(index), int(time.time() * 1000)) is None)


APPROVE_GUIDE = (
    "Сначала подтвердите комиссию отдельным действующим ключом владельца на этом счёте. "
    "SPARKLING_FUND_ENV=/полный/путь/owner.env sh scripts/setup.sh --approve. "
    "Не снимайте ограничения торгового ключа."
)


def check_policy(client, index, slot, *, owner=None, readonly=False, edit=False):
    with exclusive_slot(index, slot) as (ledger, _, _):
        public, limits = key_limits.configure(
            client, authed, index, slot, wallet, owner_wallet.sign, owner=owner, readonly=readonly, edit=edit
        )
        if key_limits.is_schnorr(public):
            print("ВНИМАНИЕ: ключ Schnorr. Lighter отключает их 15.01.2027. Замените его: sh scripts/setup.sh --rotate")
        try:
            key_limits.check_pin(ledger.folder, index, slot, public, limits, enroll=not readonly)
        except ValueError as exc:
            sys.exit(str(exc))


def check_approval_key(client, index, slot):
    _, limits = key_limits.read(client, authed, index, slot)
    if limits["market_ids"] or limits["series"]:
        sys.exit(APPROVE_GUIDE)


def same_limits(limits):
    """The old key's limits for its successor, if they are complete and the owner keeps them."""
    try:
        limits = key_limits.validated(limits)
    except ValueError:
        return None
    key_limits.show(limits)
    answer = input("SAME переносит эти ограничения на новый ключ, LIMIT задаёт другие: ").strip()
    if answer not in ("SAME", "LIMIT"):
        sys.exit("Замена отменена. Старый ключ не изменён.")
    return limits if answer == "SAME" else None


async def rotate(client, index, slot):
    """Register an ECDSA key in a free slot. The old key and its file stay as they are."""
    import lighter

    public, limits = key_limits.read(client, authed, index, slot)
    if not key_limits.is_schnorr(public):
        print("Ключ уже ECDSA. Замена не нужна.")
        return
    path = ENV.with_name(ENV.stem + "-ecdsa.env")
    have, owner = credentials(path), None
    if have and have[0] != index:
        sys.exit("В файле нового ключа другой счёт. Замена остановлена.")
    new = None
    try:
        if have:
            new = lighter.SignerClient(url=API, chain_id=CHAIN_ID, account_index=index, api_private_keys={have[1]: have[2]})
        if not have or new.check_client():
            have, owner = await register(have, path=path, replacing=index, limits=same_limits(limits))
        if new is None:
            new = lighter.SignerClient(url=API, chain_id=CHAIN_ID, account_index=index, api_private_keys={have[1]: have[2]})
        if new.check_client():
            sys.exit("Новый ключ не подтверждён. Сверьте слот на Lighter.")
        check_policy(new, index, have[1], owner=owner)
    finally:
        if new:
            await new.close()
    print(f"Новый ключ ECDSA: слот {have[1]}, файл {path}")
    print("1. Остановите бота и сверьте незавершённые команды старым ключом.")
    print(f"2. Задайте боту SPARKLING_FUND_ENV={path} и запустите его. Каталог состояния не меняйте.")
    print(f"3. Проверьте заявки и отзовите старый ключ в слоте {slot} на Lighter. Отзыв не снимает открытые заявки.")


async def main(args=None):
    import lighter

    args = sys.argv[1:] if args is None else args
    if args not in ([], ["--status"], ["--restrict"], ["--approve"], ["--rotate"]):
        sys.exit("Run sh setup.sh [--status | --restrict | --approve | --rotate]")
    readonly = args == ["--status"]
    approving = args == ["--approve"]
    if approving and not os.environ.get("SPARKLING_FUND_ENV"):
        sys.exit(APPROVE_GUIDE)
    if not readonly and not sys.stdin.isatty():
        sys.exit("Run setup personally in an interactive terminal.")
    print(
        f"Lighter Core | {NETWORK} | Sparkling {INTEGRATOR} | perps maker/taker "
        f"+{INTEGRATOR_FEE / 100:g} bp ({INTEGRATOR_FEE} ticks each)."
    )
    if not args or approving:
        check_fee_limits()
    have, owner = saved(), None
    if not have:
        if args:
            sys.exit("No saved trading key. Run sh setup.sh for initial setup.")
        have, owner = await register()
    index, slot, key = have
    c = lighter.SignerClient(url=API, chain_id=CHAIN_ID, account_index=index, api_private_keys={slot: key})
    try:
        if c.check_client():
            if args or owner:
                sys.exit("Trading key verification failed. Check this slot on Lighter.")
            have, owner = await register(have)
            if c.check_client():
                sys.exit("Saved trading key still unverified. Check this slot on Lighter.")
        if args == ["--rotate"]:
            await rotate(c, index, slot)
            return
        if args == ["--restrict"]:
            check_policy(c, index, slot, edit=True)
            return
        now = int(time.time() * 1000)
        check_tier(c, index, slot)
        if readonly:
            check_policy(c, index, slot, readonly=True)
        state = account(index)
        expires = valid_until(state, now, TERMS)
        if expires and expires <= now + 14 * DAY_MS:
            print(
                "WARNING: approval expires within 14 days at",
                time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(expires / 1000)),
            )
        if readonly:
            print(
                "Sparkling approval active."
                if expires
                else "Sparkling approval missing, expired or insufficient."
            )
            if not expires:
                sys.exit("Not ready. Run sh setup.sh in your terminal.")
        else:
            proposed = approval(state, now)
            if proposed:
                if not approving:
                    sys.exit(APPROVE_GUIDE)
                check_approval_key(c, index, slot)
                kw = choose_caps(proposed)
                print(
                    f"Account {index} | Sparkling {INTEGRATOR} | proposed approval limits in ticks and expiry in Unix ms"
                )
                print(kw)
                print(
                    "100 ticks = 1 bp. New approvals last 365 days. Check the selected limits before signing."
                )
                if input("Type APPROVE to authorize these caps: ").strip() != "APPROVE":
                    sys.exit("Approval cancelled. Tier unchanged.")
                if not owner:
                    owner, matched = wallet()
                    if matched != index:
                        sys.exit("Wallet mismatch. No approval sent.")
                with exclusive_slot(index, slot) as (ledger, accepted, floor):
                    if c.check_client():
                        sys.exit("Trading key changed during setup.")
                    actual_slot, nonce = await c.nonce_manager.async_next_nonce(slot)
                    if (
                        actual_slot != slot
                        or type(nonce) is not int
                        or nonce < floor
                        or any(n >= nonce for n in accepted.values())
                    ):
                        sys.exit("Unreconciled trading nonce. Verify this key before setup.")
                    # Compare using the original timestamp so a longer user prompt
                    # does not change the proposed one-year expiry.
                    if approval(account(index), now) != proposed:
                        sys.exit("Approval terms changed during setup. Review the current limits again.")
                    kind, payload, digest, err = owner_wallet.sign_approve_integrator(
                        c, owner=owner,
                        integrator_account_index=INTEGRATOR,
                        nonce=nonce,
                        api_key_index=slot,
                        **kw,
                    )
                    if err or not digest or not payload:
                        sys.exit("Could not sign approval.")
                    if approval(account(index), now) != proposed:
                        sys.exit("Approval terms changed during wallet signing. Review limits again.")
                    # Hold the same durable barrier as a trading request if
                    # the owner closes the terminal or the reply is lost.
                    ledger.mark([digest], slot, [nonce])
                    resp = await c.send_tx(tx_type=kind, tx_info=payload)
                    if not resp or resp.code != 200 or resp.tx_hash != digest:
                        sys.exit("Approval unconfirmed. Reconcile this key before retrying.")
                    confirm_approval(c, index, slot, nonce, digest)
                    ledger.settle(slot, {}, nonce + 1)
                    ledger.resolve([digest])
            if not valid_until(account(index), int(time.time() * 1000), TERMS):
                sys.exit("Setup incomplete. Recheck status.")
        if approving:
            print("Разрешение подтверждено. Ключ владельца не подключён к боту.")
            return
        if not readonly:
            check_policy(c, index, slot, owner=owner)
        print(
            f"Ready. Account {index} | {NETWORK} | Sparkling {INTEGRATOR} | maker/taker +{INTEGRATOR_FEE / 100:g} bp."
        )
    finally:
        await c.close()


if __name__ == "__main__":
    logging.disable(logging.DEBUG)  # SDK may log signed onboarding payloads.
    try:
        asyncio.run(main())
    except Exception as exc:
        sys.exit(f"Setup stopped ({type(exc).__name__}). Check sh setup.sh --status before retrying.")
