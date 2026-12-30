"""Lighter's owner-authorized per-key restrictions, independent of order signing."""

import hashlib
import os
import tempfile
import ipaddress
import json
import re
import time

from sparkling_terms import CHAIN_ID

# Lighter deprecates Schnorr keys on 2027-01-15. It does not say what happens to them then,
# so this client opens no orders with one from 00:00 UTC. Cancels are left to the exchange.
SCHNORR_END = 1799971200


def is_schnorr(public):
    """40-byte Schnorr key. An ECDSA key is shown by Lighter as a 20-byte address."""
    return len(public) == 80


def registered_as(public):
    """What Lighter returns in place of a compressed ECDSA public key once it is registered."""
    from eth_keys.datatypes import PublicKey
    from eth_utils import keccak

    point = PublicKey.from_compressed_bytes(bytes.fromhex(public)).to_bytes()
    return keccak(b"LIGHTER_L2_ECDSA_V1" + point)[12:].hex()


def read(client, request, index, slot):
    auth, err = client.create_auth_token_with_expiry(api_key_index=slot)
    if err or not auth:
        raise SystemExit("Не удалось проверить права ключа.")
    result = request("/api/v1/apikeys", auth, account_index=index, api_key_index=slot)
    try:
        return parse(result, index, slot)
    except ValueError as exc:
        raise SystemExit(str(exc)) from None


def parse(result, index, slot):
    if not isinstance(result, dict):
        raise ValueError("Invalid key metadata")
    rows = result.get("api_keys")
    if result.get("code") != 200 or not isinstance(rows, list) or len(rows) != 1:
        raise ValueError("Права ключа не подтверждены. Проверьте сеть и адрес сервера.")
    key = rows[0]
    if not isinstance(key, dict):
        raise ValueError("Invalid key record")
    public = str(key.get("public_key", "")).lower().removeprefix("0x")
    limits = key.get("restrictions")
    if (type(key.get("account_index")) is not int or type(key.get("api_key_index")) is not int
            or key.get("account_index") != index or key.get("api_key_index") != slot
            or not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{80}", public) or not int(public, 16)
            or key.get("key_type", 0 if is_schnorr(public) else 1) != (0 if is_schnorr(public) else 1)
            or not isinstance(limits, dict) or type(limits.get("valid_until")) is not int
            or any(not isinstance(limits.get(k), list) for k in ("market_ids", "series", "allowed_ips"))):
        raise ValueError("Lighter не подтвердил ключ и ограничения. Проверьте права на бирже.")
    return public, limits


def show(limits):
    markets = limits["market_ids"]
    ips = limits["allowed_ips"]
    expiry = limits["valid_until"]
    print("Текущие рынки:", markets, "Серии:", limits["series"], "IP:", ips or "любые")
    print("Срок ключа:", time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(expiry)) if expiry else "бессрочный")
    if not markets and not limits["series"]:
        print("Внимание! Биржа разрешает этому ключу вывод на L1 и переводы между счетами владельца.")
    if not ips or not expiry or not markets:
        print("Настройте рынки, IP и срок для каждого ключа, включая резервный: sh scripts/setup.sh --restrict")


def policy(markets, ips, days, now):
    ids = [s.strip() for s in markets.split(",")]
    addresses = [s.strip() for s in ips.split(",")]
    if (not 1 <= len(ids) <= 16 or not 1 <= len(addresses) <= 16
            or not all(re.fullmatch(r"[0-9]{1,9}", s) for s in ids)
            or not re.fullmatch(r"[0-9]{1,3}", days) or not 1 <= int(days) <= 180):
        raise ValueError("Нужны 1–16 ID рынков, 1–16 IP и срок от 1 до 180 дней.")
    ids = list(map(int, ids))
    if any("%" in s for s in addresses):
        raise ValueError("Укажите отдельные адреса IPv4 или IPv6.")
    addresses = [str(ipaddress.ip_address(s)) for s in addresses]
    if len(set(ids)) != len(ids) or len(set(addresses)) != len(addresses):
        raise ValueError("Удалите повторяющиеся адреса и рынки.")
    return dict(market_ids=ids, allowed_ips=addresses, series=[], valid_until=now + int(days) * 86400)


def signed_form(index, slot, public, limits, timestamp, owner, sign):
    form = dict(account_index=index, api_key_index=slot, public_key=public, timestamp=timestamp,
                valid_until=limits["valid_until"])
    for field in ("market_ids", "series", "allowed_ips"):
        form[field] = json.dumps(limits[field], separators=(",", ":"))
    message = (
        "Set API Key Restrictions\n\n"
        f"account index: 0x{index:016x}\napi key index: 0x{slot:016x}\npubkey: 0x{public}\n"
        f"market ids: {form['market_ids']}\nseries: {form['series']}\nallowed ips: {form['allowed_ips']}\n"
        f"valid until: 0x{limits['valid_until']:016x}\ntimestamp: 0x{timestamp:016x}\nchainId: 0x{CHAIN_ID:016x}\n"
        "Only sign this message for a trusted client!"
    )
    form["signature"] = sign(owner, message)
    return form


def same_policy(current, expected):
    return (sorted(current["market_ids"]) == sorted(expected["market_ids"])
            and current["series"] == expected["series"]
            and current["valid_until"] == expected["valid_until"]
            and sorted(str(ipaddress.ip_address(ip)) for ip in current["allowed_ips"])
            == sorted(expected["allowed_ips"]))


def validated(limits):
    ids, ips, end = limits["market_ids"], limits["allowed_ips"], limits["valid_until"]
    if (limits["series"] or not 1 <= len(ids) <= 16 or not 1 <= len(ips) <= 16
            or not all(type(m) is int and 0 <= m < 10**9 for m in ids)
            or not all(isinstance(ip, str) and "%" not in ip for ip in ips)
            or not time.time() < end <= time.time() + 180 * 86400 + 60):
        raise ValueError("Защита ключа неполная. Проверьте ограничения перед запуском.")
    normalized = sorted(str(ipaddress.ip_address(ip)) for ip in ips)
    if len(set(normalized)) != len(ips) or len(set(ids)) != len(ids):
        raise ValueError("Duplicate key restrictions")
    return dict(market_ids=sorted(ids), allowed_ips=normalized, valid_until=end, series=[])


def fingerprint(index, slot, public, limits):
    data = [CHAIN_ID, index, slot, public, validated(limits)]
    return hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()


def check_pin(folder, index, slot, public, limits, *, enroll=False):
    """The owner confirms the exact exchange policy once per slot and network."""
    path = folder / f"policy-{index}-{slot}.sha256"
    digest = fingerprint(index, slot, public, limits)
    if path.is_symlink():
        raise ValueError("Invalid policy path")
    if path.exists() and path.read_text().strip() == digest:
        return
    if not enroll:
        raise ValueError("Политика ключа не подтверждена. Сверьте права через sh scripts/setup.sh.")
    print(f"Сеть {CHAIN_ID}, счёт {index}, слот {slot}, публичный ключ {public}")
    show(limits)
    if input("Сверьте права с политикой фонда. Для сохранения введите CONFIRM: ").strip() != "CONFIRM":
        raise SystemExit("Права не подтверждены.")
    with tempfile.NamedTemporaryFile(mode="w", dir=folder, delete=False) as tmp:
        tmp.write(digest + "\n")
        tmp.flush()
        os.fsync(tmp.fileno())
    os.replace(tmp.name, path)


def prompt_policy(index, slot):
    print("Список рынков запрещает вывод, переводы, отмену по всем рынкам и отложенную массовую отмену.")
    print("Новые ограничения заменят прежние. Истечение срока не отменяет открытые заявки.")
    print("Укажите внешние IP бота и машины настройки. Другие адреса потеряют доступ, включая отмены.")
    answer = input("Введите LIMIT для настройки или оставьте поле пустым для выхода: ").strip()
    if answer != "LIMIT":
        raise SystemExit("Права не изменены. Проверьте доступ ключа до запуска стратегии.")
    try:
        limits = policy(input("ID рынков через запятую: "), input("Внешние IP через запятую: "),
                        input("Срок в днях (1–180): ").strip(), int(time.time()))
    except ValueError as e:
        raise SystemExit(f"Ограничения не отправлены. {e}") from None
    print(f"Счёт {index}, слот {slot}. Новые права:")
    show(limits)
    if input("Введите номер слота для подтверждения: ").strip() != str(slot):
        raise SystemExit("Изменения отменены.")
    return limits


def post(request, form):
    result = request("/api/v1/setApiKeyRestrictions", None, form=form)
    if result.get("code") != 200:
        raise SystemExit("Изменение прав не подтверждено. Проверьте статус перед повтором.")


def preauthorize(request, index, slot, public, owner, sign, check_empty, limits=None):
    public = public.lower().removeprefix("0x")
    if not re.fullmatch(r"0[23][a-f0-9]{64}", public):
        raise SystemExit("Нужен публичный ключ ECDSA.")
    registered = registered_as(public)
    limits = limits or prompt_policy(index, slot)
    form = signed_form(index, slot, public, limits, int(time.time()), owner, sign)
    check_empty()
    post(request, form)
    return registered, limits


def confirm(client, request, index, slot, public, limits):
    for _ in range(5):
        time.sleep(1)
        actual, applied = read(client, request, index, slot)
        if actual != public:
            break
        if same_policy(applied, limits):
            print("Биржа подтвердила ограничения ключа.")
            return actual, applied
    raise SystemExit("Настройки не подтверждены. Сверьте права ключа с Lighter перед запуском.")


def configure(client, request, index, slot, wallet, sign, *, owner=None, readonly=False, edit=False):
    public, original = read(client, request, index, slot)
    show(original)
    if original["series"]:
        raise SystemExit("У ключа есть ограничения по сериям. Измените их отдельно в Lighter.")
    if not edit:
        try:
            validated(original)
        except ValueError as exc:
            if readonly:
                raise SystemExit(str(exc)) from None
        else:
            return public, original
    limits = prompt_policy(index, slot)
    if not owner:
        owner, matched = wallet()
        if matched != index:
            raise SystemExit("Кошелёк другого счёта. Изменения не отправлены.")
    form = signed_form(index, slot, public, limits, int(time.time()), owner, sign)
    if client.check_client() or read(client, request, index, slot) != (public, original):
        raise SystemExit("Ключ или права изменились во время подписи. Запрос не отправлен.")
    post(request, form)
    return confirm(client, request, index, slot, public, limits)
