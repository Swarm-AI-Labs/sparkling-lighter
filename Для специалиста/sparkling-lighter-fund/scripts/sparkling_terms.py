"""Non-secret trading terms, loaded once per process. Never read credentials here."""

import hashlib
import json
import os
from pathlib import Path
import stat
import sys
from typing import NamedTuple


class TermsError(ValueError):
    pass


NETWORKS = {
    "testnet": ("https://api.testnet.lighter.xyz", 300),
    "mainnet": ("https://mainnet.zklighter.elliot.ai", 304),
}
NETWORK = os.environ.get("SPARKLING_NETWORK", "testnet")
if NETWORK not in NETWORKS:
    raise TermsError("SPARKLING_NETWORK must be testnet or mainnet")
API, CHAIN_ID = NETWORKS[NETWORK]
WS_URL = "wss://" + API.removeprefix("https://") + "/stream"
PERPS_FEE_TICKS = 50  # Sparkling, maker and taker, 0.5 bp per fill.


# Commit to the exact per-network file, including its random profile_id.
# Only the digest belongs in source control. The fee is fixed independently.
PROFILE_SHA256 = {
    "testnet": "12d2115cbb6748928e7cffe69428091b73cb5eb7a8120594d19f90b6b203b43c",
    "mainnet": "a258c9512aef4d0a7e606f31bc3f63f76bdff9aeab42af9701a40e53d97a32ef",
}


class Terms(NamedTuple):
    integrator_account_index: int
    network: str

    @property
    def perps_fee_ticks(self):
        return PERPS_FEE_TICKS


def location():
    if "SPARKLING_CONFIG" in os.environ:
        path = Path(os.environ["SPARKLING_CONFIG"])
        if not path.is_absolute():
            raise TermsError("SPARKLING_CONFIG должен содержать абсолютный путь к JSON.")
        return path
    # .../Sparkling Connect/{App.app/Contents/MacOS,Для специалиста/kit/scripts}
    source = sys.executable if getattr(sys, "frozen", False) else __file__
    return Path(source).resolve().parents[3] / f"{NETWORK}.json"


def unique_fields(pairs):
    if len(dict(pairs)) != len(pairs):
        raise TermsError("В JSON повторяется поле.")
    return dict(pairs)


def read_terms(path):
    try:
        # Refuse symlinks, pipes, writable shared files and non-regular files.
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as file:
            st = os.fstat(fd)
            if st.st_uid != os.getuid():
                raise TermsError("JSON должен принадлежать текущему пользователю.")
            if not stat.S_ISREG(st.st_mode) or st.st_mode & 0o022 or st.st_size > 4096:
                raise TermsError("Нужен обычный файл JSON без записи для группы и остальных.")
            raw = file.read(4097)
        if len(raw) > 4096:
            raise TermsError("Слишком большой файл JSON.")
        values = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_fields)
    except OSError:
        raise TermsError("Нет доступа к JSON. Проверьте путь к файлу выбранной сети.") from None
    except (UnicodeError, json.JSONDecodeError, RecursionError):
        raise TermsError("Неверный формат JSON.") from None
    if hashlib.sha256(raw).hexdigest() != PROFILE_SHA256[NETWORK]:
        raise TermsError(
            f"Файл не прошёл проверку. Получите у Sparkling оригинал {NETWORK}.json для версии 1.8."
        )
    if type(values) is not dict or set(values) != {*Terms._fields, "profile_id"}:
        raise TermsError("Неверные поля профиля.")
    terms = Terms(values["integrator_account_index"], values["network"])
    if type(terms.integrator_account_index) is not int or not 0 < terms.integrator_account_index < 2**48:
        raise TermsError("Неверный номер интегратора.")
    if terms.network != NETWORK:
        raise TermsError(f"Network mismatch. Expected {NETWORK}.")
    return terms


def load():
    return read_terms(location())


if __name__ == "__main__":
    try:
        index, network = load()
        fee = PERPS_FEE_TICKS
    except TermsError as error:
        sys.exit(str(error))
    print(f"{network} | Sparkling {index} · maker/taker {fee} ticks · {fee / 100:g} bp · {fee / 10000:g}%")
