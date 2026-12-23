"""Install pip from a pinned, hash-verified wheel without invoking the system pip."""
import hashlib
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
import runpy
import sys
import tempfile
import urllib.request

VERSION = "26.3.1"
WHEEL = f"pip-{VERSION}-py3-none-any.whl"
URL = "https://files.pythonhosted.org/packages/81/58/267b69da183283de67d6f1567dca30b7725f556a5a96451a096e426097e4/" + WHEEL
DIGEST = "5a08f47025d7d2502ca1434017098ba9ad26ab253cbfde8065aa4accc0d22afb"


def checked_wheel():
    with urllib.request.urlopen(URL, timeout=45) as response:
        data = response.read(8 * 1024 * 1024)
    if hashlib.sha256(data).hexdigest() != DIGEST:
        raise SystemExit("pip checksum mismatch. Installation stopped.")
    return data


def main():
    if sys.prefix == sys.base_prefix or not sys.flags.isolated:
        raise SystemExit("Run in the isolated project virtual environment.")
    try:
        if version("pip") == VERSION:
            return
    except PackageNotFoundError:
        pass
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / WHEEL
        path.write_bytes(checked_wheel())
        sys.path.insert(0, str(path))
        sys.argv = ["pip", "--isolated", "--disable-pip-version-check", "install", "--no-index",
                    "--no-deps", "--no-cache-dir", "--force-reinstall", str(path)]
        runpy.run_module("pip", run_name="__main__")


if __name__ == "__main__":
    main()
