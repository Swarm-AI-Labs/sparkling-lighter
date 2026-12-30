"""Verify the bundled native libraries before importing the SDK, without loading them."""

from hashlib import sha256
from pathlib import Path
import sysconfig


# Compared to the upstream Git tag, the PyPI package and the lighter-go release. See docs/adr/0001-lighter.md.
EXPECTED = {
    "darwin-amd64.dylib": "ee35637d7b0a683bad4debd2c1e6a890fd2afbf5dedd563465de1a824a69e6bd",
    "darwin-arm64.dylib": "e50bd33e7dcc14aceb1964bb034ec51918c3b79c436b54cc6f513d7a88a1da2a",
    "linux-amd64.so": "25ec4a5c64b63bf88b8144d8725cacebf7419eea209eaea8dedc40a60a4ba91c",
    "linux-arm64.so": "1419fd5e9480101f5c0915ab59ce8d41cf34af4aa73ce105231b235bab257401",
    "windows-amd64.dll": "f18c0444cb339967cc5302f738ffbf6d26e9bd686a0dea744025b1d9c7b78044",
}


def verify(root):
    for suffix, expected in EXPECTED.items():
        path = root / ("lighter-signer-" + suffix)
        if path.is_symlink() or not path.is_file() or sha256(path.read_bytes()).hexdigest() != expected:
            raise SystemExit(f"Unverified Lighter signer: {path.name}")


if __name__ == "__main__":
    verify(Path(sysconfig.get_path("purelib")) / "lighter" / "signers")
