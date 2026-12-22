"""Verify the bundled native libraries before importing the SDK, without loading them."""

from hashlib import sha256
from pathlib import Path
import sysconfig


# Compared to the signed upstream Git tree. See docs/adr/0001-lighter.md.
EXPECTED = {
    "darwin-amd64.dylib": "09d081f8cb6fdfcd098659fdbbfe3fd3487fd2c432119608adc8b572b139df11",
    "darwin-arm64.dylib": "5dc6de23dfac70dac56b6005e2b2697db333939f76f570da281dd08d3bf1144d",
    "linux-amd64.so": "3180f4b7d0079c40f7e9955b05084f9171501c8f30a63cb898e0f8a65ab2daa4",
    "linux-arm64.so": "03ff9451a97ed17eea653dddedd1c05728feb583f6117480d48604332eeea60e",
    "windows-amd64.dll": "ffdaf65fc420b62567a71d88fea0833932263836cbac44d3217db00149c3c498",
}


def verify(root):
    for suffix, expected in EXPECTED.items():
        path = root / ("lighter-signer-" + suffix)
        if path.is_symlink() or not path.is_file() or sha256(path.read_bytes()).hexdigest() != expected:
            raise SystemExit(f"Unverified Lighter signer: {path.name}")


if __name__ == "__main__":
    verify(Path(sysconfig.get_path("purelib")) / "lighter" / "signers")
