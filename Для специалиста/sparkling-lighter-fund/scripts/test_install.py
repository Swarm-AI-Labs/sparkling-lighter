"""Supply-chain checks with synthetic files. Never import or execute a candidate signer."""

from pathlib import Path
import re
from unittest.mock import patch
import io
import bootstrap_pip
import tempfile
import unittest

from verify_signers import EXPECTED, verify


class InstallerTests(unittest.TestCase):
    def test_missing_and_modified_signers_fail_closed(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)
            with self.assertRaises(SystemExit):
                verify(path)
            for name in EXPECTED:
                (path / ("lighter-signer-" + name)).write_bytes(b"modified")
            with self.assertRaises(SystemExit):
                verify(path)

    def test_modified_installer_stops_before_execution(self):
        with patch("urllib.request.urlopen", return_value=io.BytesIO(b"modified wheel")), self.assertRaises(SystemExit):
            bootstrap_pip.checked_wheel()

    def test_build_and_runtime_are_locked(self):
        root = Path(__file__).parent
        for filename in ("build.lock", "requirements.txt"):
            data = (root / filename).read_text().replace("\\\n", " ")
            for line in data.splitlines():
                if not line.strip() or line.lstrip().startswith("#"):
                    continue
                self.assertRegex(
                    line,
                    r"^[\w.-]+(?:==[0-9][^ ]*| @ https://github.com/elliottech/lighter-python/archive/[0-9a-f]{40}\.tar\.gz) ",
                )
                self.assertTrue(re.search(r" --hash=sha256:[a-f0-9]{64}(?: |$)", line))
