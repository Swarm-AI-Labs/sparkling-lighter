"""Run the client tests in CI, where the real network profile is not available.

The profile is not in this public repository. The tests get a throwaway profile, and its
digest replaces the pinned one in the memory of this process only.
Usage: SPARKLING_NETWORK=testnet python -B .github/scripts/run_tests.py
"""

import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest

SCRIPTS = Path(__file__).resolve().parents[2] / "Для специалиста/sparkling-lighter-fund/scripts"
sys.path.insert(0, str(SCRIPTS))
os.umask(0o077)

import sparkling_terms as terms  # noqa: E402

with tempfile.TemporaryDirectory() as tmp:
    profile = Path(tmp).resolve() / f"{terms.NETWORK}.json"
    raw = json.dumps(
        {"integrator_account_index": 98765, "network": terms.NETWORK, "profile_id": "ci"}
    ).encode()
    profile.write_bytes(raw)
    os.environ["SPARKLING_CONFIG"] = str(profile)
    terms.PROFILE_SHA256[terms.NETWORK] = hashlib.sha256(raw).hexdigest()
    suite = unittest.defaultTestLoader.discover(str(SCRIPTS), pattern="test_*.py")
    result = unittest.TextTestRunner().run(suite)
sys.exit(not (result.wasSuccessful() and result.testsRun))
