#!/bin/sh
set -eu
umask 077
cd "$(dirname "$0")"
case "${1-}" in
  ""|--status|--prepare|--plus) ;;
  *) echo "Usage: sh setup.sh [--prepare | --status | --plus]"; exit 2 ;;
esac
[ "$#" -le 1 ] || exit 2
if [ ! -x .venv/bin/python ] || ! cmp -s requirements.txt .venv/fund-installed.txt || [ "${1-}" = "--prepare" ]; then
  python3 -c 'import sys; sys.exit(sys.version_info < (3,10))' || { echo "Use Python 3.10+"; exit 1; }
  [ -x .venv/bin/python ] || python3 -m venv .venv
  .venv/bin/python -m pip install -q --disable-pip-version-check -r requirements.txt
  cp requirements.txt .venv/fund-installed.txt
fi
[ "${1-}" != "--prepare" ] || exit 0
.venv/bin/python -B sparkling_terms.py
exec .venv/bin/python -B onboard.py "$@"
