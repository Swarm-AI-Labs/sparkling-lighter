#!/bin/sh
set -eu
umask 077
cd "$(dirname "$0")"
unset PYTHONPATH PYTHONHOME
export PYTHONNOUSERSITE=1 PIP_CONFIG_FILE=/dev/null
case "${1-}" in
  ""|--status|--approve|--restrict|--rotate|--token|--prepare|--backfill|--repair-aggregates) ;;
  *) echo "Usage: sh setup.sh [--prepare | --status | --approve | --restrict | --rotate | --token | --backfill | --repair-aggregates]"; exit 2 ;;
esac
[ "$#" -le 1 ] || exit 2
py=.venv/bin/python
marker=.venv/fund-installed.txt
installed() { [ -x "$py" ] && cat bootstrap_pip.py build.lock requirements.txt | cmp -s - "$marker"; }
locked_install() {
  "$py" -I -m pip --isolated --disable-pip-version-check install --index-url https://pypi.org/simple \
    --require-hashes --no-cache-dir --no-compile --no-build-isolation --force-reinstall \
    --only-binary=:all: "$@"
}
if ! installed || [ "${1-}" = "--prepare" ]; then
  python3 -I -c 'import sys; sys.exit(sys.version_info < (3,10))' || { echo "Use Python 3.10+"; exit 1; }
  [ -x "$py" ] || python3 -I -m venv --without-pip .venv
  : > "$marker"
  "$py" -I bootstrap_pip.py
  locked_install -r build.lock
  locked_install --no-binary=lighter-sdk -r requirements.txt
  "$py" -I -m pip --isolated --disable-pip-version-check check
  "$py" -I verify_signers.py
  cat bootstrap_pip.py build.lock requirements.txt > "$marker"
else
  "$py" -I verify_signers.py
fi
[ "${1-}" != "--prepare" ] || exit 0
"$py" -B sparkling_terms.py
if [ "${1-}" = "--token" ]; then exec "$py" -B route.py --token; fi
if [ "${1-}" = "--backfill" ]; then exec "$py" -B backfill.py; fi
if [ "${1-}" = "--repair-aggregates" ]; then exec "$py" -B backfill.py --repair-aggregates; fi
exec "$py" -B onboard.py "$@"
