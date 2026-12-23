#!/bin/sh
# Local onboarding only. The agent may run --prepare, never the owner flow.
set -eu
umask 077
cd -P "$(dirname "$0")"
unset PYTHONPATH PYTHONHOME
export PYTHONNOUSERSITE=1 PYTHONDONTWRITEBYTECODE=1
die() { printf '%s\n' "$1" >&2; exit 1; }
case "${1-}" in
  --testnet|--mainnet) export SPARKLING_NETWORK="${1#--}"; shift ;;
esac
export SPARKLING_NETWORK="${SPARKLING_NETWORK-testnet}"
[ "$#" -le 1 ] || die 'Используйте sh start.sh [--testnet | --mainnet] [--prepare]'
case "${1-}" in
  --prepare) mode=public ;;
  '') mode=owner; [ -t 0 ] && [ -t 1 ] || die 'Откройте личный терминал владельца счёта.' ;;
  *) die 'Используйте sh start.sh [--testnet | --mainnet] [--prepare]' ;;
esac
python3 -I -c 'import sys; sys.exit(sys.version_info < (3,10))' 2>/dev/null || die 'Нужен Python 3.10 или новее.'
python3 -B scripts/sparkling_terms.py
py=scripts/.venv/bin/python
if [ "$mode" = public ] || [ ! -x "$py" ] || ! (cat scripts/bootstrap_pip.py scripts/build.lock scripts/requirements.txt | cmp -s - scripts/.venv/fund-installed.txt); then
  printf '%s\n' 'Готовим Python и проверяем WebSocket без ключей…'
  (
    unset SPARKLING_FUND_ENV LIGHTER_ACCOUNT_INDEX LIGHTER_API_KEY_INDEX LIGHTER_API_PRIVATE_KEY
    sh scripts/setup.sh --prepare
    "$py" -B -m unittest discover -s scripts -p 'test_*.py'
    "$py" -B scripts/watch.py 1
  )
fi
if [ "$mode" = public ]; then
  printf '%s\n' 'Публичный поток проверен. Счёт ещё не проверен.'
  exit 0
fi
printf '%s\n' 'Sparkling · 0,5 б.п. дополнительно к комиссии Lighter.' \
  'Остановите стратегию и проверьте открытые заявки. Тариф счёта сохранится.' \
  'Проверка не запускает бота. Не отправляйте ключи в чат.'
if [ -z "${SPARKLING_FUND_ENV:-}" ] && [ ! -e "$HOME/.config/sparkling-lighter-fund/$SPARKLING_NETWORK.env" ]; then
  printf '%s\n' '1 — подключить существующий файл с API-ключом' '2 — зарегистрировать новый ключ на счёте Lighter'
  printf 'Выберите 1 или 2, Enter для выхода: '
  IFS= read -r choice
  case "$choice" in
    1) printf 'Полный путь к файлу .env (только путь, без кавычек): '
       IFS= read -r chosen
       case "$chosen" in /*) ;; *) die 'Укажите абсолютный путь к файлу.' ;; esac
       [ -f "$chosen" ] && [ ! -L "$chosen" ] || die 'Файл не найден или является ссылкой.'
       export SPARKLING_FUND_ENV="$chosen" ;;
    2) printf '%s\n' 'Подпишите регистрацию в расширении кошелька. Приватный ключ кошелька вводить нельзя.' ;;
    *) die 'Подключение отменено.' ;;
  esac
fi
if [ -n "${SPARKLING_FUND_ENV:-}" ]; then
  [ -f "$SPARKLING_FUND_ENV" ] && [ ! -L "$SPARKLING_FUND_ENV" ] || die 'Проверьте путь к файлу настроек.'
  printf '%s\n' 'Для интеграции передайте боту тот же путь в SPARKLING_FUND_ENV и сеть в SPARKLING_NETWORK.'
fi
sh scripts/setup.sh
printf '%s\n' 'Проверяем приватный поток без отправки заявок…'
"$py" -B scripts/sparkling_lighter.py
printf '%s\n' 'Подключение проверено. Мастер не запускает торговлю. Сверьте данные бота с Lighter перед запуском.'
