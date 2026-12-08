#!/usr/bin/env bash
# tests/archive_selftest.sh - Науменко Богдан
# Автономна перевірка Archive без сервера: команди подаються в stdin,
# відповіді з stdout порівнюються з очікуваними, перевіряються events.csv,
# журнал і коди виходу.
#
#   make                                  # або g++ ... -o build/archive archive/archive.cpp
#   bash tests/archive_selftest.sh        # з кореня репозиторію
#   bash tests/archive_selftest.sh ./build/archive   # явний шлях

set -u
BIN="${1:-./build/archive}"
[ -x "$BIN" ] || { echo "немає $BIN - спершу зберіть archive"; exit 2; }

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
pass=0; fail=0
ok()  { echo "  OK    $1"; pass=$((pass+1)); }
bad() { echo "  FAIL  $1"; fail=$((fail+1)); }
check() { if [ "$2" = "$3" ]; then ok "$1"; else bad "$1"; echo "        очікувалось: $3"; echo "        отримано:    $2"; fi; }

echo "1. Повний обмін (READY, PROBE, STORE, помилки, END)"
D="$TMP/a/b/data"            # вкладений каталог, якого ще немає
OUT="$(printf '%s\n' \
  'PROBE;1;t1' \
  'STORE;2;E1;TEMP;21' \
  'STORE;3;E2;BUILD;OK' \
  'STORE;4;E3;TEMP;23' \
  'STORE;5;E2;BUILD;OK' \
  'STORE;6;E5;COLD;1' \
  'PROBE;7;' \
  'PROBE;8;abcdefghijklmnopqrstuvwxyz0123456' \
  'PROBE;0;t' \
  'PROBE;x;t' \
  'HELLO;9' \
  'STORE;10;E6;TEMP;2,5' \
  'PROBE;11;t2;extra' \
  'STORE;12;E4;TEMP;25' \
  'END' \
  'PROBE;13;never' | "$BIN" "$D" 2>"$TMP/err1")"
RC=$?
EXP="READY;PID
ACK;1;t1
ACK;2;E1
ACK;3;E2
ACK;4;E3
ERR;5;BAD_REQUEST
ERR;6;BAD_REQUEST
ERR;7;BAD_REQUEST
ERR;8;BAD_REQUEST
ERR;0;BAD_REQUEST
ERR;0;BAD_REQUEST
ERR;9;BAD_REQUEST
ERR;10;BAD_REQUEST
ERR;11;BAD_REQUEST
ACK;12;E4"
check "відповіді по одній на команду, після END - нічого" "$(echo "$OUT" | sed '1s/^READY;[0-9][0-9]*$/READY;PID/')" "$EXP"
check "код виходу після END = 0" "$RC" "0"
check "каталог даних створено" "$([ -d "$D" ] && echo yes)" "yes"
check "events.csv: E1..E4 рівно по одному разу" "$(cat "$D/events.csv")" "event_id,topic,value
E1,TEMP,21
E2,BUILD,OK
E3,TEMP,23
E4,TEMP,25"
check "заголовок журналу" "$(head -1 "$D/journal_archive.csv")" "time,pid,role,client_id,request_or_event,operation,result,object_id"
check "у журналі START, 14 команд, END (16 рядків)" "$(tail -n +2 "$D/journal_archive.csv" | wc -l | tr -d ' ')" "16"
check "PID у READY збігається з PID у журналі" \
  "$(echo "$OUT" | head -1 | cut -d';' -f2)" "$(sed -n 2p "$D/journal_archive.csv" | cut -d, -f2)"

echo "2. EOF на stdin -> вихід з кодом 0"
printf 'PROBE;1;x\n' | "$BIN" "$TMP/eof" >/dev/null 2>&1
check "код виходу після EOF = 0" "$?" "0"

echo "3. Повторний запуск створює events.csv заново"
printf 'STORE;1;Z1;BUILD;FAIL\n' | "$BIN" "$D" >/dev/null 2>&1
check "у новому events.csv лише Z1" "$(cat "$D/events.csv")" "event_id,topic,value
Z1,BUILD,FAIL"

echo "4. Рядок понад 512 байтів -> завершення з кодом 2"
LONG="PROBE;1;$(head -c 600 /dev/zero | tr '\0' 'a')"
OUT="$(printf '%s\n' "$LONG" | "$BIN" "$TMP/long" 2>/dev/null)"
check "код виходу = 2" "$?" "2"
check "відповіді, крім READY, немає" "$(echo "$OUT" | wc -l | tr -d ' ')" "1"

echo "5. Неправильні аргументи -> код 2"
"$BIN" >/dev/null 2>&1; check "без каталогу" "$?" "2"

echo "6. Каталог не можна створити -> код 1, READY немає"
touch "$TMP/file"
OUT="$("$BIN" "$TMP/file/data" </dev/null 2>/dev/null)"; RC=$?
check "код виходу = 1" "$RC" "1"
check "stdout порожній" "$OUT" ""

echo "7. SIGINT ігнорується, SIGTERM завершує (як kill у T6)"
mkfifo "$TMP/in"
"$BIN" "$TMP/sig" <"$TMP/in" >"$TMP/sig.out" 2>/dev/null &
APID=$!
exec 3>"$TMP/in"
sleep 0.3
kill -INT "$APID"; sleep 0.3
check "після SIGINT процес живий" "$(kill -0 "$APID" 2>/dev/null && echo alive)" "alive"
echo 'PROBE;1;still' >&3; sleep 0.3
check "і відповідає" "$(sed -n 2p "$TMP/sig.out")" "ACK;1;still"
kill -TERM "$APID"; wait "$APID" 2>/dev/null; RC=$?
check "після SIGTERM завершився (код 143)" "$RC" "143"
exec 3>&-

echo
echo "Пройдено: $pass, не пройдено: $fail"
[ "$fail" -eq 0 ]
