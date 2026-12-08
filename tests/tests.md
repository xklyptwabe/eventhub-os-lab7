# Тести EventHub (ЛР №7, варіант 1)

Відповідальний: Науменко Богдан. Методичка: розділи 12-14, таблиця 18.
Ubuntu, C++17, g++. Усі команди - з кореня репозиторію.

Колонка «Фактичний» заповнюється під час запуску; туди ж - короткий фрагмент виводу або журналу.
Позначення: `>>` - запит, який надіслав клієнт, `<<` - рядок від сервера (так друкує `client`).
`request_id` у клієнта починається з 1 (HELLO), далі +1 на кожну команду.

## 0. Підготовка

```
make
rm -rf data                     # чисті журнали перед кожною серією тестів
./build/server --port 50707     # термінал S (сервер сам запускає ./build/archive data)
./build/client --port 50707 --id A   # термінал A
./build/client --port 50707 --id B   # термінал B
./build/client --port 50707 --id C   # термінал C
```

Додатковий термінал X - для `ps`, `kill`, `cat`, `nc`.

## T0. Archive окремо, без сервера

Перевіряє лише мій процес, до інтеграції.

| Крок | Дія | Очікуваний результат | Фактичний |
|---|---|---|---|
| 0.1 | `bash tests/archive_selftest.sh` | `Пройдено: 17, не пройдено: 0` | |
| 0.2 | `g++ -std=c++17 -O2 -Wall -Wextra -pthread -o build/pipe_harness tests/pipe_harness.cpp && ./build/pipe_harness ./build/archive /tmp/h` | 6 рядків `OK`, `Не пройдено: 0` (fork + exec + два pipe, як у сервера; EOF після kill) | |
| 0.3 | `./build/archive /tmp/a`, далі вручну: `PROBE;1;t1`, `STORE;2;E1;TEMP;21`, `STORE;3;E1;TEMP;21`, `HELLO;4`, `END` | `READY;<pid>`, `ACK;1;t1`, `ACK;2;E1`, `ERR;3;BAD_REQUEST`, `ERR;4;BAD_REQUEST`, після END - вихід, `echo $?` = 0 | |
| 0.4 | `cat /tmp/a/events.csv /tmp/a/journal_archive.csv` | У events.csv заголовок і один рядок `E1,TEMP,21`; у журналі START, 4 команди, END | |

## T1. IPC: три клієнти одночасно, PROBE через обидва канали

| Крок | Дія | Очікуваний результат | Фактичний |
|---|---|---|---|
| 1.1 | Запустити S, A, B, C (п. 0) | Кожен клієнт друкує `Підключено як X: server PID=..., archive PID=..., client PID=...`; server PID і archive PID однакові в усіх трьох | |
| 1.2 | X: `ps -o pid,ppid,stat,cmd -C server,archive,client` | 5 процесів; PPID archive = PID server | |
| 1.3 | A: `PROBE tA`; B: `PROBE tB`; C: `PROBE tC` | `<< RES;2;OK;tA`, `<< RES;2;OK;tB`, `<< RES;2;OK;tC` | |
| 1.4 | X: `grep PROBE data/journal_archive.csv` | Три рядки з `ACK` і об'єктами `tA`, `tB`, `tC`; PID у рядках = archive PID | |

## T2. Контрольний сценарій варіанта 1

Виконувати на свіжому сервері (`rm -rf data`, перезапуск S, A, B, C), команди - строго в цьому порядку.

| Крок | Дія | Очікуваний результат | Фактичний |
|---|---|---|---|
| 2.1 | A: `SUB TEMP` | `<< RES;2;OK;TEMP` | |
| 2.2 | B: `SUB BUILD` | `<< RES;2;OK;BUILD` | |
| 2.3 | C: `PUB E1 TEMP 21` | C: `<< RES;2;OK;E1`; A без жодної команди: `<< EVT;EVENT;E1;TEMP;21`; B нічого не отримує | |
| 2.4 | C: `PUB E2 BUILD OK` | C: `<< RES;3;OK;E2`; B: `<< EVT;EVENT;E2;BUILD;OK`; A нічого | |
| 2.5 | C: `PUB E3 TEMP 23` | C: `<< RES;4;OK;E3`; A: `<< EVT;EVENT;E3;TEMP;23` - після E1 (порядок одного видавця) | |
| 2.6 | A: `UNSUB TEMP` | `<< RES;3;OK;TEMP` | |
| 2.7 | C: `PUB E4 TEMP 25` | C: `<< RES;5;OK;E4`; A **не** отримує E4 | |
| 2.8 | C: `PUB E2 BUILD OK` | `<< RES;6;ERR;DUPLICATE`; B не отримує другу EVT для E2 | |
| 2.9 | C: `STATS` | `<< RES;7;OK;TEMP=3;BUILD=1;SUBS=B:BUILD` | |
| 2.10 | X: `cat data/events.csv` | `event_id,topic,value`, далі `E1,TEMP,21`, `E2,BUILD,OK`, `E3,TEMP,23`, `E4,TEMP,25` - кожна рівно один раз | |
| 2.11 | X: `cut -d, -f1 data/events.csv \| sort \| uniq -d` | Порожній вивід (дублікатів немає) | |
| 2.12 | X: `grep STORE data/journal_archive.csv` | 4 рядки `STORE,ACK` для E1-E4; повторного STORE для E2 немає (сервер відхилив його до archive) | |
| 2.13 | X: `cat data/journal_server.csv` | Видно PUB E1-E4, доставку E1 і E3 клієнту A, E2 клієнту B; E4 нікому з A не доставлено; DUPLICATE для другого E2 | |
| 2.14 | X: `grep EVT data/journal_client_A.csv data/journal_client_B.csv` | A: E1, E3; B: E2 | |

## T3. Конкурентність

Стан: A підписаний на TEMP, B - на BUILD (якщо після T2 - A: `SUB TEMP`).

| Крок | Дія | Очікуваний результат | Фактичний |
|---|---|---|---|
| 3.1 | X: два клієнти майже одночасно: `printf 'PUB E10 TEMP 30\n' \| ./build/client --port 50707 --id L1 & printf 'PUB E11 BUILD OK\n' \| ./build/client --port 50707 --id L2 & wait` | Обидва `RES;2;OK;E10` / `RES;2;OK;E11`; клієнти самі надсилають QUIT наприкінці stdin | |
| 3.2 | Одразу C: `STATS` | TEMP і BUILD збільшились рівно на 1 кожна | |
| 3.3 | A і B | A отримав лише E10, B - лише E11, кожну рівно один раз | |
| 3.4 | X: `for i in 1 2 3; do printf "PROBE p$i\n" \| ./build/client --port 50707 --id L$i & done; wait` | Кожен отримує `RES;2;OK;p<i>` зі своїм token; обмін з archive серіалізований, відповіді не переплутані | |
| 3.5 | X: `cut -d, -f1 data/events.csv \| sort \| uniq -d` | Порожньо | |

## T4. Валідація

Скорочення `ERR;КОД` у таблиці означає рядок `<< RES;<request_id>;ERR;КОД`.

| Крок | Дія | Очікуваний результат | Фактичний |
|---|---|---|---|
| 4.1 | A: `BOGUS x` | `ERR;UNKNOWN_OP` | |
| 4.2 | A: `PROBE` (без token) | `ERR;BAD_REQUEST` | |
| 4.3 | A: `PROBE abcdefghijklmnopqrstuvwxyz0123456` (33 символи) | `ERR;BAD_REQUEST` | |
| 4.4 | A: `SUB COLD` | `ERR;BAD_REQUEST` | |
| 4.5 | A: `PUB E1 TEMP 21` (E1 уже прийнято) | `ERR;DUPLICATE` | |
| 4.6 | A: `HELLO` | `ERR;BAD_STATE` | |
| 4.7 | X: `./build/client --port 50707 --id A` (A вже підключений) | HELLO відхилено `DUPLICATE`, клієнт виходить з кодом 1 | |
| 4.8 | X: `printf 'REQ;1;L9;STATS\n' \| nc -q 1 127.0.0.1 50707` | `RES;1;ERR;BAD_STATE` (запит до HELLO) | |
| 4.9 | X: `printf 'REQ;x;L9;HELLO\n' \| nc -q 1 127.0.0.1 50707` | `RES;0;ERR;BAD_REQUEST` | |
| 4.10 | X: `python3 -c "print('REQ;1;L9;PROBE;'+'a'*600)" \| nc -q 1 127.0.0.1 50707` | `RES;0;ERR;BAD_REQUEST`, сервер закриває з'єднання | |
| 4.11 | A: `PROBE ok4` | `RES;..;OK;ok4` - валідний сеанс працює далі | |

## T5. Розрив клієнта без QUIT

| Крок | Дія | Очікуваний результат | Фактичний |
|---|---|---|---|
| 5.1 | B підписаний на BUILD; у терміналі B - Ctrl+C | Клієнт B: «Ctrl+C: закриваю з'єднання БЕЗ QUIT», код 130 | |
| 5.2 | X: `tail data/journal_server.csv` | Запис про EOF/розрив B, звільнення ID і підписок | |
| 5.3 | C: `STATS` | У SUBS немає `B:BUILD` | |
| 5.4 | C: `PUB E30 BUILD x` | `OK;E30` - сервер не падає, доставляти нікому | |
| 5.5 | X: `./build/client --port 50707 --id B` | HELLO OK - ID B знову вільний | |
| 5.6 | Варіант: `kill -9 <PID клієнта>` | Те саме, що 5.2-5.5 | |

## T6. Завершення допоміжного процесу Archive

| Крок | Дія | Очікуваний результат | Фактичний |
|---|---|---|---|
| 6.1 | X: `kill <archive PID>` (PID - з виводу HELLO) | Archive завершено; сервер працює | |
| 6.2 | A: `PROBE t6` | `ERR;HELPER_ERROR` протягом ≤ 5 с (EOF помічається одразу), клієнт не чекає 10 с | |
| 6.3 | C: `PUB E40 TEMP 1` | `ERR;HELPER_ERROR`; підписники E40 не отримують | |
| 6.4 | A: `SUB BUILD`, `UNSUB BUILD`, `STATS` | Усі OK (стан DEAD: безпечні операції працюють) | |
| 6.5 | X: `grep E40 data/events.csv` | Порожньо | |
| 6.6 | X: `ps -o pid,stat,cmd -C archive` | Archive немає (або не висить зомбі `Z` - сервер забрав статус через waitpid) | |
| 6.7 | X: `tail -3 data/journal_server.csv` | Archive позначено як втрачений (DEAD), HELPER_ERROR для PROBE і PUB | |

## Коректне завершення сервера (крок 4 розділу 12)

| Крок | Дія | Очікуваний результат | Фактичний |
|---|---|---|---|
| Z.1 | На свіжому запуску: Ctrl+C у терміналі S | Клієнти A, B, C: «з'єднання закрито», вихід | |
| Z.2 | X: `tail -2 data/journal_archive.csv` | Останній рядок `END,EXIT` (archive отримав END, а не SIGINT) | |
| Z.3 | X: `ps -C server,archive,client` | Жодного процесу | |

## T7. Навантаження

Виконує Чемерис Данило (`./build/load --port 50707 --clients 1/5/10`), таблиця 19 - у його частині звіту.
Від мене: перевірити, що `S + E = 50·N` і `grep -c PROBE data/journal_archive.csv` зростає на `50·N` за серію.
