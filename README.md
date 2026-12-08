# EventHub - лабораторна робота №7 з ОС, варіант 1

Контракт команди. Змінюється лише за згодою всіх трьох.
Linux (Ubuntu), C++17, g++.

## 1. Команда

| Учасник | Роль | Файли |
|---|---|---|
| Якимович Максим | сервер (Broker), CPU і RAM | server/server.cpp, server/metrics.h, Makefile |
| Чемерис Данило | клієнт, T7 | client/client.cpp, client/load.cpp, common/protocol.h |
| Науменко Богдан | Archive, журнал, тести T1–T6 | archive/archive.cpp, common/journal.h, tests/ |

## 2. Процеси та IPC

    client A, B, C  <-- TCP 127.0.0.1:50707 -->  server  <-- 2 анонімні pipe -->  archive

- server запускає archive (fork + exec): pipe команд -> stdin, pipe відповідей <- stdout.
- Діагностика всіх програм - лише в stderr.
- Кожна програма ігнорує SIGPIPE.

## 3. Збирання та запуск (з кореня репозиторію)

    make
    ./build/server --port 50707
    ./build/client --port 50707 --id A
    ./build/load   --port 50707 --clients 5

server запускає ./build/archive з одним аргументом - каталогом даних: data.

## 4. Протокол клієнт - сервер

Рядок UTF-8, поля через `;`, кінець - LF. Поля не містять `;`, CR, LF.
Запит - до 512 байтів, відповідь і подія - до 4096 байтів (разом з LF).

    REQ;<request_id>;<client_id>;<OP>;<arg1>;...
    RES;<request_id>;OK;<data1>;...
    RES;<request_id>;ERR;<code>
    EVT;EVENT;<event_id>;<topic>;<value>

- request_id - додатне ціле, зростає в межах з'єднання.
- client_id - A, B, C або L1…L10.
- Клієнт має не більше одного незавершеного запиту; чекає відповідь до 10 с.
- EVT може прийти будь-коли.

| OP | Аргументи | Успішна відповідь | Правила |
|---|---|---|---|
| HELLO | - | OK;<server_pid>;<archive_pid> | перший запит; зайнятий ID -> DUPLICATE |
| PROBE | token | OK;<token> | проходить через archive; стан не змінює |
| SUB | topic | OK;<topic> | повторна підписка не дублює доставку |
| UNSUB | topic | OK;<topic> | OK, навіть якщо підписки не було |
| PUB | event_id;topic;value | OK;<event_id> | спершу ACK від archive, потім RES і EVT підписникам |
| STATS | - | OK;TEMP=<n>;BUILD=<n>;SUBS=<список> | список: A:TEMP,B:BUILD або `-` |
| QUIT | - | OK;BYE | сервер закриває з'єднання |

- topic: TEMP або BUILD.
- token, event_id: 1–32 символи [A-Za-z0-9_-].
- value: 1–64 символи [A-Za-z0-9_.-].
- Видавець теж отримує EVT, якщо підписаний на тему.
- Події одного видавця доставляються в порядку публікації.

### Коди помилок

| Код | Коли |
|---|---|
| BAD_REQUEST | неправильний формат, аргумент, тема або чужий client_id |
| UNKNOWN_OP | невідома операція |
| BAD_STATE | запит до HELLO або повторний HELLO |
| DUPLICATE | client_id вже підключений або event_id вже прийнятий |
| HELPER_ERROR | archive не відповів, завершився або не зміг записати |
| BUSY | понад 20 з'єднань або понад 1000 подій за сеанс |

Якщо request_id неможливо прочитати: `RES;0;ERR;BAD_REQUEST`.
Рядок понад 512 байтів: `RES;0;ERR;BAD_REQUEST` і закриття з'єднання.

### Команди в консолі клієнта

HELLO клієнт надсилає сам після підключення. Далі користувач пише слова через пробіл:

    PROBE t1
    SUB TEMP
    PUB E1 TEMP 21
    STATS
    QUIT

Клієнт перетворює їх на REQ і не перевіряє сам: помилки повертає сервер.

## 5. Протокол сервер - archive

Той самий формат рядка (поля через `;`, LF, до 512 байтів).

| Напрям | Повідомлення | Значення |
|---|---|---|
| archive -> server | READY;<pid> | перший рядок після запуску |
| server -> archive | PROBE;<seq>;<token> | перевірка |
| server -> archive | STORE;<seq>;<event_id>;<topic>;<value> | зберегти подію |
| archive -> server | ACK;<seq>;<token або event_id> | виконано |
| archive -> server | ERR;<seq>;<BAD_REQUEST або WRITE_FAILED> | не виконано |
| server -> archive | END | завершитися з кодом 0, без відповіді |

- На одну команду - одна відповідь. Сервер веде лише один обмін одночасно.
- Сервер чекає відповідь 5 с. Тайм-аут або EOF -> archive вважається втраченим.
- archive надсилає ACK лише після запису у файл і flush.
- EOF на stdin -> archive завершується.

## 6. Стани, синхронізація, відмови

- З'єднання: NEW -> (HELLO) -> READY -> CLOSED.
- Archive: ALIVE -> DEAD (без перезапуску). У стані DEAD: PROBE і PUB -> HELPER_ERROR; SUB, UNSUB, STATS, QUIT працюють.
- Сервер: потік на клієнта; mutex стану; окремий mutex обміну з archive; окремий mutex запису на кожен сокет.
- mutex стану не утримується під час очікування введення-виведення.
- Повільний клієнт: запис у сокет довше 2 с -> від'єднання із записом у журнал.
- EOF або помилка сокета без QUIT -> сервер звільняє ID та підписки.
- Ctrl+C на сервері: закрити з'єднання, надіслати END, виконати waitpid.

## 7. Файли даних (каталог data/)

- events.csv - пише archive; заголовок `event_id,topic,value`; створюється заново при запуску.
- journal_server.csv, journal_archive.csv, journal_client_<ID>.csv.
- Заголовок журналу: `time,pid,role,client_id,request_or_event,operation,result,object_id`. Порожнє значення - `-`.

## 8. Спільні модулі (назви та сигнатури не змінювати)

common/protocol.h (Чемерис). Працює і з сокетами, і з pipe:

    namespace proto {
    constexpr std::size_t MAX_REQUEST = 512;
    constexpr std::size_t MAX_REPLY = 4096;
    enum class ReadStatus { Ok, Eof, Timeout, TooLong, Error };
    class LineReader {
    public:
        LineReader(int fd, std::size_t max_len);   // max_len разом з LF
        // line - без LF і CR; timeout_ms < 0 - чекати без обмеження
        ReadStatus read_line(std::string& line, int timeout_ms);
    };
    bool write_all(int fd, const std::string& data);   // дописує все або false
    std::vector<std::string> split(const std::string& line, char sep = ';');
    std::string join(const std::vector<std::string>& fields, char sep = ';');  // без LF
    }

common/journal.h (Науменко). Безпечний для кількох потоків, flush після кожного рядка:

    class Journal {
    public:
        bool open(const std::string& path, const std::string& role);
        void write(const std::string& client_id, const std::string& request_or_event,
                   const std::string& operation, const std::string& result,
                   const std::string& object_id = "-");
    };

server/metrics.h (Якимович), використовує client/load.cpp:

    long long process_cpu_ns(pid_t pid);   // user+kernel; -1 при помилці
    long process_rss_kb(pid_t pid);        // VmRSS; -1 при помилці

PID сервера load бере з відповіді на HELLO.
