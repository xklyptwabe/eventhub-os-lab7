// archive/archive.cpp - Науменко Богдан
//
// Допоміжний процес Archive для EventHub (README, розділи 5 і 7).
// Запускається сервером через fork + exec:
//     stdin  <- pipe команд від сервера
//     stdout -> pipe відповідей серверу (лише протокол!)
//     stderr -> діагностика
//
//     ./build/archive <каталог_даних>        (сервер передає: data)
//
// Протокол (рядок, поля через ';', кінець - LF, до 512 байтів):
//     archive -> server   READY;<pid>                       перший рядок
//     server  -> archive  PROBE;<seq>;<token>
//     server  -> archive  STORE;<seq>;<event_id>;<topic>;<value>
//     archive -> server   ACK;<seq>;<token або event_id>
//     archive -> server   ERR;<seq>;<BAD_REQUEST або WRITE_FAILED>
//     server  -> archive  END                               вихід з кодом 0, без відповіді
// EOF на stdin -> вихід з кодом 0.
//
// Коди виходу: 0 - END або EOF; 1 - помилка запуску (каталог, events.csv,
// stdout) або втрачено канал відповідей; 2 - неправильні аргументи або
// рядок команди понад 512 байтів.

#include <signal.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstring>
#include <set>
#include <string>
#include <vector>

#include "../common/journal.h"
#include "../common/protocol.h"

namespace {

Journal g_journal;
std::FILE* g_events = nullptr;       // data/events.csv
bool g_events_broken = false;        // після першої помилки запису - лише WRITE_FAILED
std::set<std::string> g_stored;      // event_id, уже записані в цьому запуску

void diag(const std::string& msg) {
    std::fprintf(stderr, "[archive %d] %s\n", static_cast<int>(::getpid()), msg.c_str());
}

// ---------- перевірка полів (README, розділ 4) ------------------------------

bool chars_ok(const std::string& s, std::size_t max_len, const char* extra) {
    if (s.empty() || s.size() > max_len) return false;
    for (const char ch : s) {
        const bool alnum = (ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') ||
                           (ch >= '0' && ch <= '9');
        if (!alnum && std::strchr(extra, ch) == nullptr) return false;
    }
    return true;
}

bool is_token(const std::string& s) { return chars_ok(s, 32, "_-"); }   // token, event_id
bool is_value(const std::string& s) { return chars_ok(s, 64, "_.-"); }
bool is_topic(const std::string& s) { return s == "TEMP" || s == "BUILD"; }

// seq - додатне ціле (лише цифри, не 0, без переповнення).
bool is_seq(const std::string& s) {
    if (s.empty() || s.size() > 18) return false;
    bool nonzero = false;
    for (const char ch : s) {
        if (ch < '0' || ch > '9') return false;
        if (ch != '0') nonzero = true;
    }
    return nonzero;
}

// ---------- канал відповідей -----------------------------------------------

// Відповідь серверу. write_all дописує все (часткова передача, EINTR);
// для pipe він сам переходить із send() на write().
bool reply(const std::string& line) {
    return proto::write_all(STDOUT_FILENO, line + "\n");
}

// ---------- файли ------------------------------------------------------------

// Аналог mkdir -p: створює всі рівні шляху.
bool make_dirs(const std::string& path) {
    std::string cur;
    std::size_t pos = 0;
    while (pos <= path.size()) {
        const std::size_t slash = path.find('/', pos);
        const std::size_t end = (slash == std::string::npos) ? path.size() : slash;
        cur = path.substr(0, end);
        if (!cur.empty() && ::mkdir(cur.c_str(), 0755) != 0 && errno != EEXIST) return false;
        if (slash == std::string::npos) break;
        pos = slash + 1;
    }
    struct stat st{};
    return ::stat(path.c_str(), &st) == 0 && S_ISDIR(st.st_mode);
}

// Запис однієї події. ACK можна надсилати лише після true:
// рядок записано і виконано fflush (дані передано ядру).
bool store_event(const std::string& id, const std::string& topic, const std::string& value) {
    if (g_events_broken) return false;
    const std::string row = id + "," + topic + "," + value + "\n";
    if (std::fputs(row.c_str(), g_events) < 0 || std::fflush(g_events) != 0) {
        // Частина рядка могла лишитися в буфері FILE і дописатися пізніше.
        // Тому після першої відмови файл більше не використовується.
        g_events_broken = true;
        diag(std::string("помилка запису events.csv: ") + std::strerror(errno));
        return false;
    }
    return true;
}

// ---------- обробка однієї команди ------------------------------------------

enum class Step { Continue, End, ReplyLost };

Step handle(const std::string& line) {
    const std::vector<std::string> f = proto::split(line);
    const std::string& cmd = f[0];

    if (cmd == "END" && f.size() == 1) {
        g_journal.write("-", "-", "END", "EXIT", "-");
        return Step::End;
    }

    // seq береться з другого поля; якщо його не можна прочитати - 0.
    const std::string seq = (f.size() >= 2 && is_seq(f[1])) ? f[1] : "0";
    const bool seq_ok = (seq != "0");

    std::string answer;   // рядок відповіді
    std::string result;   // для журналу: ACK або код помилки
    std::string object = "-";

    if (cmd == "PROBE") {
        if (f.size() == 3 && seq_ok && is_token(f[2])) {
            answer = "ACK;" + seq + ";" + f[2];
            result = "ACK";
            object = f[2];
        } else {
            result = "BAD_REQUEST";
        }
    } else if (cmd == "STORE") {
        if (f.size() == 5 && seq_ok && is_token(f[2]) && is_topic(f[3]) && is_value(f[4])) {
            object = f[2];
            if (g_stored.count(f[2]) != 0) {
                // Сервер сам відповідає клієнту DUPLICATE і не має надсилати
                // повтор. Захист: друга копія в events.csv не з'явиться.
                result = "BAD_REQUEST";
                diag("повторний STORE для " + f[2] + " відхилено");
            } else if (!store_event(f[2], f[3], f[4])) {
                result = "WRITE_FAILED";
            } else {
                g_stored.insert(f[2]);
                answer = "ACK;" + seq + ";" + f[2];
                result = "ACK";
            }
        } else {
            result = "BAD_REQUEST";
        }
    } else {
        result = "BAD_REQUEST";   // невідома команда або END з зайвими полями
    }

    if (answer.empty()) answer = "ERR;" + seq + ";" + result;

    // Спершу відповідь (менша затримка для сервера), потім журнал.
    const bool sent = reply(answer);
    g_journal.write("-", seq, cmd.empty() ? "-" : cmd, result, object);
    if (!sent) {
        diag("не вдалося надіслати відповідь серверу (pipe закрито)");
        return Step::ReplyLost;
    }
    return Step::Continue;
}

}  // namespace

int main(int argc, char** argv) {
    // Сервер міг завершитися: запис у закритий pipe дасть EPIPE, а не SIGPIPE.
    ::signal(SIGPIPE, SIG_IGN);
    // Ctrl+C у терміналі сервера надсилається всій групі процесів, тобто й нам.
    // Archive завершує сервер (END або EOF), тому SIGINT ігноруємо.
    ::signal(SIGINT, SIG_IGN);

    if (argc != 2 || argv[1][0] == '\0') {
        std::fprintf(stderr, "використання: %s <каталог_даних>\n", argv[0]);
        return 2;
    }
    const std::string dir = argv[1];
    const std::string pid = std::to_string(::getpid());

    if (!make_dirs(dir)) {
        diag("не вдалося створити каталог " + dir + ": " + std::strerror(errno));
        return 1;
    }
    if (!g_journal.open(dir + "/journal_archive.csv", "archive"))
        diag("не вдалося відкрити журнал; працюю без нього");

    // events.csv створюється заново при кожному запуску ("w" - O_TRUNC).
    g_events = std::fopen((dir + "/events.csv").c_str(), "we");
    if (!g_events || std::fputs("event_id,topic,value\n", g_events) < 0 ||
        std::fflush(g_events) != 0) {
        diag("не вдалося створити " + dir + "/events.csv: " + std::strerror(errno));
        g_journal.write("-", "-", "START", "WRITE_FAILED", "events.csv");
        return 1;   // READY не надіслано: сервер побачить EOF і позначить archive DEAD
    }

    if (!reply("READY;" + pid)) {
        diag("не вдалося надіслати READY");
        return 1;
    }
    g_journal.write("-", "-", "START", "READY", pid);
    diag("готовий, каталог даних: " + dir);

    proto::LineReader in(STDIN_FILENO, proto::MAX_REQUEST);
    std::string line;
    int code = 0;
    for (;;) {
        const proto::ReadStatus st = in.read_line(line, -1);   // -1: чекати без обмеження
        if (st == proto::ReadStatus::Ok) {
            const Step s = handle(line);
            if (s == Step::Continue) continue;
            if (s == Step::ReplyLost) code = 1;
            break;
        }
        if (st == proto::ReadStatus::Eof) {
            g_journal.write("-", "-", "EOF", "EXIT", "-");
            break;
        }
        if (st == proto::ReadStatus::TooLong) {
            // Межу рядка втрачено, продовжувати читання неможливо.
            diag("команда довша за 512 байтів; завершення");
            g_journal.write("-", "-", "READ", "TOO_LONG", "-");
            code = 2;
            break;
        }
        if (st == proto::ReadStatus::Error) {
            diag(std::string("помилка читання stdin: ") + std::strerror(errno));
            g_journal.write("-", "-", "READ", "ERROR", "-");
            code = 1;
            break;
        }
        // Timeout при -1 неможливий; просто читаємо далі.
    }

    if (std::fclose(g_events) != 0 && code == 0) code = 1;
    diag("завершення, код " + std::to_string(code));
    return code;
}
