// client/client.cpp — Чемерис Данило
//
// Консольний клієнт EventHub (README, розділи 4, 6, 7).
//
//   ./build/client --port 50707 --id A
//
// Два потоки:
//   * головний — читає команди з консолі, будує REQ, пише в сокет
//     (він ЄДИНИЙ писач у сокет -> окремий mutex запису клієнту не потрібен);
//   * читач    — безперервно читає сокет: RES передає головному потоку,
//     EVT друкує одразу (події можуть прийти будь-коли, навіть без вводу).
//
// Правила: не більше одного незавершеного запиту; відповідь чекаємо до 10 с;
// після тайм-ауту результат вважається НЕВІДОМИМ і запит не повторюється.
//
// Висновок: stdout — відповіді й події; stderr — діагностика (README, розд. 2).

#include "../common/protocol.h"
#include "../common/journal.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstdlib>
#include <functional>
#include <cstring>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace {

constexpr int REQUEST_TIMEOUT_MS = 10000;          // README: чекати відповідь до 10 с
constexpr int POLL_SLICE_MS = 200;                 // як часто перевіряємо прапорці
constexpr std::size_t MAX_CONSOLE_LINE = 65536;    // щоб можна було перевірити "рядок > 512"

// ---------- Ctrl+C ----------------------------------------------------------
// У обробнику сигналу можна лише ставити прапорець (async-signal-safe).
volatile std::sig_atomic_t g_sigint = 0;
void on_sigint(int) { g_sigint = 1; }

// ---------- глобальний стан (лише те, що потрібне обом потокам) --------------
std::mutex g_out_mutex;      // щоб рядки двох потоків не перемішувались у консолі
std::string g_id;            // мій client_id
Journal g_journal;           // сам потокобезпечний (README, розд. 8)
bool g_journal_ok = false;   // виставляється до старту потоків

void out_line(const std::string& s) {
    std::lock_guard<std::mutex> lk(g_out_mutex);
    std::cout << s << std::endl;                   // endl = '\n' + flush
}

void diag(const std::string& s) {
    std::lock_guard<std::mutex> lk(g_out_mutex);
    std::cerr << "[client " << g_id << "] " << s << std::endl;
}

// Журнал — CSV через кому, тому коми/лапки/переноси у значеннях замінюємо.
std::string csv_safe(std::string s) {
    for (char& ch : s)
        if (ch == ',' || ch == '"' || ch == '\n' || ch == '\r') ch = '_';
    return s.empty() ? "-" : s;
}

void jlog(const std::string& request_or_event, const std::string& operation,
          const std::string& result, const std::string& object_id = "-") {
    if (!g_journal_ok) return;
    g_journal.write(csv_safe(g_id), csv_safe(request_or_event), csv_safe(operation),
                    csv_safe(result), csv_safe(object_id));
}

bool parse_uint(const std::string& s, unsigned long long& v) {
    if (s.empty() || s.size() > 18) return false;
    v = 0;
    for (char ch : s) {
        if (ch < '0' || ch > '9') return false;
        v = v * 10 + static_cast<unsigned long long>(ch - '0');
    }
    return true;
}

std::vector<std::string> split_ws(const std::string& line) {
    std::istringstream is(line);
    std::vector<std::string> out;
    std::string tok;
    while (is >> tok) out.push_back(tok);
    return out;
}

// ---------- з'єднання -------------------------------------------------------
int connect_loopback(int port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) return -1;
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    if (::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1 ||
        ::connect(fd, reinterpret_cast<const sockaddr*>(&addr), sizeof addr) < 0) {
        const int saved = errno;                   // close() може змінити errno
        ::close(fd);
        errno = saved;
        return -1;
    }
    // Запит і відповідь короткі: вимикаємо алгоритм Нейгла, щоб не додавати
    // затримку до RTT.
    int one = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    return fd;
}

// Усе, що розділяють головний потік і читач, + синхронізація між ними.
struct Conn {
    int fd;
    proto::LineReader reader;                      // ним користується лише читач
    std::atomic<bool> stop{false};                 // "читачу: завершуйся"

    std::mutex m;                                  // захищає все нижче
    std::condition_variable cv;
    bool has_pending = false;                      // чекаємо відповідь на pending_id
    unsigned long long pending_id = 0;
    bool reply_ready = false;
    std::vector<std::string> reply;                // розібраний RES
    bool closed = false;                           // з'єднання втрачено
    std::string close_reason;
    bool quitting = false;                         // ми самі завершуємо (QUIT)

    explicit Conn(int f) : fd(f), reader(f, proto::MAX_REPLY) {}
};

void mark_closed(Conn& c, const std::string& reason) {
    bool announce = false;
    {
        std::lock_guard<std::mutex> lk(c.m);
        if (!c.closed) {
            c.closed = true;
            c.close_reason = reason;
            announce = !c.quitting;                // після QUIT закриття — норма
        }
    }
    c.cv.notify_all();                             // розбудити головний потік
    if (announce) {
        diag("з'єднання закрито: " + reason);
        jlog("-", "DISCONNECT", reason);
    }
}

bool is_closed(Conn& c) {
    std::lock_guard<std::mutex> lk(c.m);
    return c.closed;
}

// Один отриманий рядок від сервера. Викликається лише потоком-читачем.
void handle_line(Conn& c, const std::string& line) {
    out_line("<< " + line);
    const std::vector<std::string> f = proto::split(line);

    if (f[0] == "EVT") {                           // EVT;EVENT;<event_id>;<topic>;<value>
        const bool well_formed = (f.size() == 5 && f[1] == "EVENT");
        jlog("EVENT", "EVT", well_formed ? "RECEIVED" : "MALFORMED",
             f.size() >= 3 ? f[2] : "-");
        return;
    }

    if (f[0] == "RES" && f.size() >= 3) {          // RES;<id>;OK|ERR;...
        unsigned long long id = 0;
        if (parse_uint(f[1], id)) {
            bool matched = false;
            {
                std::lock_guard<std::mutex> lk(c.m);
                // id == 0 — спеціальна відповідь "RES;0;ERR;BAD_REQUEST", коли
                // сервер не зміг прочитати request_id (наприклад, запит > 512 Б).
                // Оскільки в нас лише один незавершений запит — це відповідь на нього.
                if (c.has_pending && (id == c.pending_id || id == 0)) {
                    c.reply = f;
                    c.reply_ready = true;
                    c.has_pending = false;
                    matched = true;
                }
            }
            if (matched) {
                c.cv.notify_all();
                return;
            }
            // Запізніла відповідь (після тайм-ауту) або зайва.
            diag("відповідь без очікуваного запиту (запізніла?): " + line);
            jlog(f[1], "RES", "LATE_OR_UNEXPECTED");
            return;
        }
    }

    diag("незрозумілий рядок від сервера, ігнорую: " + line);
    jlog("-", "UNKNOWN_LINE", "IGNORED");
}

void reader_loop(Conn& c) {
    std::string line;
    while (!c.stop) {
        const proto::ReadStatus st = c.reader.read_line(line, POLL_SLICE_MS);
        switch (st) {
        case proto::ReadStatus::Timeout:
            continue;                              // перевіряємо c.stop і читаємо далі
        case proto::ReadStatus::Ok:
            handle_line(c, line);
            continue;
        // Якщо stop вже виставлено, то сокет закрили МИ (finish() викликає
        // shutdown()), і EOF тут — наслідок власного закриття, а не подія сервера.
        case proto::ReadStatus::Eof:
            if (!c.stop) mark_closed(c, "сервер закрив з'єднання (EOF)");
            return;
        case proto::ReadStatus::TooLong:
            if (!c.stop) mark_closed(c, "рядок від сервера довший за 4096 байтів");
            return;
        case proto::ReadStatus::Error:
            if (!c.stop)
                mark_closed(c, std::string("помилка читання сокета: ") + std::strerror(errno));
            return;
        }
    }
}

// ---------- відправка запиту та очікування відповіді ------------------------
enum class Outcome { Reply, Timeout, SendFailed, ConnLost, Interrupted };

struct Result {
    Outcome outcome;
    std::vector<std::string> reply;                // заповнене лише при Outcome::Reply
};

// op_args = {OP, arg1, arg2, ...}. Викликається лише з головного потоку.
Result send_request(Conn& c, unsigned long long id, const std::vector<std::string>& op_args) {
    std::vector<std::string> fields{"REQ", std::to_string(id), g_id};
    fields.insert(fields.end(), op_args.begin(), op_args.end());
    const std::string line = proto::join(fields);

    {   // Спершу реєструємо "я чекаю відповідь на id", ПОТІМ пишемо в сокет —
        // інакше швидка відповідь могла б прийти до того, як читач про неї "знає".
        std::lock_guard<std::mutex> lk(c.m);
        if (c.closed) return {Outcome::ConnLost, {}};
        c.has_pending = true;
        c.pending_id = id;
        c.reply_ready = false;
        c.reply.clear();
    }

    out_line(">> " + line);
    if (!proto::write_all(c.fd, line + "\n")) {
        std::lock_guard<std::mutex> lk(c.m);
        c.has_pending = false;
        return {Outcome::SendFailed, {}};
    }

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(REQUEST_TIMEOUT_MS);
    std::unique_lock<std::mutex> lk(c.m);
    // Чекаємо на умовній змінній (а не sleep): прокидаємось одразу, коли читач
    // поклав відповідь, або коли з'єднання закрилось. Крок 100 мс — щоб помітити Ctrl+C.
    while (!c.reply_ready && !c.closed && !g_sigint) {
        if (std::chrono::steady_clock::now() >= deadline) break;
        c.cv.wait_for(lk, std::chrono::milliseconds(100));
    }
    c.has_pending = false;
    if (c.reply_ready) return {Outcome::Reply, c.reply};
    if (g_sigint) return {Outcome::Interrupted, {}};
    if (c.closed) return {Outcome::ConnLost, {}};
    return {Outcome::Timeout, {}};
}

std::string result_code(const Result& r) {
    switch (r.outcome) {
    case Outcome::Reply: {
        const auto& f = r.reply;
        if (f.size() >= 3 && f[2] == "OK") return "OK";
        if (f.size() >= 4 && f[2] == "ERR") return "ERR:" + f[3];
        return "BAD_RESPONSE";
    }
    case Outcome::Timeout:     return "TIMEOUT";
    case Outcome::SendFailed:  return "SEND_FAILED";
    case Outcome::ConnLost:    return "CONNECTION_LOST";
    case Outcome::Interrupted: return "INTERRUPTED";
    }
    return "?";
}

void explain_failure(Outcome o, const std::string& op) {
    switch (o) {
    case Outcome::Timeout:
        diag("ТАЙМ-АУТ 10 с: результат " + op + " НЕВІДОМИЙ. Запит не повторюється автоматично.");
        break;
    case Outcome::ConnLost:
        diag("з'єднання втрачено до відповіді: результат " + op + " НЕВІДОМИЙ.");
        break;
    case Outcome::SendFailed:
        diag("не вдалося надіслати " + op + " (з'єднання розірвано).");
        break;
    default:
        break;
    }
}

enum class Next { Continue, Quit, Broken };

// tokens = слова з консолі: tokens[0] — операція, далі аргументи.
// Нічого не перевіряємо й не змінюємо: помилки повертає сервер (README, розд. 4).
Next run_command(Conn& c, unsigned long long id, const std::vector<std::string>& tokens) {
    const std::string& op = tokens[0];
    const bool is_quit = (op == "QUIT");
    if (is_quit) {
        std::lock_guard<std::mutex> lk(c.m);
        c.quitting = true;                         // EOF, що настане після BYE, — не помилка
    }

    const Result r = send_request(c, id, tokens);
    jlog(std::to_string(id), op, result_code(r), tokens.size() > 1 ? tokens[1] : "-");
    if (r.outcome != Outcome::Reply) explain_failure(r.outcome, op);

    const bool bye = r.outcome == Outcome::Reply && r.reply.size() >= 4 &&
                     r.reply[2] == "OK" && r.reply[3] == "BYE";
    if (is_quit && !bye) {
        std::lock_guard<std::mutex> lk(c.m);
        c.quitting = false;                        // QUIT не вдався — сеанс триває
    }

    if (bye) return Next::Quit;
    if (r.outcome == Outcome::SendFailed) {
        mark_closed(c, "помилка запису в сокет");
        return Next::Broken;
    }
    if (r.outcome == Outcome::ConnLost || r.outcome == Outcome::Interrupted)
        return Next::Broken;
    return Next::Continue;
}

void usage(const char* prog) {
    std::cerr << "Використання: " << prog << " --port <порт> --id <client_id>\n"
              << "Приклад:      " << prog << " --port 50707 --id A\n";
}

bool safe_id_for_filename(const std::string& id) {
    if (id.empty() || id.size() > 16) return false;
    for (char ch : id) {
        const bool ok = (ch >= '0' && ch <= '9') || (ch >= 'A' && ch <= 'Z') ||
                        (ch >= 'a' && ch <= 'z') || ch == '_' || ch == '-';
        if (!ok) return false;
    }
    return true;
}

}  // namespace

int main(int argc, char** argv) {
    int port = 0;
    std::string id;
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        if (a == "--port" && i + 1 < argc) {
            char* end = nullptr;
            const long v = std::strtol(argv[++i], &end, 10);
            if (*end != '\0' || v < 1 || v > 65535) { usage(argv[0]); return 2; }
            port = static_cast<int>(v);
        } else if (a == "--id" && i + 1 < argc) {
            id = argv[++i];
        } else {
            usage(argv[0]);
            return 2;
        }
    }
    // Тут лише захист імені файла журналу. Чи є id допустимим (A, B, C, L1..L10),
    // вирішує сервер і поверне BAD_REQUEST.
    if (port == 0 || !safe_id_for_filename(id)) { usage(argv[0]); return 2; }
    g_id = id;

    std::signal(SIGPIPE, SIG_IGN);                 // README: кожна програма ігнорує SIGPIPE
    struct sigaction sa{};
    sa.sa_handler = on_sigint;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;                               // без SA_RESTART: poll() переривається
    ::sigaction(SIGINT, &sa, nullptr);

    ::mkdir("data", 0755);                         // EEXIST — не помилка
    g_journal_ok = g_journal.open("data/journal_client_" + id + ".csv", "client");
    if (!g_journal_ok) diag("не вдалося відкрити журнал; працюю без нього");

    const int fd = connect_loopback(port);
    if (fd < 0) {
        diag(std::string("не вдалося підключитися до 127.0.0.1:") + std::to_string(port) +
             ": " + std::strerror(errno));
        jlog("-", "CONNECT", "FAILED");
        return 1;
    }
    jlog("-", "CONNECT", "OK", std::to_string(port));

    Conn conn(fd);
    std::thread reader(reader_loop, std::ref(conn));

    // Фініш: зупинити читача, закрити сокет. shutdown() будить poll() читача
    // одразу й відправляє серверу FIN (для T5 — "розрив без QUIT").
    auto finish = [&](const std::string& reason, int code) {
        conn.stop = true;
        ::shutdown(fd, SHUT_RDWR);
        reader.join();
        ::close(fd);
        jlog("-", "EXIT", reason);
        return code;
    };

    // HELLO надсилаємо самі (README, розд. 4). request_id = 1.
    const Result hello = send_request(conn, 1, {"HELLO"});
    jlog("1", "HELLO", result_code(hello));
    if (hello.outcome != Outcome::Reply || hello.reply.size() < 5 || hello.reply[2] != "OK") {
        if (hello.outcome != Outcome::Reply) explain_failure(hello.outcome, "HELLO");
        else diag("сервер відхилив HELLO: " + proto::join(hello.reply));
        return finish("HELLO_FAILED", 1);
    }
    out_line("Підключено як " + id + ": server PID=" + hello.reply[3] +
             ", archive PID=" + hello.reply[4] + ", client PID=" + std::to_string(::getpid()));

    // Основний цикл: команда -> REQ -> відповідь. stdin читаємо тим самим LineReader
    // з таймаутом 200 мс, щоб між командами помічати Ctrl+C і закриття з'єднання.
    proto::LineReader console(STDIN_FILENO, MAX_CONSOLE_LINE);
    unsigned long long next_id = 2;
    std::string reason = "QUIT";
    int code = 0;
    for (;;) {
        if (g_sigint) {
            diag("Ctrl+C: закриваю з'єднання БЕЗ QUIT");
            reason = "SIGINT"; code = 130; break;
        }
        if (is_closed(conn)) { reason = "SERVER_CLOSED"; code = 1; break; }

        std::string line;
        const proto::ReadStatus st = console.read_line(line, POLL_SLICE_MS);
        if (st == proto::ReadStatus::Timeout) continue;
        if (st == proto::ReadStatus::Eof) {        // Ctrl+D або кінець скрипта
            reason = "STDIN_EOF";
            run_command(conn, next_id++, {"QUIT"});   // коректне завершення
            break;
        }
        if (st != proto::ReadStatus::Ok) {
            diag("помилка читання консолі або рядок завеликий");
            reason = "STDIN_ERROR"; code = 1; break;
        }

        const std::vector<std::string> tokens = split_ws(line);
        if (tokens.empty()) continue;
        const Next n = run_command(conn, next_id++, tokens);
        if (n == Next::Quit) { reason = "QUIT"; break; }
        if (n == Next::Broken) {
            reason = g_sigint ? "SIGINT" : "CONNECTION_LOST";
            code = g_sigint ? 130 : 1;
            break;
        }
    }
    return finish(reason, code);
}
