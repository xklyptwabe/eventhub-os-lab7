// client/load.cpp — Чемерис Данило
//
// Тест навантаження T7 (методичка, розділ 14).
//
//   ./build/load --port 50707 --clients 5          # N = 1, 5 або 10 (запускати окремо)
//   необов'язково: --probes 50 (за замовчуванням 50), --csv results.csv
//
// Методика (по кроках розділу 14):
//   1. N потоків = N незалежних TCP-з'єднань з ID L1..LN; кожен робить HELLO.
//   2. БАР'ЄР 1: чекаємо, поки підключаться ВСІ. Лише тоді беремо CPU сервера
//      на початку й запускаємо годинник.
//   3. Кожен клієнт шле 50 PROBE з різними token; наступний — після відповіді.
//      RTT = монотонний годинник від початку send до отримання повного рядка.
//   4. БАР'ЄР 2: коли ВСІ закінчили — беремо CPU сервера в кінці та VmRSS
//      (до відключення клієнтів!). Лише потім клієнти надсилають QUIT.
//   HELLO і QUIT у вимірювання не входять. PID сервера беремо з відповіді HELLO.

#include "../common/protocol.h"
#include "../common/journal.h"
#include "../server/metrics.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/utsname.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <functional>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace {

using clk = std::chrono::steady_clock;      // монотонний годинник: не стрибає при зміні часу
constexpr int REQUEST_TIMEOUT_MS = 10000;   // README: чекати відповідь до 10 с

// ---------- результат одного клієнта ----------------------------------------
struct ClientResult {
    int ok = 0;                 // S
    int err = 0;                // E (помилка, тайм-аут, розрив, чужий token)
    double rtt_sum_ms = 0;      // сума RTT лише успішних
    double rtt_min_ms = 1e18;
    double rtt_max_ms = 0;
    clk::time_point finished{}; // момент отримання останньої відповіді
    long long server_pid = -1;
    std::string archive_pid;
    std::string note;           // перша помилка — для діагностики
};

// ---------- синхронізація потоків (два бар'єри) -----------------------------
struct Sync {
    std::mutex m;
    std::condition_variable cv;
    int ready = 0;              // скільки клієнтів завершили підключення (HELLO)
    bool go = false;            // команда "старт серії"
    int done = 0;               // скільки клієнтів завершили серію
    bool release = false;       // команда "вимірювання зроблено, можна QUIT"
};

int connect_loopback(int port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) return -1;
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    if (::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1 ||
        ::connect(fd, reinterpret_cast<const sockaddr*>(&addr), sizeof addr) < 0) {
        const int saved = errno;
        ::close(fd);
        errno = saved;
        return -1;
    }
    int one = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    return fd;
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

// ---------- один обмін "запит -> відповідь" ---------------------------------
enum class Ex { Got, Timeout, Closed, Bad };

const char* ex_text(Ex e) {
    switch (e) {
    case Ex::Got:     return "відповідь отримано";
    case Ex::Timeout: return "тайм-аут 10 с";
    case Ex::Closed:  return "з'єднання закрите/помилка I/O";
    case Ex::Bad:     return "некоректна відповідь";
    }
    return "?";
}

// Надсилає req_line (без LF), чекає RES з тим самим id (або RES;0 — "не зміг
// прочитати id"). Рядки EVT пропускає. rtt_ms — від початку send до повного рядка.
Ex exchange(int fd, proto::LineReader& rd, const std::string& req_line, unsigned long long id,
            std::vector<std::string>& reply, double& rtt_ms) {
    const auto t0 = clk::now();
    if (!proto::write_all(fd, req_line + "\n")) return Ex::Closed;
    for (;;) {
        const long long used =
            std::chrono::duration_cast<std::chrono::milliseconds>(clk::now() - t0).count();
        const long long left = REQUEST_TIMEOUT_MS - used;
        if (left <= 0) return Ex::Timeout;
        std::string line;
        const proto::ReadStatus st = rd.read_line(line, static_cast<int>(left));
        const auto t1 = clk::now();                // одразу після прийому рядка
        if (st == proto::ReadStatus::Timeout) return Ex::Timeout;
        if (st != proto::ReadStatus::Ok) return Ex::Closed;

        std::vector<std::string> f = proto::split(line);
        if (f[0] == "EVT") continue;               // подія — не відповідь
        if (f[0] == "RES" && f.size() >= 3) {
            unsigned long long rid = 0;
            if (parse_uint(f[1], rid) && (rid == id || rid == 0)) {
                rtt_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
                reply = std::move(f);
                return Ex::Got;
            }
        }
        return Ex::Bad;
    }
}

// ---------- потік одного клієнта --------------------------------------------
void worker(int idx, int port, int probes, Sync& s, ClientResult& r) {
    const std::string id = "L" + std::to_string(idx);

    // Журнал: свій файл на клієнта. Пишемо лише ПОЗА вимірюваною серією, щоб
    // flush на диск не псував RTT і пропускну здатність (кожен PROBE залогує сервер).
    Journal j;
    const bool jok = j.open("data/journal_client_" + id + ".csv", "load");
    auto jlog = [&](const std::string& req, const std::string& op, const std::string& res,
                    const std::string& obj = "-") {
        if (jok) j.write(id, req, op, res, obj);
    };

    // --- підключення + HELLO (не входить у вимірювання) ---
    const int fd = connect_loopback(port);
    proto::LineReader rd(fd, proto::MAX_REPLY);    // при fd < 0 не використовується
    bool alive = false;
    if (fd < 0) {
        r.note = std::string("connect: ") + std::strerror(errno);
        jlog("-", "CONNECT", "FAILED");
    } else {
        std::vector<std::string> rep;
        double rtt = 0;
        const Ex e = exchange(fd, rd, "REQ;1;" + id + ";HELLO", 1, rep, rtt);
        if (e == Ex::Got && rep.size() >= 5 && rep[2] == "OK") {
            alive = true;
            r.server_pid = std::atoll(rep[3].c_str());
            r.archive_pid = rep[4];
            jlog("1", "HELLO", "OK", rep[3]);
        } else {
            r.note = std::string("HELLO: ") + (e == Ex::Got ? proto::join(rep) : ex_text(e));
            jlog("1", "HELLO", "FAILED");
        }
    }

    // --- БАР'ЄР 1: сигналізуємо "я готовий" і чекаємо команду "старт" ---
    {
        std::unique_lock<std::mutex> lk(s.m);
        ++s.ready;
        s.cv.notify_all();
        s.cv.wait(lk, [&] { return s.go; });
    }

    // --- вимірювана серія: probes запитів, кожен — після відповіді на попередній ---
    for (int k = 1; k <= probes; ++k) {
        if (!alive) { ++r.err; continue; }         // клієнт "випав": решта — помилки (S+E=50*N)
        const unsigned long long req_id = static_cast<unsigned long long>(k) + 1;  // 1 — HELLO
        const std::string token = id + "-" + std::to_string(k);   // унікальний, [A-Za-z0-9_-]
        std::vector<std::string> rep;
        double rtt = 0;
        const Ex e = exchange(fd, rd,
                              "REQ;" + std::to_string(req_id) + ";" + id + ";PROBE;" + token,
                              req_id, rep, rtt);
        if (e == Ex::Got && rep.size() >= 4 && rep[2] == "OK" && rep[3] == token) {
            ++r.ok;
            r.rtt_sum_ms += rtt;
            r.rtt_min_ms = std::min(r.rtt_min_ms, rtt);
            r.rtt_max_ms = std::max(r.rtt_max_ms, rtt);
        } else {
            ++r.err;
            if (r.note.empty())
                r.note = "PROBE " + token + ": " +
                         (e == Ex::Got ? proto::join(rep) : ex_text(e));
            // ERR від сервера (наприклад HELPER_ERROR) — з'єднання ще узгоджене, йдемо далі.
            // Тайм-аут/розрив/чужа відповідь — потік байтів уже не вірити.
            if (e != Ex::Got) alive = false;
        }
    }
    r.finished = clk::now();

    // --- БАР'ЄР 2: серія завершена; чекаємо, поки main зніме CPU та RSS ---
    {
        std::unique_lock<std::mutex> lk(s.m);
        ++s.done;
        s.cv.notify_all();
        s.cv.wait(lk, [&] { return s.release; });
    }

    // --- після вимірювання: журнал і коректне завершення (не входить у T) ---
    jlog("-", "PROBE_SERIES", "S=" + std::to_string(r.ok) + "/E=" + std::to_string(r.err));
    if (alive) {
        std::vector<std::string> rep;
        double rtt = 0;
        const unsigned long long qid = static_cast<unsigned long long>(probes) + 2;
        const Ex e = exchange(fd, rd, "REQ;" + std::to_string(qid) + ";" + id + ";QUIT", qid,
                              rep, rtt);
        jlog(std::to_string(qid), "QUIT", e == Ex::Got ? "OK" : "NO_REPLY");
    }
    if (fd >= 0) {
        ::shutdown(fd, SHUT_RDWR);
        ::close(fd);
    }
}

// ---------- опис середовища (методичка, розд. 14, п. 1) ---------------------
std::string proc_value(const char* path, const std::string& key) {
    std::ifstream f(path);
    std::string line;
    while (std::getline(f, line)) {
        if (line.compare(0, key.size(), key) == 0) {
            const std::size_t p = line.find(':');
            if (p == std::string::npos) continue;
            std::size_t b = line.find_first_not_of(" \t", p + 1);
            return b == std::string::npos ? "" : line.substr(b);
        }
    }
    return "?";
}

bool file_contains(const char* path, const std::string& needle) {
    std::ifstream f(path);
    std::string line;
    while (std::getline(f, line))
        if (line.find(needle) != std::string::npos) return true;
    return false;
}

void print_environment() {
    utsname u{};
    ::uname(&u);
    std::string env = "нативне";
    if (file_contains("/proc/version", "icrosoft")) env = "WSL";
    else if (file_contains("/proc/cpuinfo", " hypervisor")) env = "віртуальна машина";
    std::cout << "Середовище : " << u.sysname << " " << u.release << " (" << env << ")\n"
              << "CPU        : " << proc_value("/proc/cpuinfo", "model name") << ", потоків: "
              << std::thread::hardware_concurrency() << "\n"
              << "RAM        : " << proc_value("/proc/meminfo", "MemTotal") << "\n"
              << "Компілятор : g++ " << __VERSION__
#ifdef __OPTIMIZE__
              << ", оптимізація УВІМКНЕНА (-O2 або вище)\n";
#else
              << ", УВАГА: оптимізацію вимкнено, збирайте з -O2\n";
#endif
}

void usage(const char* prog) {
    std::cerr << "Використання: " << prog
              << " --port <порт> --clients <1..10> [--probes 50] [--csv файл]\n";
}

}  // namespace

int main(int argc, char** argv) {
    int port = 0, clients = 0, probes = 50;
    std::string csv_path;
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        char* end = nullptr;
        if (a == "--port" && i + 1 < argc) {
            const long v = std::strtol(argv[++i], &end, 10);
            if (*end != '\0' || v < 1 || v > 65535) { usage(argv[0]); return 2; }
            port = static_cast<int>(v);
        } else if (a == "--clients" && i + 1 < argc) {
            const long v = std::strtol(argv[++i], &end, 10);
            if (*end != '\0' || v < 1 || v > 10) {   // допустимі ID: L1..L10
                std::cerr << "--clients має бути від 1 до 10 (ID L1..L10)\n";
                return 2;
            }
            clients = static_cast<int>(v);
        } else if (a == "--probes" && i + 1 < argc) {
            const long v = std::strtol(argv[++i], &end, 10);
            if (*end != '\0' || v < 1 || v > 100000) { usage(argv[0]); return 2; }
            probes = static_cast<int>(v);
        } else if (a == "--csv" && i + 1 < argc) {
            csv_path = argv[++i];
        } else {
            usage(argv[0]);
            return 2;
        }
    }
    if (port == 0 || clients == 0) { usage(argv[0]); return 2; }

    std::signal(SIGPIPE, SIG_IGN);
    ::mkdir("data", 0755);

    std::cout << "=== T7: N=" << clients << ", по " << probes << " PROBE на клієнта ===\n";
    print_environment();

    std::vector<ClientResult> res(static_cast<std::size_t>(clients));
    Sync s;
    std::vector<std::thread> threads;
    for (int i = 0; i < clients; ++i)
        threads.emplace_back(worker, i + 1, port, probes, std::ref(s),
                             std::ref(res[static_cast<std::size_t>(i)]));

    // --- БАР'ЄР 1 (сторона main): чекаємо, поки всі підключені ---
    {
        std::unique_lock<std::mutex> lk(s.m);
        s.cv.wait(lk, [&] { return s.ready == clients; });
    }
    long long server_pid = -1;
    for (const auto& r : res)
        if (r.server_pid > 0) { server_pid = r.server_pid; break; }

    const long long cpu0 = server_pid > 0 ? process_cpu_ns(static_cast<pid_t>(server_pid)) : -1;
    const auto t0 = clk::now();                    // початок відліку T
    {
        std::lock_guard<std::mutex> lk(s.m);
        s.go = true;
    }
    s.cv.notify_all();

    // --- БАР'ЄР 2 (сторона main): чекаємо кінець серій, знімаємо CPU і RSS ---
    {
        std::unique_lock<std::mutex> lk(s.m);
        s.cv.wait(lk, [&] { return s.done == clients; });
    }
    const long long cpu1 = server_pid > 0 ? process_cpu_ns(static_cast<pid_t>(server_pid)) : -1;
    const long rss_kb = server_pid > 0 ? process_rss_kb(static_cast<pid_t>(server_pid)) : -1;
    {
        std::lock_guard<std::mutex> lk(s.m);
        s.release = true;                          // тепер клієнти можуть відключатися
    }
    s.cv.notify_all();
    for (auto& t : threads) t.join();

    // --- підсумки ---
    int S = 0, E = 0;
    double rtt_sum = 0, rtt_min = 1e18, rtt_max = 0;
    clk::time_point t_end = t0;
    for (const auto& r : res) {
        S += r.ok;
        E += r.err;
        rtt_sum += r.rtt_sum_ms;
        rtt_min = std::min(rtt_min, r.rtt_min_ms);
        rtt_max = std::max(rtt_max, r.rtt_max_ms);
        if (r.finished > t_end) t_end = r.finished;
    }
    const double T = std::chrono::duration<double>(t_end - t0).count();   // секунди
    const double rtt_avg = S > 0 ? rtt_sum / S : -1;                      // лише успішні
    const double thr = T > 0 ? S / T : -1;                                // S/T, зап./с
    const double cpu_ms = (cpu0 >= 0 && cpu1 >= 0) ? (cpu1 - cpu0) / 1e6 : -1;
    const double cpu_pct = (cpu_ms >= 0 && T > 0) ? 100.0 * (cpu_ms / 1000.0) / T : -1;

    std::cout << "\nPID сервера: " << server_pid << ", PID archive: "
              << (res[0].archive_pid.empty() ? "?" : res[0].archive_pid)
              << ", PID load: " << ::getpid() << "\n\n";
    for (int i = 0; i < clients; ++i) {
        const auto& r = res[static_cast<std::size_t>(i)];
        std::cout << "  L" << (i + 1) << ": S/E=" << r.ok << "/" << r.err;
        if (!r.note.empty()) std::cout << "   перша помилка: " << r.note;
        std::cout << "\n";
    }
    if (S + E != probes * clients)
        std::cout << "УВАГА: S+E=" << (S + E) << " != " << probes * clients << "\n";

    char b[64];
    auto num = [&](double v, const char* fmt) {
        if (v < 0) return std::string("н/д");
        std::snprintf(b, sizeof b, fmt, v);
        return std::string(b);
    };
    std::cout << "\nS/E          = " << S << "/" << E << "\n"
              << "T, с         = " << num(T, "%.3f") << "\n"
              << "RTT сер., мс = " << num(rtt_avg, "%.3f") << "  (min "
              << num(S > 0 ? rtt_min : -1, "%.3f") << ", max " << num(S > 0 ? rtt_max : -1, "%.3f")
              << ")\n"
              << "S/T, зап./с  = " << num(thr, "%.1f") << "\n"
              << "CPU, мс      = " << num(cpu_ms, "%.1f") << "  (CPU% = " << num(cpu_pct, "%.1f")
              << ")\n"
              << "RAM, КБ      = " << (rss_kb >= 0 ? std::to_string(rss_kb) : "н/д") << "\n\n"
              << "Рядок для таблиці 19:\n"
              << "| " << clients << " | " << S << "/" << E << " | " << num(T, "%.3f") << " | "
              << num(rtt_avg, "%.3f") << " | " << num(thr, "%.1f") << " | "
              << num(cpu_ms, "%.1f") << " | " << (rss_kb >= 0 ? std::to_string(rss_kb) : "н/д")
              << " |\n";

    if (!csv_path.empty()) {
        std::FILE* f = std::fopen(csv_path.c_str(), "a");
        if (!f) {
            std::cerr << "не вдалося відкрити " << csv_path << ": " << std::strerror(errno) << "\n";
        } else {
            std::fseek(f, 0, SEEK_END);
            if (std::ftell(f) == 0)
                std::fputs("N,S,E,T_s,rtt_avg_ms,rtt_min_ms,rtt_max_ms,S_per_T,cpu_ms,rss_kb\n", f);
            std::fprintf(f, "%d,%d,%d,%.3f,%.3f,%.3f,%.3f,%.1f,%.1f,%ld\n", clients, S, E, T,
                         rtt_avg, S > 0 ? rtt_min : -1.0, S > 0 ? rtt_max : -1.0, thr, cpu_ms,
                         rss_kb);
            std::fclose(f);
        }
    }
    return E == 0 ? 0 : 1;
}
