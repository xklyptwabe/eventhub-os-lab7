// EventHub: сервер (Broker). Лабораторна робота №7, варіант 1. Контракт — README.md.
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>
#include <poll.h>

#include <atomic>
#include <cctype>
#include <cerrno>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "../common/journal.h"
#include "../common/protocol.h"

namespace {

constexpr std::size_t MAX_CONNECTIONS = 20;
constexpr std::size_t MAX_EVENTS = 1000;
constexpr int ARCHIVE_TIMEOUT_MS = 5000;
constexpr int SEND_TIMEOUT_SEC = 2;

struct Client {
    int fd = -1;
    std::string id;                // порожній, доки не було HELLO
    std::set<std::string> topics;  // захищено g_state_mu
    long last_request = 0;         // лише потік цього клієнта
    std::mutex write_mu;           // один писач на сокет
    bool closed = false;           // захищено write_mu
};
using ClientPtr = std::shared_ptr<Client>;

// --- прикладний стан ---
std::mutex g_state_mu;
std::set<ClientPtr> g_connections;
std::map<std::string, ClientPtr> g_by_id;
std::set<std::string> g_event_ids;
std::map<std::string, int> g_counts{{"TEMP", 0}, {"BUILD", 0}};
std::condition_variable g_no_clients;

std::mutex g_publish_mu;  // порядок: PUB, SUB, UNSUB по черзі
Journal g_journal;
std::atomic<bool> g_stop{false};

// --- допоміжний процес ---
struct Archive {
    std::mutex mu;  // один обмін одночасно
    pid_t pid = -1;
    int to = -1;    // pipe команд (пишемо)
    int from = -1;  // pipe відповідей (читаємо)
    std::unique_ptr<proto::LineReader> reader;
    bool alive = false;
    long seq = 0;
} g_archive;

void on_signal(int) { g_stop = true; }

// Прибирає з тексту клієнта символи, що зламали б CSV.
std::string clean(const std::string& text) {
    std::string out = text.substr(0, 32);
    for (char& c : out)
        if (c == ',' || c == '"' || static_cast<unsigned char>(c) < 32) c = '_';
    return out.empty() ? "-" : out;
}

// 1..max_len символів [A-Za-z0-9_-] (та '.' для value).
bool valid_word(const std::string& s, std::size_t max_len, bool allow_dot) {
    if (s.empty() || s.size() > max_len) return false;
    for (unsigned char c : s)
        if (!(std::isalnum(c) || c == '_' || c == '-' || (allow_dot && c == '.'))) return false;
    return true;
}

bool valid_client_id(const std::string& id) {
    if (id == "A" || id == "B" || id == "C") return true;
    for (int i = 1; i <= 10; ++i)
        if (id == "L" + std::to_string(i)) return true;
    return false;
}

bool valid_topic(const std::string& t) { return t == "TEMP" || t == "BUILD"; }

void close_fd(int& fd) {
    if (fd >= 0) close(fd);
    fd = -1;
}

// Викликати під g_archive.mu.
void archive_lost(const char* reason) {
    g_archive.alive = false;
    close_fd(g_archive.to);
    close_fd(g_archive.from);
    int status = 0;
    kill(g_archive.pid, SIGKILL);  // власний дочірній процес
    waitpid(g_archive.pid, &status, 0);
    std::fprintf(stderr, "[server] archive (PID %d) втрачено: %s\n", g_archive.pid, reason);
    g_journal.write("-", "ARCHIVE", "LOST", reason);
}

// Надсилає команду archive і чекає ACK з тим самим seq та значенням.
bool archive_call(const std::string& command, const std::vector<std::string>& args) {
    std::lock_guard<std::mutex> lock(g_archive.mu);
    if (!g_archive.alive) return false;

    const std::string seq = std::to_string(++g_archive.seq);
    std::vector<std::string> fields{command, seq};
    fields.insert(fields.end(), args.begin(), args.end());

    if (!proto::write_all(g_archive.to, proto::join(fields) + "\n")) {
        archive_lost("WRITE_FAILED");
        return false;
    }
    std::string line;
    const proto::ReadStatus st = g_archive.reader->read_line(line, ARCHIVE_TIMEOUT_MS);
    if (st != proto::ReadStatus::Ok) {
        archive_lost(st == proto::ReadStatus::Timeout ? "TIMEOUT" : "EOF");
        return false;
    }
    const std::vector<std::string> reply = proto::split(line);
    if (reply.size() == 3 && reply[1] == seq) {
        if (reply[0] == "ACK" && reply[2] == args[0]) return true;
        if (reply[0] == "ERR") return false;  // archive живий, але не виконав
    }
    archive_lost("BAD_REPLY");
    return false;
}

// Створює два pipe, запускає archive та чекає READY.
bool start_archive(const char* path, const char* data_dir) {
    int command[2], reply[2];
    if (pipe2(command, O_CLOEXEC) == -1) {
        std::perror("pipe2");
        return false;
    }
    if (pipe2(reply, O_CLOEXEC) == -1) {
        std::perror("pipe2");
        close(command[0]);
        close(command[1]);
        return false;
    }
    const pid_t pid = fork();
    if (pid == -1) {
        std::perror("fork");
        close(command[0]);
        close(command[1]);
        close(reply[0]);
        close(reply[1]);
        return false;
    }
    if (pid == 0) {
        setpgid(0, 0);  // щоб Ctrl+C у терміналі не вбив archive раніше за END
        if (dup2(command[0], STDIN_FILENO) == -1 || dup2(reply[1], STDOUT_FILENO) == -1) _exit(126);
        execl(path, "archive", data_dir, static_cast<char*>(nullptr));
        _exit(127);  // exec повертається лише при помилці
    }
    close(command[0]);
    close(reply[1]);
    g_archive.pid = pid;
    g_archive.to = command[1];
    g_archive.from = reply[0];
    g_archive.reader = std::make_unique<proto::LineReader>(g_archive.from, proto::MAX_REQUEST);

    std::string line;
    if (g_archive.reader->read_line(line, ARCHIVE_TIMEOUT_MS) != proto::ReadStatus::Ok ||
        line.rfind("READY;", 0) != 0) {
        std::fprintf(stderr, "[server] archive не відповів READY (%s)\n", path);
        kill(pid, SIGKILL);
        waitpid(pid, nullptr, 0);
        return false;
    }
    g_archive.alive = true;
    return true;
}

void stop_archive() {
    std::lock_guard<std::mutex> lock(g_archive.mu);
    if (!g_archive.alive) return;
    proto::write_all(g_archive.to, "END\n");
    close_fd(g_archive.to);  // EOF на stdin archive
    int status = 0;
    pid_t done = 0;
    for (int i = 0; i < 50 && done == 0; ++i) {  // до 5 с
        done = waitpid(g_archive.pid, &status, WNOHANG);
        if (done == 0) usleep(100000);
    }
    if (done == 0) {
        kill(g_archive.pid, SIGKILL);
        waitpid(g_archive.pid, &status, 0);
    }
    close_fd(g_archive.from);
    g_archive.alive = false;
    const int code = WIFEXITED(status) ? WEXITSTATUS(status) : -1;
    std::fprintf(stderr, "[server] archive завершено, код %d\n", code);
    g_journal.write("-", "ARCHIVE", "END", "exit=" + std::to_string(code));
}

// Надсилає один рядок. Повільного або зниклого клієнта від'єднує.
bool send_line(const ClientPtr& client, const std::string& line) {
    std::lock_guard<std::mutex> lock(client->write_mu);
    if (client->closed) return false;
    if (proto::write_all(client->fd, line + "\n")) return true;
    client->closed = true;
    shutdown(client->fd, SHUT_RDWR);  // потік читання отримає EOF і прибере клієнта
    g_journal.write(clean(client->id), "-", "DISCONNECT", "SEND_FAILED");
    return false;
}

void reply_ok(const ClientPtr& c, const std::string& rid, const std::string& op,
              const std::vector<std::string>& data, const std::string& object = "-") {
    std::vector<std::string> fields{"RES", rid, "OK"};
    fields.insert(fields.end(), data.begin(), data.end());
    g_journal.write(clean(c->id), rid, op, "OK", clean(object));
    send_line(c, proto::join(fields));
}

void reply_err(const ClientPtr& c, const std::string& rid, const std::string& op,
               const std::string& code, const std::string& object = "-") {
    g_journal.write(clean(c->id), rid, clean(op), code, clean(object));
    send_line(c, proto::join({"RES", rid, "ERR", code}));
}

void handle_publish(const ClientPtr& c, const std::string& rid, const std::string& event_id,
                    const std::string& topic, const std::string& value) {
    std::lock_guard<std::mutex> order(g_publish_mu);
    {
        std::lock_guard<std::mutex> lock(g_state_mu);
        if (g_event_ids.count(event_id)) {
            reply_err(c, rid, "PUB", "DUPLICATE", event_id);
            return;
        }
        if (g_event_ids.size() >= MAX_EVENTS) {
            reply_err(c, rid, "PUB", "BUSY", event_id);
            return;
        }
    }
    // Очікування archive — без mutex стану.
    if (!archive_call("STORE", {event_id, topic, value})) {
        reply_err(c, rid, "PUB", "HELPER_ERROR", event_id);
        return;
    }
    std::vector<ClientPtr> subscribers;
    {
        std::lock_guard<std::mutex> lock(g_state_mu);
        g_event_ids.insert(event_id);
        ++g_counts[topic];
        for (const auto& entry : g_by_id)
            if (entry.second->topics.count(topic)) subscribers.push_back(entry.second);
    }
    reply_ok(c, rid, "PUB", {event_id}, event_id);
    const std::string event = proto::join({"EVT", "EVENT", event_id, topic, value});
    for (const ClientPtr& s : subscribers) {
        const bool sent = send_line(s, event);
        g_journal.write(s->id, "EVENT", "DELIVER", sent ? "OK" : "FAILED", event_id);
    }
}

// Повертає false, якщо з'єднання треба закрити (QUIT).
bool handle_request(const ClientPtr& c, const std::string& line) {
    const std::vector<std::string> f = proto::split(line);

    long number = 0;
    if (f.size() >= 2 && !f[1].empty() && f[1].size() <= 9 &&
        f[1].find_first_not_of("0123456789") == std::string::npos)
        number = std::atol(f[1].c_str());
    const std::string rid = std::to_string(number);

    if (f.size() < 4 || f[0] != "REQ" || number <= 0 || number <= c->last_request) {
        reply_err(c, rid, "-", "BAD_REQUEST");
        return true;
    }
    c->last_request = number;
    const std::string &client_id = f[2], &op = f[3];
    const std::size_t args = f.size() - 4;

    if (c->id.empty()) {  // стан NEW
        if (op != "HELLO") {
            reply_err(c, rid, op, "BAD_STATE");
            return true;
        }
        if (args != 0 || !valid_client_id(client_id)) {
            reply_err(c, rid, op, "BAD_REQUEST");
            return true;
        }
        {
            std::lock_guard<std::mutex> lock(g_state_mu);
            if (g_by_id.count(client_id)) {
                reply_err(c, rid, op, "DUPLICATE", client_id);
                return true;
            }
            c->id = client_id;
            g_by_id[client_id] = c;
        }
        std::fprintf(stderr, "[server] клієнт %s підключений\n", c->id.c_str());
        reply_ok(c, rid, op, {std::to_string(getpid()), std::to_string(g_archive.pid)});
        return true;
    }

    if (client_id != c->id) {
        reply_err(c, rid, op, "BAD_REQUEST");
        return true;
    }

    if (op == "HELLO") {
        reply_err(c, rid, op, "BAD_STATE");
    } else if (op == "PROBE") {
        if (args != 1 || !valid_word(f[4], 32, false)) reply_err(c, rid, op, "BAD_REQUEST");
        else if (!archive_call("PROBE", {f[4]})) reply_err(c, rid, op, "HELPER_ERROR", f[4]);
        else reply_ok(c, rid, op, {f[4]}, f[4]);
    } else if (op == "SUB" || op == "UNSUB") {
        if (args != 1 || !valid_topic(f[4])) {
            reply_err(c, rid, op, "BAD_REQUEST");
            return true;
        }
        std::lock_guard<std::mutex> order(g_publish_mu);
        {
            std::lock_guard<std::mutex> lock(g_state_mu);
            if (op == "SUB") c->topics.insert(f[4]);  // set: без дублювання
            else c->topics.erase(f[4]);
        }
        reply_ok(c, rid, op, {f[4]}, f[4]);
    } else if (op == "PUB") {
        if (args != 3 || !valid_word(f[4], 32, false) || !valid_topic(f[5]) ||
            !valid_word(f[6], 64, true))
            reply_err(c, rid, op, "BAD_REQUEST");
        else
            handle_publish(c, rid, f[4], f[5], f[6]);
    } else if (op == "STATS") {
        if (args != 0) {
            reply_err(c, rid, op, "BAD_REQUEST");
            return true;
        }
        std::string temp, build, subs;
        {
            std::lock_guard<std::mutex> lock(g_state_mu);
            temp = "TEMP=" + std::to_string(g_counts["TEMP"]);
            build = "BUILD=" + std::to_string(g_counts["BUILD"]);
            for (const auto& entry : g_by_id)
                for (const std::string& topic : entry.second->topics)
                    subs += (subs.empty() ? "" : ",") + entry.first + ":" + topic;
        }
        reply_ok(c, rid, op, {temp, build, "SUBS=" + (subs.empty() ? "-" : subs)});
    } else if (op == "QUIT") {
        if (args != 0) {
            reply_err(c, rid, op, "BAD_REQUEST");
            return true;
        }
        reply_ok(c, rid, op, {"BYE"});
        return false;
    } else {
        reply_err(c, rid, op, "UNKNOWN_OP");
    }
    return true;
}

void serve_client(ClientPtr c) {
    proto::LineReader reader(c->fd, proto::MAX_REQUEST);
    const char* reason = "QUIT";
    std::string line;
    while (true) {
        const proto::ReadStatus st = reader.read_line(line, -1);  // простій — не помилка
        if (st == proto::ReadStatus::Ok) {
            if (!handle_request(c, line)) break;
            continue;
        }
        if (st == proto::ReadStatus::TooLong) {
            reply_err(c, "0", "-", "BAD_REQUEST");
            reason = "TOO_LONG";
        } else {
            reason = st == proto::ReadStatus::Eof ? "EOF" : "READ_ERROR";
        }
        break;
    }

    const std::string name = c->id.empty() ? "-" : c->id;
    std::fprintf(stderr, "[server] клієнт %s відключений (%s)\n", name.c_str(), reason);
    g_journal.write(name, "-", "DISCONNECT", reason);
    {
        std::lock_guard<std::mutex> lock(g_state_mu);
        if (!c->id.empty()) g_by_id.erase(c->id);  // звільнити ID та підписки
    }
    {
        std::lock_guard<std::mutex> lock(c->write_mu);
        c->closed = true;
        close(c->fd);
    }
    std::lock_guard<std::mutex> lock(g_state_mu);
    g_connections.erase(c);
    g_no_clients.notify_all();
}

int open_listener(int port) {
    const int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd == -1) {
        std::perror("socket");
        return -1;
    }
    const int yes = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);  // лише loopback
    if (bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == -1 || listen(fd, 16) == -1) {
        std::perror("bind/listen");
        close(fd);
        return -1;
    }
    return fd;
}

}  // namespace

int main(int argc, char** argv) {
    int port = 50707;
    if (argc == 3 && std::strcmp(argv[1], "--port") == 0) port = std::atoi(argv[2]);
    else if (argc != 1) port = 0;
    if (port <= 0 || port > 65535) {
        std::fprintf(stderr, "Використання: %s --port 50707\n", argv[0]);
        return 2;
    }

    signal(SIGPIPE, SIG_IGN);
    struct sigaction sa{};
    sa.sa_handler = on_signal;
    sigaction(SIGINT, &sa, nullptr);
    sigaction(SIGTERM, &sa, nullptr);

    if (mkdir("data", 0755) == -1 && errno != EEXIST) {
        std::perror("mkdir data");
        return 1;
    }
    const int listener = open_listener(port);
    if (listener == -1) return 1;
    if (!start_archive("./build/archive", "data")) {
        close(listener);
        return 1;
    }
    if (!g_journal.open("data/journal_server.csv", "server"))
        std::fprintf(stderr, "[server] не вдалося відкрити журнал\n");
    g_journal.write("-", "START", "ARCHIVE_PID", std::to_string(g_archive.pid));
    std::fprintf(stderr, "[server] PID=%d, archive PID=%d, 127.0.0.1:%d (Ctrl+C — завершити)\n",
                 getpid(), g_archive.pid, port);

    // Сигнали завершення обробляє лише головний потік.
    sigset_t stop_signals;
    sigemptyset(&stop_signals);
    sigaddset(&stop_signals, SIGINT);
    sigaddset(&stop_signals, SIGTERM);

    while (!g_stop) {
        pollfd p{listener, POLLIN, 0};
        if (poll(&p, 1, 200) <= 0) continue;
        const int fd = accept4(listener, nullptr, nullptr, SOCK_CLOEXEC);
        if (fd == -1) continue;
        const timeval timeout{SEND_TIMEOUT_SEC, 0};
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
        const int no_delay = 1;  // короткі відповіді надсилати без затримки Нейгла
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &no_delay, sizeof(no_delay));

        auto client = std::make_shared<Client>();
        client->fd = fd;
        {
            std::lock_guard<std::mutex> lock(g_state_mu);
            if (g_connections.size() >= MAX_CONNECTIONS) {
                proto::write_all(fd, "RES;0;ERR;BUSY\n");
                close(fd);
                continue;
            }
            g_connections.insert(client);
        }
        pthread_sigmask(SIG_BLOCK, &stop_signals, nullptr);
        std::thread(serve_client, client).detach();
        pthread_sigmask(SIG_UNBLOCK, &stop_signals, nullptr);
    }

    std::fprintf(stderr, "\n[server] завершення...\n");
    close(listener);
    {
        std::unique_lock<std::mutex> lock(g_state_mu);
        for (const ClientPtr& c : g_connections) shutdown(c->fd, SHUT_RDWR);
        g_no_clients.wait(lock, [] { return g_connections.empty(); });
    }
    stop_archive();
    return 0;
}
