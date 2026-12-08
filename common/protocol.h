// common/protocol.h — Чемерис Данило
//
// Header-only модуль протоколу (README, розділ 8). Працює і з TCP-сокетами,
// і з анонімними pipe, бо використовує лише poll() + read() для читання
// та send()/write() для запису.
//
// Назви й сигнатури відкритого API — рівно з README. Усе інше (поля класу,
// допоміжні змінні) — приватні деталі реалізації.
#pragma once

#include <poll.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstddef>
#include <string>
#include <vector>

namespace proto {

constexpr std::size_t MAX_REQUEST = 512;   // запит, разом з LF
constexpr std::size_t MAX_REPLY = 4096;    // відповідь або подія, разом з LF

enum class ReadStatus { Ok, Eof, Timeout, TooLong, Error };

// Читає з дескриптора ОДИН рядок, завершений LF.
//
// Чому потрібен власний буфер: TCP і pipe — потік байтів. Один read() може
// повернути пів рядка або кілька рядків одразу. Усе, що прочитано зайвого,
// лишається в buf_ для наступного виклику read_line().
//
// Об'єкт НЕ потокобезпечний: один LineReader — один потік-читач.
class LineReader {
public:
    // max_len — максимальна довжина рядка РАЗОМ з LF (як у README).
    LineReader(int fd, std::size_t max_len) : fd_(fd), max_len_(max_len) {}

    // line — без LF і без CR перед ним.
    // timeout_ms < 0 — чекати без обмеження; 0 — лише перевірити, що вже є.
    // Таймаут — загальний на весь виклик (а не на кожен read()).
    ReadStatus read_line(std::string& line, int timeout_ms) {
        using clock = std::chrono::steady_clock;

        // TooLong / Error "залипають": після них потік уже не синхронізований,
        // сервер/клієнт має закрити з'єднання.
        if (failed_ != ReadStatus::Ok) return failed_;

        const auto start = clock::now();
        for (;;) {
            // 1. Може, повний рядок уже лежить у буфері?
            const std::size_t pos = buf_.find('\n');
            if (pos != std::string::npos) {
                if (pos + 1 > max_len_) {          // рядок + LF довший за ліміт
                    failed_ = ReadStatus::TooLong;
                    return failed_;
                }
                line.assign(buf_, 0, pos);
                buf_.erase(0, pos + 1);
                if (!line.empty() && line.back() == '\r') line.pop_back();
                return ReadStatus::Ok;
            }
            // LF ще немає, а буфер уже заповнений до ліміту -> рядок задовгий.
            // Це захищає пам'ять: буфер ніколи не росте безмежно.
            if (buf_.size() >= max_len_) {
                failed_ = ReadStatus::TooLong;
                return failed_;
            }
            // Рядки, що прийшли ДО EOF, віддаються першими (крок 1).
            // Недописаний хвіст без LF після EOF відкидається.
            if (eof_) return ReadStatus::Eof;

            // 2. Скільки ще можна чекати.
            int wait_ms = -1;
            if (timeout_ms >= 0) {
                const long long used =
                    std::chrono::duration_cast<std::chrono::milliseconds>(
                        clock::now() - start).count();
                long long left = static_cast<long long>(timeout_ms) - used;
                if (left < 0) left = 0;
                wait_ms = static_cast<int>(left);
            }

            pollfd p{};
            p.fd = fd_;
            p.events = POLLIN;
            const int rc = ::poll(&p, 1, wait_ms);
            if (rc < 0) {
                if (errno == EINTR) continue;      // сигнал — просто повторити
                failed_ = ReadStatus::Error;
                return failed_;
            }
            if (rc == 0) return ReadStatus::Timeout;

            // 3. Дані (або EOF / помилка) готові: read() не заблокується.
            char tmp[1024];
            const ssize_t n = ::read(fd_, tmp, sizeof tmp);
            if (n > 0) {
                buf_.append(tmp, static_cast<std::size_t>(n));
                continue;                          // знову шукаємо LF
            }
            if (n == 0) {                          // peer закрив потік
                eof_ = true;
                continue;
            }
            if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) continue;
            failed_ = ReadStatus::Error;           // ECONNRESET тощо
            return failed_;
        }
    }

private:
    int fd_;
    std::size_t max_len_;
    std::string buf_;
    bool eof_ = false;
    ReadStatus failed_ = ReadStatus::Ok;           // Ok = "помилки немає"
};

// Дописує ВСЕ або повертає false.
// Для сокета використовує send(MSG_NOSIGNAL) — розрив не вбиває процес
// сигналом SIGPIPE; для pipe (ENOTSOCK) переходить на write().
// Якщо на сокеті виставлено SO_SNDTIMEO, то по його завершенню send()
// повертає EAGAIN -> тут це false (так сервер реалізує "запис довше 2 с").
// Призначена для блокуючих дескрипторів.
inline bool write_all(int fd, const std::string& data) {
    const char* p = data.data();
    std::size_t left = data.size();
    bool use_send = true;
    while (left > 0) {
        const ssize_t n = use_send ? ::send(fd, p, left, MSG_NOSIGNAL)
                                   : ::write(fd, p, left);
        if (n < 0) {
            if (errno == EINTR) continue;
            if (use_send && errno == ENOTSOCK) {   // це pipe, а не сокет
                use_send = false;
                continue;
            }
            return false;                          // EPIPE, ECONNRESET, EAGAIN ...
        }
        if (n == 0) return false;
        p += n;
        left -= static_cast<std::size_t>(n);       // часткова передача: продовжуємо
    }
    return true;
}

// Ділить рядок за роздільником. Порожні поля ЗБЕРІГАЮТЬСЯ:
//   "a;;b" -> {"a","","b"},   "a;" -> {"a",""},   "" -> {""}
// Результат завжди містить щонайменше один елемент.
inline std::vector<std::string> split(const std::string& line, char sep = ';') {
    std::vector<std::string> out;
    std::size_t start = 0;
    for (;;) {
        const std::size_t pos = line.find(sep, start);
        if (pos == std::string::npos) {
            out.emplace_back(line, start);
            break;
        }
        out.emplace_back(line, start, pos - start);
        start = pos + 1;
    }
    return out;
}

// З'єднує поля через роздільник; LF не додає.
inline std::string join(const std::vector<std::string>& fields, char sep = ';') {
    std::string out;
    for (std::size_t i = 0; i < fields.size(); ++i) {
        if (i) out.push_back(sep);
        out += fields[i];
    }
    return out;
}

}  // namespace proto
