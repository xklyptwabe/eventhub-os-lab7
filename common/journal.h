// common/journal.h - Науменко Богдан
//
// Журнал операцій у форматі CSV (README, розділи 7 і 8). Header-only.
//
//   time,pid,role,client_id,request_or_event,operation,result,object_id
//
// Властивості:
//  - безпечний для кількох потоків: один std::mutex на об'єкт Journal;
//  - flush після кожного рядка: запис потрапляє в ядро одразу, тому журнал
//    не губиться, якщо процес аварійно завершиться;
//  - файл відкривається на дописування (O_APPEND): рядок пишеться одним
//    викликом write(), тому рядки не перемішуються навіть між процесами;
//  - заголовок пишеться лише у порожній файл;
//  - порожнє значення поля -> "-", символи , " CR LF у значенні -> '_';
//  - дескриптор має O_CLOEXEC: сервер відкриває журнал до fork + exec,
//    і archive не повинен успадкувати чужий файл.
//
// Назви й сигнатури відкритого API - рівно з README, розділ 8.
#pragma once

#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstdio>
#include <ctime>
#include <mutex>
#include <string>

class Journal {
public:
    Journal() = default;
    Journal(const Journal&) = delete;             // FILE* не можна копіювати
    Journal& operator=(const Journal&) = delete;
    ~Journal() {
        std::lock_guard<std::mutex> lk(m_);
        if (f_) std::fclose(f_);
    }

    // path - файл журналу (наприклад data/journal_server.csv);
    // role - server, archive, client, load. Повертає false, якщо файл не
    // вдалося відкрити або записати заголовок. Батьківський каталог
    // створюється, якщо його ще немає (один рівень, наприклад data/).
    bool open(const std::string& path, const std::string& role) {
        std::lock_guard<std::mutex> lk(m_);
        if (f_) {                                  // повторний open - закрити старий
            std::fclose(f_);
            f_ = nullptr;
        }
        make_parent_dir(path);

        // "a" - O_APPEND, "e" - O_CLOEXEC (розширення glibc).
        std::FILE* f = std::fopen(path.c_str(), "ae");
        if (!f) return false;

        struct stat st{};
        if (::fstat(::fileno(f), &st) == 0 && st.st_size == 0) {
            if (std::fputs("time,pid,role,client_id,request_or_event,operation,result,object_id\n",
                           f) < 0 ||
                std::fflush(f) != 0) {
                std::fclose(f);
                return false;
            }
        }
        role_ = clean(role);
        f_ = f;
        return true;
    }

    // Один рядок журналу. Якщо журнал не відкрито - нічого не робить
    // (програма продовжує працювати без журналу).
    void write(const std::string& client_id, const std::string& request_or_event,
               const std::string& operation, const std::string& result,
               const std::string& object_id = "-") {
        // Рядок готуємо ДО захоплення mutex, щоб тримати його якомога коротше.
        std::string line = timestamp();
        line += ',';
        line += std::to_string(::getpid());        // getpid() щоразу: коректно і після fork
        line += ',';
        {
            std::lock_guard<std::mutex> lk(m_);
            line += role_;
        }
        line += ',' + clean(client_id) + ',' + clean(request_or_event) + ',' + clean(operation) +
                ',' + clean(result) + ',' + clean(object_id) + '\n';

        std::lock_guard<std::mutex> lk(m_);
        if (!f_) return;
        std::fputs(line.c_str(), f_);
        std::fflush(f_);                           // flush після кожного рядка (README)
    }

private:
    std::mutex m_;
    std::FILE* f_ = nullptr;
    std::string role_ = "-";

    static std::string clean(const std::string& s) {
        if (s.empty()) return "-";
        std::string out = s;
        for (char& ch : out)
            if (ch == ',' || ch == '"' || ch == '\r' || ch == '\n') ch = '_';
        return out;
    }

    // Локальний час з мілісекундами: 2026-12-08T15:20:01.123
    // localtime_r - потокобезпечна версія localtime.
    static std::string timestamp() {
        using namespace std::chrono;
        const auto now = system_clock::now();
        const std::time_t t = system_clock::to_time_t(now);
        const long ms =
            static_cast<long>(duration_cast<milliseconds>(now.time_since_epoch()).count() % 1000);
        std::tm tm{};
        ::localtime_r(&t, &tm);
        char buf[40];
        const std::size_t n = std::strftime(buf, sizeof buf, "%Y-%m-%dT%H:%M:%S", &tm);
        std::snprintf(buf + n, sizeof buf - n, ".%03ld", ms);
        return buf;
    }

    static void make_parent_dir(const std::string& path) {
        const std::size_t slash = path.find_last_of('/');
        if (slash == std::string::npos || slash == 0) return;
        const std::string dir = path.substr(0, slash);
        if (::mkdir(dir.c_str(), 0755) != 0 && errno != EEXIST) {
            // Не помилка тут: fopen() нижче поверне nullptr, і open() -> false.
        }
    }
};
