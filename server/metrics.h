// Вимірювання CPU та RAM процесу сервера (для експерименту T7).
#pragma once
#include <sys/types.h>
#include <time.h>

#include <fstream>
#include <string>

// Час CPU процесу (user + kernel) у наносекундах; -1 при помилці.
inline long long process_cpu_ns(pid_t pid) {
    clockid_t clock_id;
    timespec ts{};
    if (clock_getcpuclockid(pid, &clock_id) != 0 || clock_gettime(clock_id, &ts) != 0) return -1;
    return static_cast<long long>(ts.tv_sec) * 1000000000LL + ts.tv_nsec;
}

// Резидентна пам'ять VmRSS у КБ; -1 при помилці.
inline long process_rss_kb(pid_t pid) {
    std::ifstream status("/proc/" + std::to_string(pid) + "/status");
    std::string key;
    while (status >> key) {
        if (key == "VmRSS:") {
            long kb = -1;
            status >> kb;
            return kb;
        }
        std::getline(status, key);  // пропустити решту рядка
    }
    return -1;
}
