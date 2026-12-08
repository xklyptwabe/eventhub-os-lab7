// tests/pipe_harness.cpp - Науменко Богдан
// Перевірка Archive через ті самі два анонімні pipe, що й у сервера
// (README, розділ 5; методичка, табл. 4). Не частина сервера, лише тест.
//
//   g++ -std=c++17 -O2 -Wall -Wextra -pthread -o build/pipe_harness tests/pipe_harness.cpp
//   ./build/pipe_harness ./build/archive /tmp/harness_data
//
// Що робить:
//  1) pipe2(O_CLOEXEC) x2, fork, у дочірньому dup2 на stdin/stdout і exec archive;
//  2) чекає READY (5 с), надсилає PROBE і STORE, перевіряє ACK;
//  3) вбиває archive (SIGTERM) і показує, що наступний обмін дає EOF, а не зависання (T6);
//  4) waitpid і код завершення.

#include <fcntl.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cstdio>
#include <string>

#include "../common/protocol.h"

static int fails = 0;
static void expect(const std::string& what, bool cond) {
    std::printf("  %s  %s\n", cond ? "OK  " : "FAIL", what.c_str());
    if (!cond) ++fails;
}

int main(int argc, char** argv) {
    if (argc != 3) {
        std::fprintf(stderr, "використання: %s <archive> <каталог_даних>\n", argv[0]);
        return 2;
    }
    ::signal(SIGPIPE, SIG_IGN);

    int command[2], replyp[2];   // command: harness -> archive, reply: archive -> harness
    if (::pipe2(command, O_CLOEXEC) == -1) { std::perror("pipe2"); return 1; }
    if (::pipe2(replyp, O_CLOEXEC) == -1) { std::perror("pipe2"); return 1; }

    const pid_t pid = ::fork();
    if (pid == -1) { std::perror("fork"); return 1; }
    if (pid == 0) {
        // dup2 створює 0 і 1 без FD_CLOEXEC; решта кінців закриється при exec.
        if (::dup2(command[0], STDIN_FILENO) == -1 || ::dup2(replyp[1], STDOUT_FILENO) == -1)
            ::_exit(126);
        ::execl(argv[1], "archive", argv[2], static_cast<char*>(nullptr));
        ::_exit(127);   // exec повертається лише при помилці
    }
    ::close(command[0]);
    ::close(replyp[1]);
    const int to_archive = command[1];
    proto::LineReader from_archive(replyp[0], proto::MAX_REQUEST);
    std::string line;

    expect("READY за 5 с", from_archive.read_line(line, 5000) == proto::ReadStatus::Ok &&
                               line == "READY;" + std::to_string(pid));
    std::printf("        archive PID = %d\n", static_cast<int>(pid));

    proto::write_all(to_archive, "PROBE;1;tA\n");
    expect("PROBE -> ACK;1;tA",
           from_archive.read_line(line, 5000) == proto::ReadStatus::Ok && line == "ACK;1;tA");

    proto::write_all(to_archive, "STORE;2;E1;TEMP;21\n");
    expect("STORE -> ACK;2;E1",
           from_archive.read_line(line, 5000) == proto::ReadStatus::Ok && line == "ACK;2;E1");

    // T6: archive завершено ззовні.
    ::kill(pid, SIGTERM);
    int status = 0;
    ::waitpid(pid, &status, 0);
    expect("archive завершено сигналом SIGTERM", WIFSIGNALED(status) && WTERMSIG(status) == SIGTERM);

    const bool wrote = proto::write_all(to_archive, "PROBE;3;after\n");
    expect("запис у pipe мертвого archive -> false (EPIPE, без SIGPIPE)", !wrote);
    expect("читання відповіді -> EOF, а не очікування 5 с",
           from_archive.read_line(line, 5000) == proto::ReadStatus::Eof);

    ::close(to_archive);
    ::close(replyp[0]);
    std::printf("Не пройдено: %d\n", fails);
    return fails == 0 ? 0 : 1;
}
