// archive.cpp — допоміжний процес Archive (ЛР №7, варіант 1 EventHub).
// Запускається сервером через fork + exec; stdin/stdout перенаправлені на два анонімні канали.
// Внутрішній протокол (рядки з LF):
//   сервер -> Archive: PROBE;<seq>;<token>   SAVE;<seq>;<event_id>;<topic>;<value>;<publisher>   END;<seq>
//   Archive -> сервер: ACK;<seq>;<token|event_id>   ERR;<seq>;<code>
// stdout — лише протокол; діагностика — у stderr і журнал.
#include <fcntl.h>
#include <signal.h>
#include <sys/stat.h>
#include <unistd.h>

#include <set>
#include <string>

#include "proto.hpp"

using namespace proto;

static bool reply(const std::string& line) {
    return send_all(STDOUT_FILENO, line + "\n", false); // write без буферизації — flush не потрібен
}

int main(int argc, char** argv) {
    signal(SIGPIPE, SIG_IGN); // сервер закрив канал — отримаємо EPIPE замість аварії
    std::string out = "events.csv", jpath = "archive_journal.csv";
    for (int i = 1; i + 1 < argc; i++) {
        if (!strcmp(argv[i], "--out")) out = argv[++i];
        else if (!strcmp(argv[i], "--journal")) jpath = argv[++i];
    }
    Journal J;
    J.open(jpath, "archive");
    int fd = open(out.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
    if (fd < 0) {
        fprintf(stderr, "archive: open %s: %s\n", out.c_str(), strerror(errno));
        return 2;
    }
    struct stat st;
    if (fstat(fd, &st) == 0 && st.st_size == 0) send_all(fd, "event_id;topic;value;publisher;saved_at\n", false);
    fprintf(stderr, "archive: PID=%d PPID=%d, файл %s\n", (int)getpid(), (int)getppid(), out.c_str());
    J.log("-", "-", "START", "ppid=" + std::to_string(getppid()));

    std::set<std::string> saved; // event_id, уже збережені цим процесом
    LineReader in(STDIN_FILENO, MAX_MSG);
    std::string line;
    int rc;
    while ((rc = in.read_line(line)) == LineReader::OK) {
        auto f = split(line);
        const std::string seq = f.size() > 1 ? f[1] : "0";
        if (f[0] == "PROBE" && f.size() == 3) {
            J.log("-", seq, "PROBE", f[2]);
            if (!reply("ACK;" + seq + ";" + f[2])) break;
        } else if (f[0] == "SAVE" && f.size() == 6) {
            const std::string& id = f[2];
            if (saved.count(id)) {
                J.log(f[5], id, "SAVE", "DUPLICATE");
                if (!reply("ERR;" + seq + ";DUPLICATE")) break;
                continue;
            }
            std::string rec = id + ";" + f[3] + ";" + f[4] + ";" + f[5] + ";" + wall_time() + "\n";
            if (!send_all(fd, rec, false) || fsync(fd) != 0) { // підтверджуємо лише записане на носій
                J.log(f[5], id, "SAVE", std::string("IO_ERROR ") + strerror(errno));
                if (!reply("ERR;" + seq + ";HELPER_ERROR")) break;
                continue;
            }
            saved.insert(id);
            J.log(f[5], id, "SAVE", "OK");
            if (!reply("ACK;" + seq + ";" + id)) break;
        } else if (f[0] == "END") {
            J.log("-", seq, "END", "OK");
            break;
        } else {
            J.log("-", seq, line.substr(0, 40), "BAD_REQUEST");
            if (!reply("ERR;" + seq + ";BAD_REQUEST")) break;
        }
    }
    if (rc == LineReader::END) J.log("-", "-", "EOF", "канал команд закрито");
    close(fd);
    J.log("-", "-", "EXIT", "0");
    fprintf(stderr, "archive: завершення, збережено %zu подій\n", saved.size());
    return 0;
}
