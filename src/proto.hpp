// proto.hpp — спільні засоби протоколу EventHub (ЛР №7, варіант 1, Linux).
// Формат: ASCII-рядок, поля через ';', завершення LF. Поля не містять ';', CR, LF.
#pragma once
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <mutex>
#include <string>
#include <vector>

namespace proto {

constexpr size_t MAX_REQ = 512;    // запит клієнта, включно з LF
constexpr size_t MAX_MSG = 4096;   // відповідь / подія / внутрішнє повідомлення
constexpr int PROBE_TIMEOUT_MS = 10000;

inline std::vector<std::string> split(const std::string& s, char sep = ';') {
    std::vector<std::string> out;
    size_t start = 0;
    for (;;) {
        size_t p = s.find(sep, start);
        out.push_back(s.substr(start, p == std::string::npos ? std::string::npos : p - start));
        if (p == std::string::npos) break;
        start = p + 1;
    }
    return out;
}
inline std::string join(const std::vector<std::string>& v, size_t from, char sep = ';') {
    std::string r;
    for (size_t i = from; i < v.size(); i++) { if (i > from) r += sep; r += v[i]; }
    return r;
}
inline bool clean_field(const std::string& s) {
    return s.find_first_of(";\r\n") == std::string::npos;
}

// Монотонний час (мс) — для RTT і тайм-аутів; не залежить від зміни системного годинника.
inline double mono_ms() {
    return std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now().time_since_epoch()).count();
}
// Настінний час для журналу: 2026-12-02T12:00:00.123
inline std::string wall_time() {
    timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    struct tm tmv;
    localtime_r(&ts.tv_sec, &tmv);
    char buf[40];
    size_t n = strftime(buf, sizeof buf, "%Y-%m-%dT%H:%M:%S", &tmv);
    snprintf(buf + n, sizeof buf - n, ".%03ld", ts.tv_nsec / 1000000);
    return buf;
}

// Малі кадри запит-відповідь: вимкнути алгоритм Нейгла, щоб кадр не чекав затриманого ACK.
inline void set_nodelay(int fd) {
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
}

// Повна передача: повторювати часткові записи та EINTR. Для сокетів — MSG_NOSIGNAL (EPIPE без SIGPIPE).
inline bool send_all(int fd, const std::string& data, bool socket) {
    const char* p = data.data();
    size_t len = data.size();
    while (len) {
        ssize_t n = socket ? send(fd, p, len, MSG_NOSIGNAL) : write(fd, p, len);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        p += n;
        len -= (size_t)n;
    }
    return true;
}

// Виділення рядків із потоку байтів: накопичити фрагменти до LF, залишок зберегти.
class LineReader {
public:
    enum { OK = 1, END = 0, ERROR = -1, TIMEOUT = -2, TOO_LONG = -3 };
    LineReader(int fd, size_t maxLen) : fd_(fd), max_(maxLen) {}
    // timeout_ms < 0 — без обмеження
    int read_line(std::string& out, int timeout_ms = -1) {
        double deadline = timeout_ms >= 0 ? mono_ms() + timeout_ms : 0;
        for (;;) {
            size_t lf = buf_.find('\n');
            if (lf != std::string::npos) {
                if (lf + 1 > max_) return TOO_LONG;
                out = buf_.substr(0, lf);
                buf_.erase(0, lf + 1);
                if (!out.empty() && out.back() == '\r') out.pop_back(); // CRLF -> LF
                return OK;
            }
            if (buf_.size() >= max_) return TOO_LONG; // рядок без LF перевищив межу
            if (timeout_ms >= 0) {
                int left = (int)(deadline - mono_ms());
                if (left <= 0) return TIMEOUT;
                pollfd p{fd_, POLLIN, 0};
                int pr = poll(&p, 1, left);
                if (pr < 0) { if (errno == EINTR) continue; return ERROR; }
                if (pr == 0) return TIMEOUT;
            }
            char tmp[1024];
            ssize_t n = read(fd_, tmp, sizeof tmp);
            if (n < 0) { if (errno == EINTR) continue; return ERROR; }
            if (n == 0) return END;      // peer закрив запис: EOF
            buf_.append(tmp, (size_t)n); // фрагмент — у буфер
        }
    }
    void reset_fd(int fd) { fd_ = fd; buf_.clear(); }

private:
    int fd_;
    size_t max_;
    std::string buf_;
};

// Журнал: час;PID;роль;client_id;request_id/event_type;операція;результат
class Journal {
public:
    bool open(const std::string& path, const std::string& role) {
        role_ = role;
        f_ = fopen(path.c_str(), "ae"); // e = O_CLOEXEC: не успадковувати журнал у Archive
        if (!f_) return false;
        fseek(f_, 0, SEEK_END);
        if (ftell(f_) == 0) fprintf(f_, "time;pid;role;client_id;req_or_event;op;result\n");
        fflush(f_);
        return true;
    }
    void log(const std::string& client, const std::string& req, const std::string& op, const std::string& result) {
        std::string r = result;
        for (char& c : r) if (c == ';') c = ','; // ';' — роздільник колонок журналу
        std::lock_guard<std::mutex> g(mu_);
        if (!f_) return;
        fprintf(f_, "%s;%d;%s;%s;%s;%s;%s\n", wall_time().c_str(), (int)getpid(), role_.c_str(), client.c_str(), req.c_str(),
                op.c_str(), r.c_str());
        fflush(f_);
    }
    ~Journal() { if (f_) fclose(f_); }

private:
    FILE* f_ = nullptr;
    std::string role_;
    std::mutex mu_;
};

} // namespace proto
