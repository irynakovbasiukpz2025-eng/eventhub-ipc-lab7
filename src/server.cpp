// server.cpp — брокер подій EventHub (ЛР №7, варіант 1). Linux, C++17, POSIX API.
// IPC №1: TCP loopback 127.0.0.1:<port> — постійні з'єднання клієнтів, потік на з'єднання.
// IPC №2: два анонімні канали (pipe2) до процесу Archive, запущеного через fork + exec.
// Сервер — єдиний власник стану (підписки, прийняті події, лічильники).
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <climits>
#include <map>
#include <memory>
#include <set>
#include <thread>

#include "proto.hpp"

using namespace proto;

static Journal J;
static std::atomic<bool> g_stopping{false};
static int g_listen = -1;
constexpr size_t MAX_EVENTS = 1000;  // скінченна межа прийнятих подій
constexpr size_t MAX_CLIENTS = 16;   // одночасних з'єднань
static const std::set<std::string> TOPICS = {"TEMP", "BUILD"};

// ===================================================================== Archive (IPC №2)
class HelperLink {
public:
    bool start(const std::string& exe, const std::string& out, const std::string& journal) {
        int cmd[2], rep[2];
        if (pipe2(cmd, O_CLOEXEC) != 0) return perror_false("pipe2(command)");
        if (pipe2(rep, O_CLOEXEC) != 0) { close(cmd[0]); close(cmd[1]); return perror_false("pipe2(reply)"); }
        pid_t pid = fork();
        if (pid < 0) {
            int e = errno;
            close(cmd[0]); close(cmd[1]); close(rep[0]); close(rep[1]);
            errno = e;
            return perror_false("fork");
        }
        if (pid == 0) {
            // Дочірня гілка: command[0] -> stdin, reply[1] -> stdout; решту закрити (O_CLOEXEC теж закриє).
            if (dup2(cmd[0], STDIN_FILENO) == -1 || dup2(rep[1], STDOUT_FILENO) == -1) _exit(126);
            close(cmd[0]); close(cmd[1]); close(rep[0]); close(rep[1]);
            execl(exe.c_str(), "archive", "--out", out.c_str(), "--journal", journal.c_str(), (char*)nullptr);
            _exit(127); // exec повертається лише при помилці
        }
        // Батько: залишає command[1] (запис) і reply[0] (читання), закриває кінці дочірнього процесу.
        close(cmd[0]);
        close(rep[1]);
        pid_ = pid;
        cmd_ = cmd[1];
        rep_ = rep[0];
        reader_.reset_fd(rep_);
        watcher_ = std::thread([this] { watch(); });
        return true;
    }
    pid_t pid() const { return pid_; }
    bool dead() const { return dead_; }

    // Один запит — одна відповідь; обмін серіалізовано mutex'ом каналу (один писач, один читач).
    // Повертає true і payload відповіді ACK; інакше false і код помилки.
    bool call(const std::string& op, const std::string& args, std::string& payload, std::string& err) {
        std::lock_guard<std::mutex> g(mu_);
        if (dead_) { err = "HELPER_ERROR"; return false; }
        std::string seq = std::to_string(++seq_);
        if (!send_all(cmd_, op + ";" + seq + ";" + args + "\n", false)) { // EPIPE: Archive завершився
            mark_dead("write: " + std::string(strerror(errno)));
            err = "HELPER_ERROR";
            return false;
        }
        std::string line;
        int rc = reader_.read_line(line, PROBE_TIMEOUT_MS);
        if (rc != LineReader::OK) {
            mark_dead(rc == LineReader::END ? "EOF у каналі відповідей" : rc == LineReader::TIMEOUT ? "тайм-аут 10 с" : "помилка read");
            err = "HELPER_ERROR";
            return false;
        }
        auto f = split(line);
        if (f.size() < 3 || f[1] != seq) { mark_dead("порушення протоколу: " + line); err = "HELPER_ERROR"; return false; }
        if (f[0] == "ACK") { payload = join(f, 2); return true; }
        err = f[2]; // ERR;seq;code
        return false;
    }
    void stop() {
        {
            std::lock_guard<std::mutex> g(mu_);
            if (!dead_) send_all(cmd_, "END;0\n", false);
            if (cmd_ >= 0) { close(cmd_); cmd_ = -1; } // EOF для Archive
        }
        if (watcher_.joinable()) watcher_.join(); // waitpid у watcher
        if (rep_ >= 0) { close(rep_); rep_ = -1; }
    }

private:
    void watch() {
        int st = 0;
        pid_t r;
        do { r = waitpid(pid_, &st, 0); } while (r < 0 && errno == EINTR);
        std::string how = r < 0 ? "waitpid error" : WIFEXITED(st) ? "exit " + std::to_string(WEXITSTATUS(st))
                                               : WIFSIGNALED(st) ? "signal " + std::to_string(WTERMSIG(st)) : "?";
        dead_ = true;
        J.log("-", "-", "HELPER_EXIT", "archive PID " + std::to_string(pid_) + " " + how);
        fprintf(stderr, "server: Archive PID %d завершився (%s)\n", (int)pid_, how.c_str());
    }
    void mark_dead(const std::string& why) {
        if (!dead_) J.log("-", "-", "HELPER_FAIL", why);
        dead_ = true;
    }
    static bool perror_false(const char* w) { perror(w); return false; }

    pid_t pid_ = -1;
    int cmd_ = -1, rep_ = -1;
    std::mutex mu_;
    std::atomic<bool> dead_{false};
    uint64_t seq_ = 0;
    LineReader reader_{-1, MAX_MSG};
    std::thread watcher_;
};
static HelperLink helper;

// ===================================================================== стан сервера
struct Session {
    int fd;
    std::string id;        // після HELLO
    std::mutex wmu;        // окремий mutex запису: кадри різних потоків не перемішуються
    std::atomic<bool> alive{true};
    explicit Session(int f) : fd(f) {}
    bool send_line(const std::string& line) {
        if (line.size() + 1 > MAX_MSG) return false;
        std::lock_guard<std::mutex> g(wmu);
        if (!alive) return false;
        if (!send_all(fd, line + "\n", true)) {
            // повільний або від'єднаний одержувач: SO_SNDTIMEO сплив або EPIPE — від'єднуємо
            alive = false;
            J.log(id.empty() ? "?" : id, "-", "SEND_FAIL", strerror(errno));
            shutdown(fd, SHUT_RDWR); // потік читання отримає EOF і звільнить ресурси
            return false;
        }
        return true;
    }
};

struct State {
    std::mutex mu; // захищає все нижче; не утримується під час I/O
    std::map<std::string, std::shared_ptr<Session>> byId;
    std::map<std::string, std::set<std::string>> subs; // topic -> client_id
    std::set<std::string> accepted, pending;            // event_id
    std::map<std::string, int> count{{"TEMP", 0}, {"BUILD", 0}};
    std::set<std::shared_ptr<Session>> all;             // усі відкриті з'єднання
};
static State S;

static bool valid_client_id(const std::string& id) {
    if (id == "A" || id == "B" || id == "C") return true;
    if (id.size() >= 2 && id[0] == 'L') {
        for (size_t i = 1; i < id.size(); i++) if (!isdigit((unsigned char)id[i])) return false;
        int n = atoi(id.c_str() + 1);
        return n >= 1 && n <= 10 && id == "L" + std::to_string(n);
    }
    return false;
}
static bool valid_token(const std::string& s, size_t maxLen) {
    if (s.empty() || s.size() > maxLen) return false;
    for (char c : s) if (!(isalnum((unsigned char)c) || c == '_' || c == '-' || c == '.')) return false;
    return true;
}
static long cpu_ms() {
    timespec ts;
    clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &ts); // user + kernel усіх потоків процесу
    return ts.tv_sec * 1000L + ts.tv_nsec / 1000000L;
}
static long rss_kb() {
    FILE* f = fopen("/proc/self/status", "r");
    if (!f) return -1;
    char line[256];
    long v = -1;
    while (fgets(line, sizeof line, f)) if (!strncmp(line, "VmRSS:", 6)) { v = atol(line + 6); break; }
    fclose(f);
    return v;
}

// ===================================================================== обробка одного запиту
static std::string handle(Session& s, const std::vector<std::string>& f, bool& quit) {
    const std::string& rid = f[1];
    const std::string& op = f[3];
    const size_t argc = f.size() - 4;
    auto ok = [&](const std::string& data) { return "RES;" + rid + ";OK" + (data.empty() ? "" : ";" + data); };
    auto er = [&](const std::string& code) { return "RES;" + rid + ";ERR;" + code; };

    if (op == "HELLO") {
        if (argc != 0) return er("BAD_REQUEST");
        if (!s.id.empty()) return er("BAD_STATE");
        const std::string& id = f[2];
        if (!valid_client_id(id)) return er("BAD_REQUEST");
        std::lock_guard<std::mutex> g(S.mu);
        if (S.byId.count(id)) return er("DUPLICATE"); // такий ID уже має активне з'єднання
        for (auto& p : S.all) if (p.get() == &s) S.byId[id] = p;
        s.id = id;
        return ok("WELCOME;" + id + ";server_pid=" + std::to_string(getpid()));
    }
    if (s.id.empty()) return er("BAD_STATE"); // до HELLO дозволено лише HELLO
    if (op == "QUIT") { quit = true; return ok("BYE"); }
    if (op == "PROBE") {
        if (argc != 1 || !valid_token(f[4], 64)) return er("BAD_REQUEST");
        std::string payload, err;
        if (!helper.call("PROBE", f[4], payload, err)) return er(err);
        return ok("PROBE;" + payload); // token повернувся від Archive через другий IPC
    }
    if (op == "SUB" || op == "UNSUB") {
        if (argc != 1 || !TOPICS.count(f[4])) return er("BAD_REQUEST");
        std::lock_guard<std::mutex> g(S.mu);
        auto& set = S.subs[f[4]];
        if (op == "SUB") return ok(std::string(set.insert(s.id).second ? "SUBSCRIBED;" : "ALREADY;") + f[4]);
        return ok(std::string(set.erase(s.id) ? "UNSUBSCRIBED;" : "NOT_SUBSCRIBED;") + f[4]);
    }
    if (op == "PUB") {
        if (argc != 3 || !valid_token(f[4], 16) || !TOPICS.count(f[5]) || !valid_token(f[6], 32)) return er("BAD_REQUEST");
        const std::string eid = f[4], topic = f[5], value = f[6];
        {   // 1) перевірка унікальності і резервування ID — одна серіалізована дія
            std::lock_guard<std::mutex> g(S.mu);
            if (S.accepted.count(eid) || S.pending.count(eid)) return er("DUPLICATE");
            if (S.accepted.size() + S.pending.size() >= MAX_EVENTS) return er("BUSY");
            S.pending.insert(eid);
        }
        // 2) збереження в Archive — без утримання S.mu під час I/O
        std::string payload, err;
        bool saved = helper.call("SAVE", eid + ";" + topic + ";" + value + ";" + s.id, payload, err);
        std::vector<std::shared_ptr<Session>> to;
        {   // 3) після ACK — прийняти подію і взяти знімок підписувачів
            std::lock_guard<std::mutex> g(S.mu);
            S.pending.erase(eid);
            if (!saved) {
                J.log(s.id, eid, "PUB", "NOT_ACCEPTED " + err + (err == "HELPER_ERROR" ? " (результат збереження невідомий)" : ""));
                return er(err);
            }
            S.accepted.insert(eid);
            S.count[topic]++;
            for (auto& cid : S.subs[topic]) {
                auto it = S.byId.find(cid);
                if (it != S.byId.end()) to.push_back(it->second);
            }
        }
        // 4) push-доставка підписувачам (без S.mu), потім RES видавцю
        int delivered = 0;
        for (auto& r : to)
            if (r->send_line("EVT;EVENT;" + eid + ";" + topic + ";" + value)) {
                delivered++;
                J.log(r->id, eid, "DELIVER", topic + "=" + value);
            }
        return ok("PUBLISHED;" + eid + ";delivered=" + std::to_string(delivered));
    }
    if (op == "STATS") {
        if (argc != 0) return er("BAD_REQUEST");
        std::lock_guard<std::mutex> g(S.mu);
        std::string subs;
        for (auto& t : TOPICS) {
            std::string ids;
            for (auto& c : S.subs[t]) ids += (ids.empty() ? "" : ",") + c;
            subs += (subs.empty() ? "" : "|") + t + ":" + (ids.empty() ? "-" : ids);
        }
        return ok("BUILD=" + std::to_string(S.count["BUILD"]) + ";TEMP=" + std::to_string(S.count["TEMP"]) + ";SUBS=" + subs);
    }
    if (op == "METRICS") { // службова безпечна операція для T7
        if (argc != 0) return er("BAD_REQUEST");
        return ok("cpu_ms=" + std::to_string(cpu_ms()) + ";rss_kb=" + std::to_string(rss_kb()));
    }
    return er("UNKNOWN_OP");
}

// ===================================================================== потік клієнта
static void client_thread(std::shared_ptr<Session> sp) {
    Session& s = *sp;
    LineReader rd(s.fd, MAX_REQ);
    std::string line;
    bool quit = false;
    int rc;
    while (!quit && (rc = rd.read_line(line)) == LineReader::OK) {
        auto f = split(line);
        std::string rid = f.size() > 1 ? f[1] : "0";
        bool idOk = !rid.empty() && rid.size() <= 9 && std::all_of(rid.begin(), rid.end(), ::isdigit) && atol(rid.c_str()) > 0;
        std::string resp;
        if (f.size() < 4 || f[0] != "REQ" || !idOk) {
            resp = "RES;" + (idOk ? rid : std::string("0")) + ";ERR;BAD_REQUEST";
        } else if (!s.id.empty() && f[2] != s.id) {
            resp = "RES;" + rid + ";ERR;BAD_REQUEST"; // client_id не відповідає з'єднанню
        } else {
            resp = handle(s, f, quit);
        }
        J.log(s.id.empty() ? f.size() > 2 ? f[2] : "?" : s.id, rid, f.size() > 3 ? f[3] : "?", resp.substr(resp.find(';', 4) + 1));
        if (!s.send_line(resp)) break;
    }
    if (!quit) {
        const char* why = rc == LineReader::END ? "EOF без QUIT" : rc == LineReader::TOO_LONG ? "кадр > 512 Б" : "помилка recv / від'єднано";
        if (rc == LineReader::TOO_LONG) s.send_line("RES;0;ERR;BAD_REQUEST");
        J.log(s.id.empty() ? "?" : s.id, "-", "DISCONNECT", why);
        fprintf(stderr, "server: клієнт %s від'єднався (%s)\n", s.id.empty() ? "?" : s.id.c_str(), why);
    }
    {   // звільнити ресурси сеансу: ID, підписки (EVT від'єднаним не гарантується)
        std::lock_guard<std::mutex> g(S.mu);
        if (!s.id.empty()) {
            auto it = S.byId.find(s.id);
            if (it != S.byId.end() && it->second == sp) S.byId.erase(it);
            for (auto& t : S.subs) t.second.erase(s.id);
        }
        S.all.erase(sp);
    }
    {
        std::lock_guard<std::mutex> g(s.wmu);
        s.alive = false;
        close(s.fd);
    }
}

// ===================================================================== main
int main(int argc, char** argv) {
    int port = 50707;
    std::string archiveExe = "./archive", dir = ".";
    for (int i = 1; i + 1 < argc; i++) {
        if (!strcmp(argv[i], "--port")) port = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--archive")) archiveExe = argv[++i];
        else if (!strcmp(argv[i], "--dir")) dir = argv[++i];
    }
    if (port <= 1024 || port > 65535) { fprintf(stderr, "server: некоректний порт\n"); return 2; }
    signal(SIGPIPE, SIG_IGN);
    // SIGINT/SIGTERM обробляє окремий потік через sigwait (не асинхронний обробник)
    sigset_t ss;
    sigemptyset(&ss);
    sigaddset(&ss, SIGINT);
    sigaddset(&ss, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &ss, nullptr);

    if (!J.open(dir + "/journal.csv", "server")) { perror("journal"); return 1; }
    // Помічник запускається до створення потоків (fork у однопотоковому процесі)
    if (!helper.start(archiveExe, dir + "/events.csv", dir + "/archive_journal.csv")) return 1;

    g_listen = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (g_listen < 0) { perror("socket"); helper.stop(); return 1; }
    int one = 1;
    setsockopt(g_listen, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)port);                   // мережевий порядок байтів
    if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1) { fprintf(stderr, "inet_pton\n"); return 1; }
    if (bind(g_listen, (const sockaddr*)&addr, sizeof addr) != 0) { perror("bind"); helper.stop(); return 1; }
    if (listen(g_listen, 16) != 0) { perror("listen"); helper.stop(); return 1; }
    printf("server: PID=%d, Archive PID=%d, слухаю 127.0.0.1:%d\n", (int)getpid(), (int)helper.pid(), port);
    fflush(stdout);
    J.log("-", "-", "START", "port=" + std::to_string(port) + " archive_pid=" + std::to_string(helper.pid()));

    std::thread sigThread([&] {
        int sig = 0;
        sigwait(&ss, &sig);
        g_stopping = true;
        J.log("-", "-", "SIGNAL", sig == SIGINT ? "SIGINT" : "SIGTERM");
        shutdown(g_listen, SHUT_RDWR); // розблокувати accept
    });

    std::vector<std::thread> threads;
    while (!g_stopping) {
        int c = accept4(g_listen, nullptr, nullptr, SOCK_CLOEXEC); // новий сокет для конкретного клієнта
        if (c < 0) {
            if (errno == EINTR || errno == ECONNABORTED) continue;
            if (g_stopping) break;
            perror("accept");
            break;
        }
        timeval tv{2, 0}; // політика повільного одержувача: запис довше 2 с — від'єднання
        setsockopt(c, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
        set_nodelay(c);
        auto sp = std::make_shared<Session>(c);
        {
            std::lock_guard<std::mutex> g(S.mu);
            if (S.all.size() >= MAX_CLIENTS) {
                send_all(c, "RES;0;ERR;BUSY\n", true);
                close(c);
                continue;
            }
            S.all.insert(sp);
        }
        threads.emplace_back(client_thread, sp);
    }
    // Контрольоване завершення: від'єднати клієнтів, дочекатися потоків, зупинити Archive
    {
        std::lock_guard<std::mutex> g(S.mu);
        for (auto& p : S.all) shutdown(p->fd, SHUT_RDWR);
    }
    for (auto& t : threads) t.join();
    close(g_listen);
    helper.stop();
    if (!g_stopping) pthread_kill(sigThread.native_handle(), SIGTERM);
    sigThread.join();
    J.log("-", "-", "EXIT", "0");
    printf("server: завершено\n");
    return 0;
}