// client.cpp — клієнт EventHub (ЛР №7, варіант 1). Linux, C++17.
// Режими:
//   client --port 50707 --id A                 команди зі stdin: SUB TEMP, PUB E1 TEMP 21, PROBE t1, STATS, UNSUB TEMP, QUIT
//                                              службові: WAITEVT <n> [timeout_ms] — дочекатися n подій (без sleep)
//   client --port 50707 --bench N [--count 50] [--csv t7.csv]   тестовий режим T7 (N з'єднань L1..LN)
// Окремий потік читання розрізняє RES (за request_id) і EVT (push-події) — події приходять без POLL.
#include <arpa/inet.h>
#include <netinet/in.h>
#include <signal.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <condition_variable>
#include <iostream>
#include <thread>

#include "proto.hpp"

using namespace proto;

static std::mutex g_out; // один рядок виводу за раз
static void say(const std::string& who, const std::string& msg) {
    std::lock_guard<std::mutex> g(g_out);
    printf("[%s %s] %s\n", who.c_str(), wall_time().substr(11).c_str(), msg.c_str());
    fflush(stdout);
}

class Conn {
public:
    Conn(std::string id, bool verbose) : id_(std::move(id)), verbose_(verbose) {}
    ~Conn() { close_now(); }

    bool connect_to(int port) {
        fd_ = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (fd_ < 0) { say(id_, std::string("socket: ") + strerror(errno)); return false; }
        sockaddr_in a{};
        a.sin_family = AF_INET;
        a.sin_port = htons((uint16_t)port);
        inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
        if (connect(fd_, (const sockaddr*)&a, sizeof a) != 0) { say(id_, std::string("connect: ") + strerror(errno)); return false; }
        set_nodelay(fd_);
        reader_ = std::thread([this] { read_loop(); });
        return true;
    }
    // Один незавершений REQ на з'єднання: надіслати і чекати RES з тим самим ID (скінченний тайм-аут).
    // Повертає: 1 — отримано RES, 0 — тайм-аут, -1 — з'єднання втрачено.
    int request(const std::string& opArgs, std::string& res, int timeout_ms = PROBE_TIMEOUT_MS) {
        long rid = ++rid_;
        std::string line = "REQ;" + std::to_string(rid) + ";" + id_ + ";" + opArgs;
        if (line.size() + 1 > MAX_REQ) { res = "(клієнт) запит > 512 Б"; return 0; }
        {
            std::lock_guard<std::mutex> g(mu_);
            waitId_ = rid;
            got_.clear();
        }
        if (verbose_) say(id_, "-> " + line);
        if (!send_all(fd_, line + "\n", true)) { res = std::string("send: ") + strerror(errno); return -1; }
        std::unique_lock<std::mutex> lk(mu_);
        bool done = cv_.wait_for(lk, std::chrono::milliseconds(timeout_ms), [&] { return !got_.empty() || closed_; });
        waitId_ = 0;
        if (!got_.empty()) { res = got_; return 1; }
        res = closed_ ? "з'єднання втрачено (результат невідомий)" : "тайм-аут відповіді";
        return done ? -1 : 0;
    }
    bool wait_events(int n, int timeout_ms) {
        std::unique_lock<std::mutex> lk(mu_);
        return cv_.wait_for(lk, std::chrono::milliseconds(timeout_ms), [&] { return events_ >= n || closed_; }) && events_ >= n;
    }
    int events() { std::lock_guard<std::mutex> g(mu_); return events_; }
    void close_now() {
        { std::lock_guard<std::mutex> g(mu_); closing_ = true; }
        if (fd_ >= 0) shutdown(fd_, SHUT_RDWR);
        if (reader_.joinable()) reader_.join();
        if (fd_ >= 0) { close(fd_); fd_ = -1; }
    }
    // Аварійне від'єднання без QUIT (для T5) — завершення процесу з закриттям сокета
    const std::string& id() const { return id_; }

private:
    void read_loop() {
        LineReader rd(fd_, MAX_MSG);
        std::string line;
        int rc;
        while ((rc = rd.read_line(line)) == LineReader::OK) {
            if (line.compare(0, 4, "EVT;") == 0) { // незалежна подія — не відповідь
                say(id_, "<= " + line);
                std::lock_guard<std::mutex> g(mu_);
                events_++;
                cv_.notify_all();
                continue;
            }
            auto f = split(line);
            std::lock_guard<std::mutex> g(mu_);
            if (f.size() >= 3 && f[0] == "RES" && waitId_ && f[1] == std::to_string(waitId_)) {
                got_ = line;
                cv_.notify_all();
            } else if (verbose_) {
                say(id_, "?? неочікуване: " + line);
            }
        }
        std::lock_guard<std::mutex> g(mu_);
        if (verbose_ && !closing_) say(id_, rc == LineReader::END ? "сервер закрив з'єднання" : "помилка читання з'єднання");
        closed_ = true;
        cv_.notify_all();
    }
    std::string id_;
    bool verbose_;
    int fd_ = -1;
    std::thread reader_;
    std::mutex mu_;
    std::condition_variable cv_;
    long rid_ = 0, waitId_ = 0;
    std::string got_;
    int events_ = 0;
    bool closed_ = false, closing_ = false;
};

// ===================================================================== інтерактивний / скриптовий режим
static int run_client(int port, const std::string& id) {
    say(id, "client PID=" + std::to_string(getpid()) + ", з'єднання з 127.0.0.1:" + std::to_string(port));
    Conn c(id, true);
    if (!c.connect_to(port)) return 1;
    std::string res;
    if (c.request("HELLO", res) != 1) { say(id, "HELLO: " + res); return 1; }
    say(id, "<- " + res);
    if (res.find(";OK;") == std::string::npos) return 1;
    std::string line;
    bool quitSent = false;
    while (std::getline(std::cin, line)) {
        if (line.empty() || line[0] == '#') continue;
        auto w = split(line, ' ');
        if (w[0] == "WAITEVT") { // дочекатися фактичної події (скінченний тайм-аут), а не sleep
            int n = w.size() > 1 ? atoi(w[1].c_str()) : 1, t = w.size() > 2 ? atoi(w[2].c_str()) : 5000;
            bool ok = c.wait_events(n, t);
            say(id, std::string("WAITEVT ") + std::to_string(n) + ": " + (ok ? "OK" : "тайм-аут, отримано " + std::to_string(c.events())));
            continue;
        }
        bool bad = false;
        for (auto& x : w) if (!clean_field(x) || x.empty()) bad = true;
        if (bad) { say(id, "(клієнт) недопустимий символ у полі"); continue; }
        std::string opArgs = join(w, 0);
        int r = c.request(opArgs, res);
        say(id, (r == 1 ? "<- " : "!! ") + res);
        if (r < 0) return 3;
        if (w[0] == "QUIT") { quitSent = true; break; }
    }
    if (!quitSent && c.request("QUIT", res) == 1) say(id, "<- " + res);
    c.close_now();
    return 0;
}

// ===================================================================== T7: N з'єднань, по 50 PROBE
static int run_bench(int port, int n, int count, const std::string& csv) {
    std::vector<std::unique_ptr<Conn>> cs;
    std::string res;
    for (int i = 1; i <= n; i++) {
        auto c = std::make_unique<Conn>("L" + std::to_string(i), false);
        if (!c->connect_to(port) || c->request("HELLO", res) != 1 || res.find(";OK;") == std::string::npos) {
            fprintf(stderr, "bench: L%d HELLO: %s\n", i, res.c_str());
            return 1;
        }
        cs.push_back(std::move(c));
    }
    auto metric = [&](long& cpu, long& rss) {
        cs[0]->request("METRICS", res);
        auto f = split(res);
        cpu = rss = -1;
        for (auto& x : f) {
            if (!x.compare(0, 7, "cpu_ms=")) cpu = atol(x.c_str() + 7);
            if (!x.compare(0, 7, "rss_kb=")) rss = atol(x.c_str() + 7);
        }
    };
    long cpu0, rss0, cpu1, rss1;
    metric(cpu0, rss0);
    std::vector<int> ok(n, 0), errs(n, 0);
    std::vector<double> sumRtt(n, 0);
    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    std::vector<std::thread> th;
    for (int i = 0; i < n; i++)
        th.emplace_back([&, i] {
            ready++;
            while (!go) std::this_thread::yield(); // старт після підключення всіх
            for (int k = 1; k <= count; k++) {
                std::string r, tok = cs[i]->id() + "-" + std::to_string(k);
                double t0 = mono_ms();
                int rc = cs[i]->request("PROBE;" + tok, r);
                double dt = mono_ms() - t0;
                if (rc == 1 && r.find(";OK;PROBE;" + tok) != std::string::npos) { ok[i]++; sumRtt[i] += dt; }
                else errs[i]++;
            }
        });
    while (ready < n) std::this_thread::yield();
    double t0 = mono_ms();
    go = true;
    for (auto& t : th) t.join();
    double T = (mono_ms() - t0) / 1000.0;
    metric(cpu1, rss1);
    int S = 0, E = 0;
    double sr = 0;
    for (int i = 0; i < n; i++) { S += ok[i]; E += errs[i]; sr += sumRtt[i]; }
    double rtt = S ? sr / S : 0;
    printf("N=%d S/E=%d/%d T=%.3f с RTT=%.3f мс S/T=%.1f зап./с CPU=%ld мс RAM=%ld КБ (RAM до серії %ld КБ)\n", n, S, E, T, rtt,
           S / T, cpu1 - cpu0, rss1, rss0);
    if (!csv.empty()) {
        FILE* f = fopen(csv.c_str(), "a");
        if (f) {
            fprintf(f, "%d;%d;%d;%.4f;%.4f;%.1f;%ld;%ld\n", n, S, E, T, rtt, S / T, cpu1 - cpu0, rss1);
            fclose(f);
        }
    }
    for (auto& c : cs) { c->request("QUIT", res); c->close_now(); }
    return E == 0 ? 0 : 1;
}

int main(int argc, char** argv) {
    signal(SIGPIPE, SIG_IGN);
    int port = 50707, bench = 0, count = 50;
    std::string id, csv;
    for (int i = 1; i + 1 < argc; i++) {
        if (!strcmp(argv[i], "--port")) port = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--id")) id = argv[++i];
        else if (!strcmp(argv[i], "--bench")) bench = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--count")) count = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--csv")) csv = argv[++i];
    }
    if (bench > 0) return run_bench(port, bench, count, csv);
    if (id.empty()) {
        fprintf(stderr, "Використання: client --port P --id A|B|C  або  client --port P --bench N [--count 50] [--csv f]\n");
        return 2;
    }
    return run_client(port, id);
}
