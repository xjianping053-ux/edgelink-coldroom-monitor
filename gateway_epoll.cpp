#include <arpa/inet.h>
#include <cerrno>
#include <charconv>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <sqlite3.h>
#include <string>
#include <string_view>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <unordered_map>
#include <utility>

struct Client {
    int fd;
    std::string received;
    std::string_view reply;
    std::size_t sent = 0;
};

constexpr std::size_t max_pending_writes = 128;
constexpr std::size_t max_clients = 1024;
constexpr std::size_t max_line_bytes = 4096;
constexpr std::uint64_t listener_id = 0;
constexpr std::uint64_t writer_id = 1;

struct DeviceMessage {
    std::string device_id;
    std::int64_t sequence = 0;
    double temperature = 0;
};

enum class StoreResult { accepted, conflict, failed };

class MessageStore {
public:
    bool open() {
        sqlite3* connection = nullptr;
        const int open_result = sqlite3_open("edgelink.db", &connection);
        database.reset(connection);
        if (open_result != SQLITE_OK) {
            report_error("open database", open_result);
            return false;
        }

        const char* setup =
            "PRAGMA journal_mode=WAL;"
            "PRAGMA synchronous=FULL;"
            "CREATE TABLE IF NOT EXISTS messages ("
            "device_id TEXT NOT NULL, sequence_id INTEGER NOT NULL, "
            "temperature REAL NOT NULL, PRIMARY KEY (device_id, sequence_id));"
            "CREATE TABLE IF NOT EXISTS device_receipts ("
            "device_id TEXT PRIMARY KEY, received_at INTEGER NOT NULL);"
            "CREATE TRIGGER IF NOT EXISTS record_latest_sample_receipt AFTER INSERT ON messages "
            "WHEN NEW.sequence_id = (SELECT max(sequence_id) FROM messages "
            "WHERE device_id = NEW.device_id) BEGIN "
            "INSERT INTO device_receipts (device_id, received_at) "
            "VALUES (NEW.device_id, CAST(strftime('%s', 'now') AS INTEGER)) "
            "ON CONFLICT (device_id) DO UPDATE SET received_at = excluded.received_at; END;";
        const int setup_result = sqlite3_exec(database.get(), setup, nullptr, nullptr, nullptr);
        if (setup_result != SQLITE_OK) {
            report_error("initialize database", setup_result);
            return false;
        }

        // Same key and value is a retransmission. A different value leaves the row untouched.
        const char* sql =
            "INSERT INTO messages (device_id, sequence_id, temperature) VALUES (?, ?, ?) "
            "ON CONFLICT (device_id, sequence_id) DO UPDATE SET temperature = excluded.temperature "
            "WHERE messages.temperature = excluded.temperature;";
        sqlite3_stmt* statement = nullptr;
        const int prepare_result = sqlite3_prepare_v2(database.get(), sql, -1, &statement, nullptr);
        insert.reset(statement);
        if (prepare_result != SQLITE_OK) {
            report_error("prepare message insert", prepare_result);
            return false;
        }
        return true;
    }

    StoreResult save(const DeviceMessage& message) {
        auto* statement = insert.get();
        int result = sqlite3_bind_text64(statement, 1, message.device_id.data(),
                                        message.device_id.size(), SQLITE_TRANSIENT, SQLITE_UTF8);
        if (result == SQLITE_OK) {
            result = sqlite3_bind_int64(statement, 2, message.sequence);
        }
        if (result == SQLITE_OK) {
            result = sqlite3_bind_double(statement, 3, message.temperature);
        }
        if (result == SQLITE_OK) {
            result = sqlite3_step(statement);
        }
        if (result != SQLITE_DONE) {
            report_error("save message", result);
            sqlite3_reset(statement);
            return StoreResult::failed;
        }

        const int changed = sqlite3_changes(database.get());
        result = sqlite3_reset(statement);
        if (result != SQLITE_OK) {
            report_error("finish message insert", result);
            return StoreResult::failed;
        }
        return changed == 1 ? StoreResult::accepted : StoreResult::conflict;
    }

private:
    void report_error(const char* action, int result) const {
        const char* detail = database ? sqlite3_errmsg(database.get()) : sqlite3_errstr(result);
        std::fprintf(stderr, "%s: %s\n", action, detail);
    }

    std::unique_ptr<sqlite3, decltype(&sqlite3_close)> database{nullptr, sqlite3_close};
    std::unique_ptr<sqlite3_stmt, decltype(&sqlite3_finalize)> insert{nullptr, sqlite3_finalize};
};

struct WriteJob {
    std::uint64_t session;
    DeviceMessage message;
};

struct WriteResult {
    std::uint64_t session;
    StoreResult result;
};

class DatabaseWriter {
public:
    explicit DatabaseWriter(MessageStore& store) : store(store) {}

    ~DatabaseWriter() {
        if (worker.joinable()) {
            {
                std::lock_guard<std::mutex> lock(mutex);
                stopping = true;
            }
            ready.notify_one();
            worker.join();
        }
        if (notification != -1) {
            close(notification);
        }
    }

    bool start() {
        notification = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        if (notification == -1) {
            std::perror("eventfd");
            return false;
        }
        worker = std::thread(&DatabaseWriter::run, this);
        return true;
    }

    int fd() const { return notification; }

    bool submit(std::uint64_t session, DeviceMessage message) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (pending == max_pending_writes) {
                return false;
            }
            jobs.push_back({session, std::move(message)});
            ++pending;
        }
        ready.notify_one();
        return true;
    }

    std::deque<WriteResult> take_results() {
        std::uint64_t signals;
        while (read(notification, &signals, sizeof(signals)) == -1 && errno == EINTR) {
        }
        std::deque<WriteResult> completed;
        std::lock_guard<std::mutex> lock(mutex);
        completed.swap(results);
        pending -= completed.size();
        return completed;
    }

private:
    void run() {
        while (true) {
            WriteJob job;
            {
                std::unique_lock<std::mutex> lock(mutex);
                ready.wait(lock, [this] { return stopping || !jobs.empty(); });
                if (stopping) {
                    return;
                }
                job = std::move(jobs.front());
                jobs.pop_front();
            }

            const auto result = store.save(job.message);
            {
                std::lock_guard<std::mutex> lock(mutex);
                results.push_back({job.session, result});
            }
            const std::uint64_t signal = 1;
            while (write(notification, &signal, sizeof(signal)) == -1 && errno == EINTR) {
            }
        }
    }

    MessageStore& store;
    int notification = -1;
    std::thread worker;
    std::mutex mutex;
    std::condition_variable ready;
    std::deque<WriteJob> jobs;
    std::deque<WriteResult> results;
    std::size_t pending = 0;  // Queued, writing, or waiting for the event loop.
    bool stopping = false;
};

std::optional<DeviceMessage> parse_message(const std::string& line) {
    std::istringstream fields(line);
    DeviceMessage message;
    std::string sequence;
    std::string measurement;
    std::string extra;
    if (!(fields >> message.device_id >> sequence >> measurement) || fields >> extra) {
        return std::nullopt;
    }

    constexpr std::string_view device_id_chars =
        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_";
    if (message.device_id.find_first_not_of(device_id_chars) != std::string::npos) {
        return std::nullopt;
    }

    const auto sequence_end = sequence.data() + sequence.size();
    const auto sequence_result = std::from_chars(sequence.data(), sequence_end, message.sequence);
    if (sequence_result.ec != std::errc{} || sequence_result.ptr != sequence_end ||
        sequence.front() == '-') {
        return std::nullopt;
    }

    constexpr std::string_view temperature_prefix = "temperature=";
    if (measurement.compare(0, temperature_prefix.size(), temperature_prefix) != 0) {
        return std::nullopt;
    }
    const auto temperature_end = measurement.data() + measurement.size();
    const auto temperature_result = std::from_chars(
        measurement.data() + temperature_prefix.size(), temperature_end, message.temperature);
    if (temperature_result.ec != std::errc{} || temperature_result.ptr != temperature_end ||
        !std::isfinite(message.temperature)) {
        return std::nullopt;
    }

    return message;
}

bool watch(int epoll_fd, int operation, int fd, std::uint32_t interests, std::uint64_t session) {
    epoll_event event{};
    event.events = interests;
    event.data.u64 = session;
    if (epoll_ctl(epoll_fd, operation, fd, &event) == -1) {
        std::perror("epoll_ctl");
        return false;
    }
    return true;
}

bool retry_io(int error) {
    return error == EAGAIN || error == EWOULDBLOCK || error == EINTR;
}

bool process_line(int epoll_fd, std::uint64_t session, Client& client, DatabaseWriter& writer) {
    const auto newline = client.received.find('\n');
    const auto length = newline == std::string::npos ? client.received.size() : newline;
    if (length > max_line_bytes) {
        return false;
    }
    if (newline == std::string::npos) {
        return watch(epoll_fd, EPOLL_CTL_MOD, client.fd, EPOLLIN, session);
    }

    auto message = parse_message(client.received.substr(0, newline));
    client.received.erase(0, newline + 1);
    if (!message) {
        client.reply = "ERR\n";
        return watch(epoll_fd, EPOLL_CTL_MOD, client.fd, EPOLLOUT, session);
    }
    if (!writer.submit(session, std::move(*message))) {
        std::fprintf(stderr, "database queue full; closing session %llu\n",
                     static_cast<unsigned long long>(session));
        return false;
    }
    // Pause reads until this message is committed and its response is sent.
    return watch(epoll_fd, EPOLL_CTL_MOD, client.fd, 0, session);
}

bool read_client(int epoll_fd, std::uint64_t session, Client& client, DatabaseWriter& writer) {
    char buffer[256];
    const ssize_t count = recv(client.fd, buffer, sizeof(buffer), 0);
    if (count == -1) {
        if (retry_io(errno)) {
            return true;
        }
        std::perror("recv");
        return false;
    }
    if (count == 0) {
        return false;
    }
    client.received.append(buffer, static_cast<std::size_t>(count));
    return process_line(epoll_fd, session, client, writer);
}

bool write_client(int epoll_fd, std::uint64_t session, Client& client, DatabaseWriter& writer) {
    const ssize_t count = send(client.fd, client.reply.data() + client.sent,
                               client.reply.size() - client.sent, MSG_NOSIGNAL);
    if (count == -1) {
        if (retry_io(errno)) {
            return true;
        }
        std::perror("send");
        return false;
    }
    if (count == 0) {
        return false;
    }

    client.sent += static_cast<std::size_t>(count);
    if (client.sent < client.reply.size()) {
        return true;
    }
    client.reply = {};
    client.sent = 0;
    return process_line(epoll_fd, session, client, writer);
}

int main(int argc, char* argv[]) {
    unsigned int port = 9000;
    if (argc > 1) {
        const std::string_view argument(argv[1]);
        const auto end = argument.data() + argument.size();
        const auto parsed = std::from_chars(argument.data(), end, port);
        if (argc != 2 || parsed.ec != std::errc{} || parsed.ptr != end || port > 65535) {
            std::fprintf(stderr, "Usage: %s [port]\n", argv[0]);
            return 1;
        }
    }

    const int server = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
    if (server == -1) {
        std::perror("socket");
        return 1;
    }
    const int reuse_address = 1;
    if (setsockopt(server, SOL_SOCKET, SO_REUSEADDR,
                   &reuse_address, sizeof(reuse_address)) == -1) {
        std::perror("setsockopt SO_REUSEADDR");
        return 1;
    }

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(static_cast<std::uint16_t>(port));
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (bind(server, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) == -1) {
        std::perror("bind");
        return 1;
    }
    if (listen(server, SOMAXCONN) == -1) {
        std::perror("listen");
        return 1;
    }

    const int epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    if (epoll_fd == -1) {
        std::perror("epoll_create1");
        return 1;
    }
    if (!watch(epoll_fd, EPOLL_CTL_ADD, server, EPOLLIN, listener_id)) {
        return 1;
    }

    MessageStore store;
    if (!store.open()) {
        return 1;
    }
    DatabaseWriter writer(store);
    if (!writer.start() || !watch(epoll_fd, EPOLL_CTL_ADD, writer.fd(), EPOLLIN, writer_id)) {
        return 1;
    }

    socklen_t address_size = sizeof(address);
    if (getsockname(server, reinterpret_cast<sockaddr*>(&address), &address_size) == -1) {
        std::perror("getsockname");
        return 1;
    }
    std::unordered_map<std::uint64_t, Client> clients;
    std::uint64_t next_session = writer_id + 1;
    epoll_event events[16];
    std::printf("Listening on 127.0.0.1:%u\n", static_cast<unsigned int>(ntohs(address.sin_port)));
    std::fflush(stdout);

    while (true) {
        const int ready = epoll_wait(epoll_fd, events, 16, -1);
        if (ready == -1) {
            if (errno == EINTR) {
                continue;
            }
            std::perror("epoll_wait");
            return 1;
        }

        for (int i = 0; i < ready; ++i) {
            const auto session = events[i].data.u64;
            if (session == listener_id) {
                const int client = accept4(server, nullptr, nullptr, SOCK_NONBLOCK);
                if (client == -1) {
                    if (!retry_io(errno)) {
                        std::perror("accept4");
                    }
                    continue;
                }
                const auto new_session = next_session++;
                if (clients.size() == max_clients ||
                    !watch(epoll_fd, EPOLL_CTL_ADD, client, EPOLLIN, new_session)) {
                    close(client);
                } else {
                    clients.emplace(new_session, Client{client, {}, {}, 0});
                }
                continue;
            }

            if (session == writer_id) {
                for (const auto& completed : writer.take_results()) {
                    const auto found = clients.find(completed.session);
                    if (found == clients.end()) {
                        continue;
                    }
                    auto& client = found->second;
                    client.reply = completed.result == StoreResult::accepted ? "OK\n" : "ERR\n";
                    if (completed.result == StoreResult::failed ||
                        !watch(epoll_fd, EPOLL_CTL_MOD, client.fd, EPOLLOUT, completed.session)) {
                        close(client.fd);
                        clients.erase(found);
                    }
                }
                continue;
            }

            const auto found = clients.find(session);
            if (found == clients.end()) {
                continue;
            }
            auto& client = found->second;
            const auto flags = events[i].events;
            if ((flags & (EPOLLERR | EPOLLHUP)) != 0 ||
                ((flags & EPOLLIN) != 0 && !read_client(epoll_fd, session, client, writer)) ||
                ((flags & EPOLLOUT) != 0 && !write_client(epoll_fd, session, client, writer))) {
                close(client.fd);
                clients.erase(found);
            }
        }
    }
}
