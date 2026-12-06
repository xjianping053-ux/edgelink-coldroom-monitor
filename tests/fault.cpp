#include <sqlite3.h>

#include <chrono>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

extern "C" int __real_sqlite3_step(sqlite3_stmt* statement);
extern "C" ssize_t __real_send(int fd, const void* data, size_t size, int flags);

extern "C" int __wrap_sqlite3_step(sqlite3_stmt* statement) {
    const auto* gate = std::getenv("EDGELINK_TEST_WRITE_GATE");
    if (gate != nullptr && std::strncmp(sqlite3_sql(statement), "INSERT", 6) == 0 &&
        access(gate, F_OK) != 0) {
        std::ofstream marker("writer_waiting");
        marker.close();
        while (access(gate, F_OK) != 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    }
    return __real_sqlite3_step(statement);
}

extern "C" ssize_t __wrap_send(int fd, const void* data, size_t size, int flags) {
    if (std::getenv("EDGELINK_TEST_EXIT_BEFORE_ACK") != nullptr &&
        size == 3 && std::memcmp(data, "OK\n", 3) == 0) {
        _exit(99);
    }
    return __real_send(fd, data, size, flags);
}
