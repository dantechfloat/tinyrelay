// Per-worker pools for the transfer resources a direction borrows only while
// it has bytes in flight: kernel pipes (splice mode) or heap buffers
// (copy mode). Idle sessions therefore hold neither, which keeps fd count
// and pipe-page accounting proportional to *active* transfers.
#pragma once

#include <fcntl.h>
#include <unistd.h>

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <vector>

namespace tr {

struct Pipe {
    int r = -1, w = -1;
    uint32_t cap = 0;  // actual capacity in bytes (may be below requested)

    bool valid() const { return r >= 0; }
};

class PipePool {
public:
    PipePool(std::size_t want_size, std::size_t max_idle)
        : want_(want_size), max_idle_(max_idle) {}
    PipePool(const PipePool&) = delete;
    PipePool& operator=(const PipePool&) = delete;

    ~PipePool() {
        for (auto& p : idle_) close_pipe(p);
    }

    // Returns false (with errno set) when no pipe could be created.
    bool get(Pipe& out) {
        if (!idle_.empty()) {
            out = idle_.back();
            idle_.pop_back();
            return true;
        }
        int fds[2];
        if (pipe2(fds, O_NONBLOCK | O_CLOEXEC) < 0) return false;
        out.r = fds[0];
        out.w = fds[1];
        // Unprivileged users past fs.pipe-user-pages-soft cannot grow pipes;
        // fall back to whatever capacity the kernel gave us.
        int sz = fcntl(out.w, F_SETPIPE_SZ, static_cast<int>(want_));
        if (sz < 0) sz = fcntl(out.w, F_GETPIPE_SZ);
        out.cap = sz > 0 ? static_cast<uint32_t>(sz) : 4096;
        return true;
    }

    // Only empty pipes are recycled; one with residual bytes is closed.
    void put(Pipe& p, bool empty) {
        if (!p.valid()) return;
        if (empty && idle_.size() < max_idle_)
            idle_.push_back(p);
        else
            close_pipe(p);
        p = Pipe{};
    }

private:
    static void close_pipe(Pipe& p) {
        close(p.r);
        close(p.w);
    }

    std::size_t want_;
    std::size_t max_idle_;
    std::vector<Pipe> idle_;
};

class BufferPool {
public:
    BufferPool(std::size_t size, std::size_t max_idle) : size_(size), max_idle_(max_idle) {}
    BufferPool(const BufferPool&) = delete;
    BufferPool& operator=(const BufferPool&) = delete;

    ~BufferPool() {
        for (char* b : idle_) free(b);
    }

    std::size_t size() const { return size_; }

    char* get() {
        if (!idle_.empty()) {
            char* b = idle_.back();
            idle_.pop_back();
            return b;
        }
        return static_cast<char*>(malloc(size_));
    }

    void put(char* b) {
        if (!b) return;
        if (idle_.size() < max_idle_)
            idle_.push_back(b);
        else
            free(b);
    }

private:
    std::size_t size_;
    std::size_t max_idle_;
    std::vector<char*> idle_;
};

}  // namespace tr
