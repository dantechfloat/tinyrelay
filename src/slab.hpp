// Fixed-size object pool: chunked storage plus an intrusive free list, so a
// warmed-up worker never touches the global allocator per connection.
#pragma once

#include <cstddef>
#include <memory>
#include <new>
#include <utility>
#include <vector>

namespace tr {

template <typename T, std::size_t ChunkObjects = 256>
class Slab {
    union Slot {
        Slot* next;
        alignas(T) unsigned char storage[sizeof(T)];
    };

public:
    Slab() = default;
    Slab(const Slab&) = delete;
    Slab& operator=(const Slab&) = delete;

    template <typename... Args>
    T* make(Args&&... args) {
        if (!free_) grow();
        Slot* s = free_;
        free_ = s->next;
        return ::new (static_cast<void*>(s->storage)) T(std::forward<Args>(args)...);
    }

    void destroy(T* p) {
        p->~T();
        Slot* s = reinterpret_cast<Slot*>(p);
        s->next = free_;
        free_ = s;
    }

private:
    void grow() {
        chunks_.push_back(std::make_unique<Slot[]>(ChunkObjects));
        Slot* c = chunks_.back().get();
        for (std::size_t i = 0; i < ChunkObjects; ++i) {
            c[i].next = free_;
            free_ = &c[i];
        }
    }

    std::vector<std::unique_ptr<Slot[]>> chunks_;
    Slot* free_ = nullptr;
};

}  // namespace tr
