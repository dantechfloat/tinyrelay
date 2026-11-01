// Intrusive doubly-linked deadline list. Every entry in one list shares the
// same timeout, so appending at the tail keeps it sorted by deadline and the
// sweep only ever looks at the head.
#pragma once

#include <cstdint>

namespace tr {

struct TimerNode {
    TimerNode* prev = nullptr;
    TimerNode* next = nullptr;
    uint64_t deadline_ms = 0;

    bool linked() const { return prev != nullptr; }
};

class TimerList {
public:
    TimerList() { head_.prev = head_.next = &head_; }
    TimerList(const TimerList&) = delete;
    TimerList& operator=(const TimerList&) = delete;

    bool empty() const { return head_.next == &head_; }
    TimerNode* front() { return empty() ? nullptr : head_.next; }

    void push_back(TimerNode* n, uint64_t deadline_ms) {
        n->deadline_ms = deadline_ms;
        n->prev = head_.prev;
        n->next = &head_;
        head_.prev->next = n;
        head_.prev = n;
    }

    static void unlink(TimerNode* n) {
        if (!n->linked()) return;
        n->prev->next = n->next;
        n->next->prev = n->prev;
        n->prev = n->next = nullptr;
    }

    void move_to_back(TimerNode* n, uint64_t deadline_ms) {
        unlink(n);
        push_back(n, deadline_ms);
    }

private:
    TimerNode head_;
};

}  // namespace tr
