#pragma once

#include <algorithm>
#include <cstdint>
#include <deque>
#include <vector>

namespace TaskOrbit {
enum class Action { Push, Pop, Empty, Rejected };
struct Operation {
    std::uint64_t start, finish, thread;
    TaskOrbit::Action action;
    std::uint64_t value;
    bool resourceFailure = false;
};

/// Searches serial orders of completed operations in history, respecting intervals
/// and thread order. Private fifo, final drain and used mask describe the search.
/// Concurrent on immutable inputs. Returns false for impossible or oversized histories.
inline bool explains(const std::vector<TaskOrbit::Operation>& history,
                     std::deque<std::uint64_t> fifo,
                     const std::vector<std::uint64_t>& drain, std::uint64_t used = 0) {
    if (history.size() > 16) {
        return false;
    }
    if (used == (1ull << history.size()) - 1) {
        return std::equal(fifo.begin(), fifo.end(), drain.begin(), drain.end());
    }
    for (std::size_t i = 0; i < history.size(); ++i) {
        if (used & (1ull << i)) {
            continue;
        }
        const auto& op = history[i];
        bool blocked = op.start >= op.finish;
        for (std::size_t j = 0; j < history.size(); ++j) {
            const auto& prev = history[j];
            if (!(used & (1ull << j)) && (prev.finish < op.start ||
                (j < i && prev.thread == op.thread))) {
                blocked = true;
            }
        }
        if (blocked) {
            continue;
        }
        auto next = fifo;
        if (op.action == TaskOrbit::Action::Push) {
            next.push_back(op.value);
        } else if (op.action == TaskOrbit::Action::Pop) {
            if (next.empty() || next.front() != op.value) {
                continue;
            }
            next.pop_front();
        } else if (op.action == TaskOrbit::Action::Empty ? !next.empty() : !op.resourceFailure) {
            continue;
        }
        if (TaskOrbit::explains(history, next, drain, used | (1ull << i))) {
            return true;
        }
    }
    return false;
}
}
