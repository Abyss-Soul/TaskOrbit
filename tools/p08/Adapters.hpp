#pragma once

#include "Ledger.hpp"
#include "Measurement.hpp"

#ifdef TASKORBIT_P08_TEST
namespace TaskOrbit::P08 {
/// Synchronously reports step, ticket and issuing worker id to the current test.
/// Only test processes provide this hook. No result. May block at a selected step.
void probe(unsigned step, std::uint64_t ticket, int id);
}
#endif

#include <LPRQueue.hpp>
#include <FAAArrayQueue.hpp>

namespace TaskOrbit::P08 {
static_assert(sizeof(std::uintptr_t) == sizeof(std::uint64_t));
static_assert(std::atomic<void*>::is_always_lock_free);
static_assert(std::atomic<std::uint64_t>::is_always_lock_free);

struct Orbit {
    TaskOrbit::LockFreeQueue queue;
    std::vector<TaskOrbit::Participant> tokens;

    /// Registers one token per worker before starting threads. Exclusive construction.
    /// Input count is in [2,128]. No result. Allocation or registration may throw.
    explicit Orbit(int count) : queue(1024, count, 8, 8) {
        tokens.reserve(count);
        for (int i = 0; i < count; ++i) tokens.push_back(queue.tryRegister().value());
    }

    /// Publishes a borrowed, aligned pointer p using worker id's exclusive token.
    /// Concurrent across workers. Returns false on backpressure and rejects token errors.
    bool enqueue(std::uint64_t* p, int id) {
        const auto status = queue.tryPush(tokens[id], reinterpret_cast<std::uintptr_t>(p));
        if (status == TaskOrbit::Status::NoSegment) return false;
        if (status != TaskOrbit::Status::Ok) throw std::logic_error("invalid enqueue token");
        return true;
    }

    /// Uses worker id's exclusive token concurrently with other workers.
    /// Returns a borrowed pointer, null on empty, or throws on a token error.
    std::uint64_t* dequeue(int id) {
        std::uint64_t value{};
        const auto status = queue.tryPop(tokens[id], value);
        if (status == TaskOrbit::Status::Empty) return nullptr;
        if (status != TaskOrbit::Status::Ok) throw std::logic_error("invalid dequeue token");
        return reinterpret_cast<std::uint64_t*>(value);
    }
};

struct Mutex {
    TaskOrbit::Control fifo;

    /// Allocates 8192 slots before publication. Worker count is unused.
    /// Exclusive construction. No result. Allocation may throw.
    explicit Mutex(int) { fifo.data.resize(TaskOrbit::P08::budget); }

    /// Enqueues a borrowed pointer p under the reference mutex. Worker id unused.
    /// Concurrent, potentially blocking. Returns false on a full ring.
    bool enqueue(std::uint64_t* p, int) {
        std::uint64_t value = reinterpret_cast<std::uintptr_t>(p);
        return fifo.transfer(true, &value, 1) == 1;
    }

    /// Dequeues under the reference mutex. Worker id unused. Concurrent, may block.
    /// Returns the borrowed address or null when empty.
    std::uint64_t* dequeue(int) {
        std::uint64_t value{};
        fifo.transfer(false, &value, 1);
        return reinterpret_cast<std::uint64_t*>(value);
    }
};

struct Direct {
    /// Creates a no-queue control. Exclusive setup. Ignores worker count. No result.
    explicit Direct(int) noexcept {}
};

/// Transfers a borrowed word pointer through queue for exclusive worker id.
/// On a read, replaces p with the result. Concurrent across workers. Returns
/// success or false on empty/backpressure. Propagates allocator or adapter errors.
template<class Queue>
bool transfer(Queue& queue, bool write, std::uint64_t*& p, int id) {
    if constexpr (std::is_same_v<Queue, TaskOrbit::P08::Direct>) {
        return true;
    } else {
        if (!write) {
            p = queue.dequeue(id);
            return p != nullptr;
        }
        if constexpr (std::is_void_v<decltype(queue.enqueue(p, id))>) {
            queue.enqueue(p, id);
            return true;
        } else {
            return queue.enqueue(p, id);
        }
    }
}
}
