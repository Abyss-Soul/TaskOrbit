#pragma once

#include <atomic>
#include <cstdint>
#include <limits>
#include <memory>
#include <new>

namespace TaskOrbit::Detail {
static_assert(std::atomic<std::uint64_t>::is_always_lock_free);
inline constexpr std::uint64_t none = std::numeric_limits<std::uint64_t>::max();
inline constexpr std::uint64_t mask = (1ull << 21) - 1;

enum class Event {
    Root, Protected, Verified, Release, Ticket, Metadata, Claimed, Returned,
    Publish, Published, Help, Retry, Read, Write, End, Tail, Head, Retired,
    Scan, Checking, Blocked, Reuse, Reset, Prepared, Linked, Rollback,
    BeforeReady, Ready, Allocate, PushItem, PopItem, Observed, Miss, Recheck, Count
};

#ifdef TASKORBIT_TRACE
inline thread_local void (*observer)(TaskOrbit::Detail::Event, std::uint64_t, std::uint64_t) noexcept = nullptr;
inline thread_local std::uint64_t failAt = TaskOrbit::Detail::none;
#endif

/// Notifies only this test thread about event and its optional two coordinates.
/// Concurrent across threads. No return value or production callback.
inline void trace(TaskOrbit::Detail::Event event, std::uint64_t first = 0,
                  std::uint64_t second = 0) noexcept {
#ifdef TASKORBIT_TRACE
    if (TaskOrbit::Detail::observer) {
        TaskOrbit::Detail::observer(event, first, second);
    }
#else
    static_cast<void>(event);
    static_cast<void>(first);
    static_cast<void>(second);
#endif
}

/// Checks the thread-local allocation fault countdown before each allocation.
/// No parameters or result. May throw bad_alloc only in test builds.
inline void allocation() {
#ifdef TASKORBIT_TRACE
    TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Allocate);
    if (TaskOrbit::Detail::failAt != TaskOrbit::Detail::none && !TaskOrbit::Detail::failAt--) {
        throw std::bad_alloc{};
    }
#endif
}

/// Combines a 43-bit generation and a 21-bit code. Pure and concurrent.
/// Returns the complete atomic cell value.
constexpr std::uint64_t pack(std::uint64_t generation, std::uint64_t code) noexcept {
    return (generation << 21) | code;
}

struct Position {
    std::uint64_t ticket;
    std::uint64_t word;
    bool end;
};

struct Ring {
    const std::uint64_t width;
    const std::uint64_t capacity;
    std::unique_ptr<std::atomic<std::uint64_t>[]> cells;
    std::atomic<std::uint64_t> head{}, tail{};

    /// Allocates an unpublished ring for size indices, initially full iff freeRing.
    /// Requires exclusive access. No return value. Allocation can throw bad_alloc.
    Ring(std::uint64_t size, bool freeRing)
        : width(freeRing ? size : size * 2), capacity(size) {
        TaskOrbit::Detail::allocation();
        cells = std::make_unique<std::atomic<std::uint64_t>[]>(width);
        reset();
    }

    /// Reinitializes cells and cursors under exclusive ownership.
    /// No parameters or return value.
    void reset() noexcept {
        head.store(width == capacity ? 0 : width);
        tail.store(width);
        for (std::uint64_t i = 0; i < width; ++i) {
            cells[i].store(width == capacity ? i : 0);
        }
    }

    /// Finds a publishable slot or matching END, helping concurrent publishers.
    /// Requires segment protection or private ownership. No parameters. Returns a snapshot.
    TaskOrbit::Detail::Position position() noexcept {
        for (;;) {
            auto t = tail.load();
            const auto word = cells[t % width].load();
            const auto generation = word >> 21;
            if (generation + 1 == t / width) {
                return {t, word, false};
            }
            if (generation == t / width) {
                if ((word & TaskOrbit::Detail::mask) >= capacity) {
                    return {t, word, true};
                }
                TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Help, width, t);
                tail.compare_exchange_strong(t, t + 1);
            }
        }
    }

    /// Tries one ordinary publication or seal at a non-END snapshot pos.
    /// Concurrent under protection. Caller owns code until true transfers ownership.
    bool publish(TaskOrbit::Detail::Position pos, std::uint64_t code) noexcept {
        auto t = pos.ticket;
        const auto next = TaskOrbit::Detail::pack(t / width, code);
        TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Publish, width, code);
        if (!cells[t % width].compare_exchange_strong(pos.word, next)) {
            TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Retry, width, code);
            return false;
        }
        if (code < capacity) {
            TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Published, width, code);
            tail.compare_exchange_strong(t, t + 1);
        }
        return true;
    }

    /// Claims an index under protection or private ownership with concurrent peers.
    /// No parameters. Returns the index, unconsumed END code or none on verified empty.
    std::uint64_t take() noexcept {
        for (;;) {
            auto h = head.load();
            TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Ticket, width, h);
            const auto word = cells[h % width].load();
            TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Metadata, width, h);
            const auto generation = word >> 21;
            if (generation == h / width) {
                const auto code = word & TaskOrbit::Detail::mask;
                if (code >= capacity) {
                    if (head.load() == h) {
                        return code;
                    }
                } else if (head.compare_exchange_strong(h, h + 1)) {
                    TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Claimed, width, code);
                    return code;
                }
            } else if (generation + 1 == h / width && head.load() == h) {
                return TaskOrbit::Detail::none;
            }
        }
    }
};
}
