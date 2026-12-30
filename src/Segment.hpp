#pragma once

#include "Ring.hpp"
#include <TaskOrbit/LockFreeQueue.hpp>
#include <stdexcept>

namespace TaskOrbit::Detail {
inline constexpr std::uint64_t maximum = 1ull << 20;

/// Computes the production AQ stop ticket for a validated capacity.
/// Pure and concurrent. Returns the first ticket reserved for END.
constexpr std::uint64_t boundary(std::uint64_t capacity) noexcept {
    return capacity << 42;
}

/// Adds count objects of bytes each to base without overflowing size_t.
/// Pure and concurrent. Returns total or throws length_error on overflow.
inline std::size_t storage(std::size_t base, std::uint64_t count, std::size_t bytes) {
    if (bytes && count > (std::numeric_limits<std::size_t>::max() - base) / bytes) {
        throw std::length_error("queue storage");
    }
    return base + count * bytes;
}

struct Record {
    std::atomic<std::uint64_t> registered{}, hazard{TaskOrbit::Detail::none};
};

struct Pin {
    TaskOrbit::Detail::Record& slot;
    std::uint64_t id;

    /// Protects and rechecks shared root with caller's exclusive record.
    /// Concurrent with root changes. No return value. Only id survives validation.
    Pin(TaskOrbit::Detail::Record& record, const std::atomic<std::uint64_t>& root) noexcept
        : slot(record) {
        for (;;) {
            id = root.load();
            TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Root, id);
            slot.hazard.store(id);
            TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Protected, id);
            if (root.load() == id) {
                TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Verified, id);
                return;
            }
            TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Recheck, id);
            slot.hazard.store(TaskOrbit::Detail::none);
        }
    }

    Pin(const TaskOrbit::Detail::Pin&) = delete;

    /// Ends this thread's access before allowing reclamation.
    /// Requires exclusive slot ownership. No parameters or return value.
    ~Pin() {
        TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Release, id);
        slot.hazard.store(TaskOrbit::Detail::none);
    }
};

struct Segment {
    TaskOrbit::Detail::Ring free, active;
    std::unique_ptr<std::uint64_t[]> data;
#ifdef TASKORBIT_TRACE
    std::uint64_t life = 0;
#endif

    /// Creates private rings and storage for size indices.
    /// Exclusive construction. No return value. May throw bad_alloc.
    explicit Segment(std::uint64_t size) : free(size, true), active(size, false) {
        TaskOrbit::Detail::allocation();
        data = std::make_unique_for_overwrite<std::uint64_t[]>(size);
    }

    /// Returns owned index after the last payload access under protection.
    /// Concurrent with other index owners. No return value.
    void give(std::uint64_t index) noexcept {
        while (!free.publish(free.position(), index)) {
        }
        TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Returned, index);
    }

    /// Writes value to an owned index in protected or private segment id.
    /// Concurrent only on disjoint indices. No return value.
    void write(std::uint64_t id, std::uint64_t index, std::uint64_t value) noexcept {
        TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Write, id, index);
        data[index] = value;
    }

    /// Reinitializes exclusively held segment id with private first value.
    /// No concurrent readers or writers. No return value.
    void prepare(std::uint64_t id, std::uint64_t value) noexcept {
#ifdef TASKORBIT_TRACE
        ++life;
#endif
        TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Reset, id);
        free.reset();
        active.reset();
        const auto index = free.take();
        write(id, index, value);
        active.publish(active.position(), index);
        TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Prepared, id);
    }
};

enum State : std::uint64_t { Free, InUse, Retired, Checking };
struct Entry {
    std::atomic<std::uint64_t> state{TaskOrbit::Detail::Free};
    std::unique_ptr<TaskOrbit::Detail::Segment> segment;
};
}
