#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>

namespace TaskOrbit {
namespace Detail {
struct Record;
struct Entry;
struct Inspect;
}

enum class Status { Ok, Empty, NoSegment, InvalidParticipant, InvalidLimit, AllocationFailed };

struct Batch {
    std::size_t count;
    TaskOrbit::Status status;
};

struct Reservation {
    std::uint64_t ready;
    TaskOrbit::Status status;
};

class LockFreeQueue;

class Participant final {
    friend class TaskOrbit::LockFreeQueue;
    TaskOrbit::LockFreeQueue* owner_;
    TaskOrbit::Detail::Record* record_;
    std::uint64_t start_ = 0;

    /// Binds an exclusively claimed record to its owning queue, both borrowed.
    /// Called only after registration. No return value.
    Participant(TaskOrbit::LockFreeQueue& owner, TaskOrbit::Detail::Record& record) noexcept;

public:
    /// Transfers registration from idle source, invalidating it.
    /// Requires synchronized handoff and a live queue. No return value.
    Participant(TaskOrbit::Participant&& source) noexcept;

    /// Releases a registration if valid. Requires an idle token and live owner.
    /// No parameters or return value.
    ~Participant();
};

class LockFreeQueue final {
    friend struct TaskOrbit::Detail::Inspect;
    const std::uint64_t capacity_, participants_, limit_;
    std::uint64_t bound_;
    std::unique_ptr<TaskOrbit::Detail::Record[]> records_;
    std::unique_ptr<TaskOrbit::Detail::Entry[]> entries_;
    std::atomic<std::uint64_t> head_{}, tail_{}, ready_{};

    /// Scans a fixed ready prefix, rotating the exclusive token's start.
    /// Concurrent with data operations. Returns a private ID or the none sentinel.
    std::uint64_t acquire(TaskOrbit::Participant& token) noexcept;

    /// Helps tail past protected oldId toward observed END target next.
    /// Concurrent under protection. No return value.
    void advance(std::uint64_t oldId, std::uint64_t next) noexcept;

public:
    /// Creates an unpublished queue with power-of-two size [2,2^20], users [1,size],
    /// maxSegments [2,2^20] and initial [2,maxSegments]. Requires exclusive access.
    /// No return value. Throws invalid_argument, length_error or bad_alloc.
    LockFreeQueue(std::uint64_t size, std::uint64_t users,
                  std::uint64_t maxSegments, std::uint64_t initial);

    /// Releases internal storage after every operation and token has ended.
    /// Exclusive access only. No parameters or return value.
    ~LockFreeQueue();

    /// Claims a registration concurrently with all live operations. No parameters.
    /// Returns an exclusive token borrowing this queue or nullopt on exhaustion.
    [[nodiscard]] std::optional<TaskOrbit::Participant> tryRegister() noexcept;

    /// Grows to total allocated segments without shrinking. Single manager, concurrent
    /// with data operations. Returns ready count and Ok, InvalidLimit or AllocationFailed.
    [[nodiscard]] TaskOrbit::Reservation reserveSegments(std::uint64_t total) noexcept;

    /// Publishes value once. Concurrent with distinct, exclusively held tokens.
    /// Returns Ok on acceptance, NoSegment on backpressure or InvalidParticipant.
    [[nodiscard]] TaskOrbit::Status tryPush(TaskOrbit::Participant& token, std::uint64_t value) noexcept;

    /// Removes the oldest value. Concurrent with distinct exclusive tokens.
    /// Writes exclusive out only on Ok. Returns Ok, Empty or InvalidParticipant.
    [[nodiscard]] TaskOrbit::Status tryPop(TaskOrbit::Participant& token, std::uint64_t& out) noexcept;
    /// Publishes an ordered prefix of immutable input with an exclusive token.
    /// Concurrent with peers. Returns count and Ok, NoSegment or InvalidParticipant.
    [[nodiscard]] TaskOrbit::Batch tryPushBulk(TaskOrbit::Participant& token,
                                              std::span<const std::uint64_t> input) noexcept;

    /// Fills only a prefix of exclusive output, using an exclusive token.
    /// Concurrent with peers. Returns count and Ok, Empty or InvalidParticipant.
    [[nodiscard]] TaskOrbit::Batch tryPopBulk(TaskOrbit::Participant& token,
                                             std::span<std::uint64_t> output) noexcept;
};
}
