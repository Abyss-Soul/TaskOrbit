#include "Segment.hpp"
#include <bit>
#include <utility>

TaskOrbit::Participant::Participant(TaskOrbit::LockFreeQueue& owner,
                                    TaskOrbit::Detail::Record& record) noexcept
    : owner_(&owner), record_(&record) {}

TaskOrbit::Participant::Participant(TaskOrbit::Participant&& source) noexcept
    : owner_(std::exchange(source.owner_, nullptr)),
      record_(std::exchange(source.record_, nullptr)), start_(source.start_) {}

TaskOrbit::Participant::~Participant() {
    if (record_) {
        record_->hazard.store(TaskOrbit::Detail::none);
        record_->registered.store(0);
    }
}

TaskOrbit::LockFreeQueue::LockFreeQueue(std::uint64_t size, std::uint64_t users,
                                        std::uint64_t maxSegments, std::uint64_t initial)
    : capacity_(size), participants_(users), limit_(maxSegments), bound_(0) {
    if (size < 2 || size > TaskOrbit::Detail::maximum || !std::has_single_bit(size) ||
        !users || users > size || initial < 2 || initial > maxSegments ||
        maxSegments > TaskOrbit::Detail::maximum) {
        throw std::invalid_argument("queue configuration");
    }
    bound_ = TaskOrbit::Detail::boundary(size);
    const auto table = TaskOrbit::Detail::storage(0, users, sizeof(TaskOrbit::Detail::Record));
    const auto segment = TaskOrbit::Detail::storage(sizeof(TaskOrbit::Detail::Segment)
        + sizeof(TaskOrbit::Detail::Entry), size,
        sizeof(std::uint64_t) + 3 * sizeof(std::atomic<std::uint64_t>));
    TaskOrbit::Detail::storage(table, maxSegments, segment);

    TaskOrbit::Detail::allocation();
    records_ = std::make_unique<TaskOrbit::Detail::Record[]>(users);
    TaskOrbit::Detail::allocation();
    entries_ = std::make_unique<TaskOrbit::Detail::Entry[]>(maxSegments);
    if (reserveSegments(initial).status != TaskOrbit::Status::Ok) {
        throw std::bad_alloc{};
    }
    entries_[0].state.store(TaskOrbit::Detail::InUse);
}

TaskOrbit::LockFreeQueue::~LockFreeQueue() = default;

std::optional<TaskOrbit::Participant> TaskOrbit::LockFreeQueue::tryRegister() noexcept {
    for (std::uint64_t i = 0; i < participants_; ++i) {
        std::uint64_t idle = 0;
        if (records_[i].registered.compare_exchange_strong(idle, 1)) {
            return TaskOrbit::Participant(*this, records_[i]);
        }
    }
    return std::nullopt;
}

TaskOrbit::Reservation TaskOrbit::LockFreeQueue::reserveSegments(std::uint64_t total) noexcept {
    auto n = ready_.load();
    if (total > limit_) {
        return {n, TaskOrbit::Status::InvalidLimit};
    }
    while (n < total) {
        try {
            TaskOrbit::Detail::allocation();
            entries_[n].segment = std::make_unique<TaskOrbit::Detail::Segment>(capacity_);
        } catch (const std::bad_alloc&) {
            return {n, TaskOrbit::Status::AllocationFailed};
        }
        TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::BeforeReady, n);
        ready_.store(++n);
        TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Ready, n);
    }
    return {n, TaskOrbit::Status::Ok};
}

std::uint64_t TaskOrbit::LockFreeQueue::acquire(TaskOrbit::Participant& token) noexcept {
    const auto n = ready_.load();
    for (std::uint64_t i = 0; i < n; ++i) {
        const auto id = token.start_;
        token.start_ = (id + 1) % n;
        TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Scan, id);
        auto& state = entries_[id].state;
        auto expected = state.load();
        if (expected != TaskOrbit::Detail::Free && expected != TaskOrbit::Detail::Retired) {
            continue;
        }
        TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Observed, id, expected);
        if (expected == TaskOrbit::Detail::Free &&
            state.compare_exchange_strong(expected, TaskOrbit::Detail::InUse)) {
            return id;
        }
        if (expected != TaskOrbit::Detail::Retired ||
            !state.compare_exchange_strong(expected, TaskOrbit::Detail::Checking)) {
            TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Miss, id);
            continue;
        }
        // A hazard snapshot taken before exclusive Checking could belong to another life.
        TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Checking, id);
        bool pinned = false;
        for (std::uint64_t r = 0; r < participants_; ++r) {
            pinned |= records_[r].hazard.load() == id;
        }
        if (!pinned) {
            state.store(TaskOrbit::Detail::InUse);
            TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Reuse, id);
            return id;
        }
        TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Blocked, id);
        state.store(TaskOrbit::Detail::Retired);
    }
    return TaskOrbit::Detail::none;
}

void TaskOrbit::LockFreeQueue::advance(std::uint64_t oldId, std::uint64_t next) noexcept {
    TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Tail, oldId, next);
    tail_.compare_exchange_strong(oldId, next);
}

TaskOrbit::Status TaskOrbit::LockFreeQueue::tryPush(TaskOrbit::Participant& token,
                                                    std::uint64_t value) noexcept {
    if (token.owner_ != this) {
        return TaskOrbit::Status::InvalidParticipant;
    }
    for (;;) {
        TaskOrbit::Detail::Pin pin(*token.record_, tail_);
        auto& segment = *entries_[pin.id].segment;
        auto& active = segment.active;
        auto pos = active.position();
        if (!pos.end && pos.ticket < bound_) {
            const auto index = segment.free.take();
            if (index != TaskOrbit::Detail::none) {
                segment.write(pin.id, index, value);
                while (!pos.end && pos.ticket < bound_) {
                    if (active.publish(pos, index)) {
                        return TaskOrbit::Status::Ok;
                    }
                    pos = active.position();
                }
                segment.give(index);
                continue;
            }
            pos = active.position();
        }
        if (pos.end) {
            advance(pin.id, (pos.word & TaskOrbit::Detail::mask) - capacity_);
            continue;
        }
        const auto next = acquire(token);
        if (next == TaskOrbit::Detail::none) {
            if (tail_.load() == pin.id && active.tail.load() == pos.ticket &&
                active.cells[pos.ticket % active.width].load() == pos.word) {
                return TaskOrbit::Status::NoSegment;
            }
            continue;
        }
        entries_[next].segment->prepare(next, value);
        if (active.publish(pos, capacity_ + next)) {
            // The winner no longer owns next, even before helping the root.
            TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Linked, pin.id, next);
            advance(pin.id, next);
            return TaskOrbit::Status::Ok;
        }
        TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Rollback, next);
        entries_[next].state.store(TaskOrbit::Detail::Free);
    }
}

TaskOrbit::Status TaskOrbit::LockFreeQueue::tryPop(TaskOrbit::Participant& token,
                                                   std::uint64_t& out) noexcept {
    if (token.owner_ != this) {
        return TaskOrbit::Status::InvalidParticipant;
    }
    std::uint64_t value;
    for (;;) {
        TaskOrbit::Detail::Pin pin(*token.record_, head_);
        auto& segment = *entries_[pin.id].segment;
        const auto code = segment.active.take();
        if (code == TaskOrbit::Detail::none) {
            return TaskOrbit::Status::Empty;
        }
        if (code < capacity_) {
            TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Read, pin.id, code);
            value = segment.data[code];
            segment.give(code);
            break;
        }
        const auto next = code - capacity_;
        TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::End, pin.id, next);
        advance(pin.id, next);
        auto old = pin.id;
        if (tail_.load() != pin.id && head_.compare_exchange_strong(old, next)) {
            TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Head, pin.id, next);
            entries_[pin.id].state.store(TaskOrbit::Detail::Retired);
            TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::Retired, pin.id);
        }
    }
    out = value;
    return TaskOrbit::Status::Ok;
}

TaskOrbit::Batch TaskOrbit::LockFreeQueue::tryPushBulk(TaskOrbit::Participant& token,
                                                       std::span<const std::uint64_t> input) noexcept {
    if (token.owner_ != this) {
        return {0, TaskOrbit::Status::InvalidParticipant};
    }
    std::size_t n = 0;
    for (const auto value : input) {
        const auto status = tryPush(token, value);
        if (status != TaskOrbit::Status::Ok) {
            return {n, status};
        }
        ++n;
        TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::PushItem, n);
    }
    return {n, TaskOrbit::Status::Ok};
}

TaskOrbit::Batch TaskOrbit::LockFreeQueue::tryPopBulk(TaskOrbit::Participant& token,
                                                      std::span<std::uint64_t> output) noexcept {
    if (token.owner_ != this) {
        return {0, TaskOrbit::Status::InvalidParticipant};
    }
    std::size_t n = 0;
    for (auto& value : output) {
        const auto status = tryPop(token, value);
        if (status != TaskOrbit::Status::Ok) {
            return {n, status};
        }
        ++n;
        TaskOrbit::Detail::trace(TaskOrbit::Detail::Event::PopItem, n);
    }
    return {n, TaskOrbit::Status::Ok};
}
