#include "Segment.hpp"
#include <array>
#include <chrono>
#include <functional>
#include <utility>
#include <gtest/gtest.h>
#include <semaphore>
#include <thread>
#include <vector>

namespace TaskOrbit::Detail {
struct Inspect {
    /// Borrows entry id of queue while its manager is idle.
    /// Returns a stable reference. Inspect contents only at quiescent checkpoints.
    static TaskOrbit::Detail::Entry& entry(TaskOrbit::LockFreeQueue& queue, std::uint64_t id) {
        return queue.entries_[id];
    }

    /// Sets a reduced stopping ticket bound on an idle test queue.
    /// Exclusive access only. No return value.
    static void limit(TaskOrbit::LockFreeQueue& queue, std::uint64_t bound) {
        queue.bound_ = bound;
    }

    /// Checks quiescent registrations and the partition of payload indices in queue against expected live token count.
    /// No concurrent operations. No return value. Fails on missing or duplicate ownership.
    static void check(TaskOrbit::LockFreeQueue& queue, unsigned expected = 1) {
        std::vector<bool> linked(queue.ready_.load());
        auto id = queue.head_.load();
        for (;;) {
            ASSERT_LT(id, linked.size());
            ASSERT_FALSE(linked[id]);
            linked[id] = true;
            auto& ring = queue.entries_[id].segment->active;
            const auto t = ring.tail.load();
            const auto word = ring.cells[t % ring.width].load();
            if (id == queue.tail_.load()) {
                ASSERT_EQ((word >> 21) + 1, t / ring.width);
                break;
            }
            ASSERT_EQ(word >> 21, t / ring.width);
            ASSERT_GE(word & TaskOrbit::Detail::mask, queue.capacity_);
            id = (word & TaskOrbit::Detail::mask) - queue.capacity_;
        }
        unsigned registered = 0;
        for (std::size_t i = 0; i < queue.participants_; ++i) {
            registered += queue.records_[i].registered.load();
            EXPECT_EQ(queue.records_[i].hazard.load(), TaskOrbit::Detail::none);
        }
        EXPECT_EQ(registered, expected);
        for (std::size_t i = 0; i < queue.ready_.load(); ++i) {
            auto& e = queue.entries_[i];
            EXPECT_EQ(linked[i], e.state.load() == TaskOrbit::Detail::InUse);
            if (e.state.load() == TaskOrbit::Detail::Retired) {
                EXPECT_EQ(e.segment->active.head.load(), e.segment->active.tail.load());
            }
            EXPECT_NE(e.state.load(), TaskOrbit::Detail::Checking);
            if (e.state.load() == TaskOrbit::Detail::Free) {
                continue;
            }
            std::vector<int> seen(queue.capacity_);
            for (auto* ring : {&e.segment->free, &e.segment->active}) {
                ASSERT_LE(ring->head.load(), ring->tail.load());
                ASSERT_LE(ring->tail.load(), queue.bound_);
                for (auto j = ring->head.load(); j < ring->tail.load(); ++j) {
                    auto w = ring->cells[j % ring->width].load();
                    ASSERT_EQ(w >> 21, j / ring->width);
                    ASSERT_LT(w & TaskOrbit::Detail::mask, queue.capacity_);
                    ++seen[w & TaskOrbit::Detail::mask];
                }
            }
            EXPECT_EQ(seen, std::vector<int>(queue.capacity_, 1));
        }
    }
};
}

namespace TaskOrbit {
struct Pause {
    TaskOrbit::Detail::Event event;
    std::uint64_t filter;
    std::binary_semaphore hit{0};
    std::counting_semaphore<2> resume{0};
    std::uint64_t value;
    TaskOrbit::Status status = TaskOrbit::Status::InvalidParticipant;
    std::uint64_t count = 0;
    std::array<unsigned, static_cast<unsigned>(TaskOrbit::Detail::Event::Count)> events{};
    inline static thread_local TaskOrbit::Pause* current = nullptr;
    std::jthread thread;

    /// Counts event and pauses at its first matching first coordinate, ignoring second.
    /// Uses only the invoking worker's state. Blocks for controller release. No return.
    static void observe(TaskOrbit::Detail::Event event, std::uint64_t first, std::uint64_t) noexcept {
        auto& self = *TaskOrbit::Pause::current;
        ++self.events[static_cast<unsigned>(event)];
        if (self.event == event && (self.filter == TaskOrbit::Detail::none || first == self.filter)) {
            self.event = TaskOrbit::Detail::Event::Count;
            self.hit.release();
            self.resume.acquire();
        }
    }

    /// Runs operation kind on live queue with an exclusive token or as sole manager.
    /// Only this worker mutates results until joined. No return value.
    void run(TaskOrbit::LockFreeQueue& queue, char kind) {
        TaskOrbit::Pause::current = this;
        TaskOrbit::Detail::observer = TaskOrbit::Pause::observe;
        if (kind == 'm') {
            TaskOrbit::Detail::failAt = 4;
            const auto result = queue.reserveSegments(5);
            count = result.ready;
            status = result.status;
            return;
        }
        auto token = queue.tryRegister();
        ASSERT_TRUE(token);
        if (kind == 'b' || kind == 'c') {
            std::array<std::uint64_t, 2> buffer{value, value + 1};
            const auto result = kind == 'b' ? queue.tryPushBulk(*token, buffer)
                                            : queue.tryPopBulk(*token, buffer);
            status = result.status;
            count = result.count;
            value = buffer[1];
        } else if (kind == 'w') {
            status = queue.tryPush(*token, value);
        } else {
            status = queue.tryPop(*token, value);
        }
    }

    /// Starts kind on borrowed queue with input and waits for point matching coordinate.
    /// Single controller. No return value. Reports timeout or throws on thread failure.
    Pause(TaskOrbit::LockFreeQueue& queue, char kind, TaskOrbit::Detail::Event point,
          std::uint64_t input = 99, std::uint64_t coordinate = TaskOrbit::Detail::none)
        : event(point), filter(coordinate), value(input),
          thread(&TaskOrbit::Pause::run, this, std::ref(queue), kind) {
        if (!hit.try_acquire_for(std::chrono::seconds(5))) {
            finish();
            throw std::runtime_error("missed event " + std::to_string(static_cast<int>(point)));
        }
    }

    /// Releases the first gate and waits for next on the same borrowed worker.
    /// Controller only. No return value. Throws after joining on a missed event.
    void step(TaskOrbit::Detail::Event next) {
        event = next;
        filter = TaskOrbit::Detail::none;
        resume.release();
        if (!hit.try_acquire_for(std::chrono::seconds(5))) {
            finish();
            throw std::runtime_error("missed second event");
        }
    }

    /// Resumes and joins the worker once, even on assertion failure.
    /// Controller only. No parameters or return value.
    void finish() {
        if (thread.joinable()) {
            resume.release();
            thread.join();
        }
    }

    /// Joins any outstanding worker under exclusive controller access.
    /// No parameters or return value.
    ~Pause() { finish(); }
};

/// Publishes value with exclusive token on shared queue. No return value.
/// Reports any non-success status, including unexpected backpressure.
void push(TaskOrbit::LockFreeQueue& queue, TaskOrbit::Participant& token, std::uint64_t value) {
    EXPECT_EQ(queue.tryPush(token, value), TaskOrbit::Status::Ok);
}

/// Checks the oldest value against expected with exclusive token on shared queue.
/// No return value. Reports empty, token error or FIFO mismatch.
void pop(TaskOrbit::LockFreeQueue& queue, TaskOrbit::Participant& token, std::uint64_t expected) {
    std::uint64_t out = ~expected;
    EXPECT_EQ(queue.tryPop(token, out), TaskOrbit::Status::Ok);
    EXPECT_EQ(out, expected);
}

/// Exercises every allocation of a two-segment queue and arithmetic limits.
/// Isolated fault injection. No parameters or return value. Reports wrong exceptions.
TEST(S01, Allocation) {
    for (unsigned i = 0; i < 10; ++i) {
        TaskOrbit::Detail::failAt = i;
        EXPECT_THROW(TaskOrbit::LockFreeQueue(2, 1, 2, 2), std::bad_alloc);
    }
    TaskOrbit::Detail::failAt = 0;
    EXPECT_THROW(TaskOrbit::LockFreeQueue(1 << 20, 1 << 20, 1 << 20, 1 << 20), std::bad_alloc);
    TaskOrbit::Detail::failAt = TaskOrbit::Detail::none;
    EXPECT_EQ(TaskOrbit::Detail::storage(0, 1ull << 40, 32), 1ull << 45);
    EXPECT_EQ(TaskOrbit::Detail::storage(1, UINT64_MAX, 0), 1u);
    EXPECT_EQ(TaskOrbit::Detail::storage(1, (SIZE_MAX - 1) / 2, 2), SIZE_MAX);
    EXPECT_THROW(TaskOrbit::Detail::storage(1, SIZE_MAX, 2), std::length_error);
    EXPECT_EQ(TaskOrbit::Detail::boundary(1 << 20), 1ull << 62);
    TaskOrbit::LockFreeQueue q(2, 1, 5, 2);
    for (unsigned i = 0; i < 4; ++i) {
        TaskOrbit::Detail::failAt = i;
        EXPECT_EQ(q.reserveSegments(3).status, TaskOrbit::Status::AllocationFailed);
        EXPECT_EQ(q.reserveSegments(0).ready, 2u);
    }
    auto t = q.tryRegister();
    TaskOrbit::Detail::failAt = 0;
    for (unsigned i = 0; i < 4; ++i) {
        TaskOrbit::push(q, *t, i);
    }
    for (unsigned i = 0; i < 4; ++i) {
        TaskOrbit::pop(q, *t, i);
    }
    EXPECT_EQ(TaskOrbit::Detail::failAt, 0u);
    TaskOrbit::Detail::failAt = TaskOrbit::Detail::none;
}

/// Checks late publication and helping with one paused writer and a second producer.
/// No parameters or return value. Reports false empty, duplicates or reordering.
TEST(S05, Publication) {
    for (auto point : {TaskOrbit::Detail::Event::Publish, TaskOrbit::Detail::Event::Published}) {
        TaskOrbit::LockFreeQueue q(4, 3, 2, 2);
        auto t = q.tryRegister();
        TaskOrbit::Pause p(q, 'w', point, 1, 8);
        TaskOrbit::push(q, *t, 2);
        auto c = q.tryRegister();
        const bool first = point == TaskOrbit::Detail::Event::Published;
        TaskOrbit::pop(q, *c, first ? 1 : 2);
        p.finish();
        EXPECT_EQ(p.status, TaskOrbit::Status::Ok);
        TaskOrbit::pop(q, *c, first ? 2 : 1);
        TaskOrbit::Detail::Inspect::check(q, 2);
    }
}

/// Replays last-item races, physical wrap and a future-generation END.
/// One paused reader. No parameters or return value. Reports a skipped or stale item.
TEST(S06, WrapAndFutureEndS12) {
    for (auto point : {TaskOrbit::Detail::Event::Ticket, TaskOrbit::Detail::Event::Metadata,
                       TaskOrbit::Detail::Event::Claimed, TaskOrbit::Detail::Event::Read,
                       TaskOrbit::Detail::Event::Publish}) {
        TaskOrbit::LockFreeQueue q(2, 2, 4, 4);
        auto t = q.tryRegister();
        TaskOrbit::push(q, *t, 0);
        TaskOrbit::Pause p(q, 'r', point);
        const bool stale = point == TaskOrbit::Detail::Event::Ticket ||
                           point == TaskOrbit::Detail::Event::Metadata;
        if (stale) {
            TaskOrbit::pop(q, *t, 0);
        }
        TaskOrbit::push(q, *t, 1);
        TaskOrbit::pop(q, *t, 1);
        for (unsigned i = 2; i <= 4; ++i) {
            TaskOrbit::push(q, *t, i);
        }
        p.finish();
        EXPECT_EQ(p.status, TaskOrbit::Status::Ok);
        EXPECT_EQ(p.value, stale ? 2u : 0u);
        for (unsigned i = stale ? 3 : 2; i <= 4; ++i) {
            TaskOrbit::pop(q, *t, i);
        }
        TaskOrbit::Detail::Inspect::check(q);
    }
}

/// Forces three private candidates and a winner stalled before tail help.
/// Other operations proceed. No parameters or return value. Reports wrong handoff.
TEST(S07, Candidates) {
    TaskOrbit::LockFreeQueue q(8, 6, 7, 7);
    auto t = q.tryRegister();
    for (unsigned i = 0; i < 8; ++i) {
        TaskOrbit::push(q, *t, i);
    }
    TaskOrbit::Pause b(q, 'w', TaskOrbit::Detail::Event::Prepared, 9);
    TaskOrbit::Pause c(q, 'w', TaskOrbit::Detail::Event::Prepared, 10);
    TaskOrbit::Pause a(q, 'w', TaskOrbit::Detail::Event::Linked, 8);
    b.finish();
    c.finish();
    for (unsigned i = 0; i <= 10; ++i) {
        TaskOrbit::pop(q, *t, i);
    }
    a.finish();
    for (auto* p : {&a, &b, &c}) {
        EXPECT_EQ(p->status, TaskOrbit::Status::Ok);
        EXPECT_EQ(p->events[static_cast<unsigned>(TaskOrbit::Detail::Event::Rollback)], p == &a ? 0u : 1u);
        EXPECT_EQ(p->events[static_cast<unsigned>(TaskOrbit::Detail::Event::Linked)], p == &a ? 1u : 0u);
    }
    TaskOrbit::Detail::Inspect::check(q);
}

/// Forces both orders of END versus an ordinary publisher and a late old reader.
/// Concurrent participants have separate tokens. No parameters or return. Checks ownership.
TEST(S18, SealRaceS08) {
    for (bool seal : {false, true}) {
        TaskOrbit::LockFreeQueue q(4, 4, 4, 4);
        auto t = q.tryRegister();
        for (unsigned i = 0; i < 3; ++i) {
            TaskOrbit::push(q, *t, i);
        }
        TaskOrbit::Pause ordinary(q, 'w', TaskOrbit::Detail::Event::Publish, 3);
        TaskOrbit::Pause end(q, 'w', TaskOrbit::Detail::Event::Prepared, 4);
        if (seal) {
            end.finish();
        }
        ordinary.finish();
        end.finish();
        for (unsigned i = 0; i < (seal ? 2u : 3u); ++i) {
            TaskOrbit::pop(q, *t, i);
        }
        TaskOrbit::Pause reader(q, 'r', TaskOrbit::Detail::Event::Claimed);
        TaskOrbit::pop(q, *t, 4);
        if (seal) {
            TaskOrbit::pop(q, *t, 3);
        }
        reader.finish();
        EXPECT_EQ(reader.value, seal ? 2u : 3u);
        EXPECT_EQ(end.events[static_cast<unsigned>(TaskOrbit::Detail::Event::Rollback)], seal ? 0u : 1u);
        TaskOrbit::Detail::Inspect::check(q);
    }
}

/// Builds a reachable empty state one publication short of the real ticket bound.
/// Exclusive setup. No parameters or return value. Checks the forced successor.
TEST(S12, FullWidth) {
    TaskOrbit::LockFreeQueue q(2, 2, 2, 2);
    auto t = q.tryRegister();
    auto& s = *TaskOrbit::Detail::Inspect::entry(q, 0).segment;
    const auto bound = TaskOrbit::Detail::boundary(2);
    for (auto* ring : {&s.free, &s.active}) {
        const auto tail = bound - 5 + ring->width;
        ring->head.store(ring == &s.free ? bound - 5 : tail);
        ring->tail.store(tail);
        for (unsigned i = 0; i < ring->width; ++i) {
            const auto ticket = tail - 1 - (tail - 1 - i) % ring->width;
            ring->cells[i].store(TaskOrbit::Detail::pack(ticket / ring->width, i % 2));
        }
    }
    TaskOrbit::push(q, *t, 7);
    TaskOrbit::pop(q, *t, 7);
    EXPECT_EQ(s.active.tail.load(), bound);
    TaskOrbit::push(q, *t, 8);
    EXPECT_TRUE(s.active.position().end);
    TaskOrbit::pop(q, *t, 8);
    TaskOrbit::Detail::Inspect::check(q);
}

/// Holds the sole candidate while peers reach a reduced B on an empty queue.
/// No parameters or return value. Checks finite backpressure, rollback and retry.
TEST(S13, EmptyAtBound) {
    TaskOrbit::LockFreeQueue q(2, 2, 2, 2);
    TaskOrbit::Detail::Inspect::limit(q, 12);
    auto t = q.tryRegister();
    TaskOrbit::push(q, *t, 0);
    TaskOrbit::push(q, *t, 1);
    TaskOrbit::Pause p(q, 'w', TaskOrbit::Detail::Event::Prepared);
    TaskOrbit::pop(q, *t, 0);
    TaskOrbit::pop(q, *t, 1);
    for (unsigned i = 2; i < 8; ++i) {
        TaskOrbit::push(q, *t, i);
        TaskOrbit::pop(q, *t, i);
    }
    std::uint64_t out = 37;
    for (int i = 0; i < 10; ++i) {
        EXPECT_EQ(q.tryPush(*t, 42), TaskOrbit::Status::NoSegment);
        EXPECT_EQ(q.tryPop(*t, out), TaskOrbit::Status::Empty);
        EXPECT_EQ(out, 37u);
    }
    auto& s = *TaskOrbit::Detail::Inspect::entry(q, 0).segment;
    EXPECT_EQ(s.free.head.load(), 8u);
    EXPECT_EQ(s.free.tail.load(), 10u);
    p.finish();
    EXPECT_EQ(p.status, TaskOrbit::Status::Ok);
    EXPECT_EQ(p.events[static_cast<unsigned>(TaskOrbit::Detail::Event::Rollback)], 1u);
    TaskOrbit::pop(q, *t, 99);
    TaskOrbit::Detail::Inspect::check(q);
}

/// Stalls the only manager around initialization and publication, then injects failure.
/// No parameters or return value. Checks visibility, partial success and monotonic retry.
TEST(S16, Manager) {
    for (auto point : {TaskOrbit::Detail::Event::Allocate, TaskOrbit::Detail::Event::BeforeReady,
                       TaskOrbit::Detail::Event::Ready}) {
        TaskOrbit::LockFreeQueue q(2, 2, 5, 2);
        auto t = q.tryRegister();
        TaskOrbit::Pause manager(q, 'm', point);
        const unsigned n = point == TaskOrbit::Detail::Event::Ready ? 6 : 4;
        for (unsigned i = 0; i < n; ++i) {
            TaskOrbit::push(q, *t, i);
        }
        EXPECT_EQ(q.tryPush(*t, n), TaskOrbit::Status::NoSegment);
        manager.finish();
        EXPECT_EQ(manager.count, 3u);
        EXPECT_EQ(manager.status, TaskOrbit::Status::AllocationFailed);
        EXPECT_EQ(q.reserveSegments(3).ready, 3u);
        EXPECT_EQ(q.reserveSegments(5).ready, 5u);
        EXPECT_EQ(q.reserveSegments(6).status, TaskOrbit::Status::InvalidLimit);
        EXPECT_EQ(q.reserveSegments(1).ready, 5u);
        EXPECT_EQ(q.reserveSegments(0).ready, 5u);
        TaskOrbit::push(q, *t, n);
        for (unsigned i = 0; i <= n; ++i) {
            TaskOrbit::pop(q, *t, i);
        }
        TaskOrbit::Detail::Inspect::check(q);
    }
}

inline thread_local std::vector<std::pair<std::uint64_t, std::uint64_t>> locations;
inline thread_local unsigned reads, writes;

/// Records event at segment id and index in a pre-reserved per-thread trace.
/// One observer per thread. No return value.
void record(TaskOrbit::Detail::Event event, std::uint64_t id, std::uint64_t index) noexcept {
    if (event == TaskOrbit::Detail::Event::Write || event == TaskOrbit::Detail::Event::Read) {
        reads += event == TaskOrbit::Detail::Event::Read;
        writes += event == TaskOrbit::Detail::Event::Write;
        if (locations.size() < locations.capacity()) {
            locations.emplace_back(id, index);
        }
    }
}

/// Traces all payload accesses during three consecutive expansions without readers.
/// Isolated worker. No parameters or return value. Checks position and access counts.
TEST(S09, NoMigration) {
    TaskOrbit::LockFreeQueue q(2, 1, 4, 4);
    auto t = q.tryRegister();
    TaskOrbit::locations.clear();
    TaskOrbit::locations.reserve(16);
    TaskOrbit::reads = TaskOrbit::writes = 0;
    TaskOrbit::Detail::observer = TaskOrbit::record;
    for (unsigned i = 0; i < 8; ++i) {
        TaskOrbit::push(q, *t, i);
    }
    EXPECT_EQ(TaskOrbit::reads, 0u);
    EXPECT_EQ(TaskOrbit::writes, 8u);
    for (unsigned i = 0; i < 8; ++i) {
        TaskOrbit::pop(q, *t, i);
    }
    TaskOrbit::Detail::observer = nullptr;
    ASSERT_EQ(TaskOrbit::locations.size(), 16u);
    for (unsigned i = 0; i < 8; ++i) {
        EXPECT_EQ(TaskOrbit::locations[i], TaskOrbit::locations[i + 8]);
        EXPECT_EQ(TaskOrbit::locations[i].first, i / 2);
    }
    TaskOrbit::Detail::Inspect::check(q);
}

/// Recycles IDs across paused reader and writer root acquisition windows.
/// Distinct tokens. No parameters or return value. Reports early or missing reuse.
TEST(S10, RevalidationS11) {
    for (char kind : {'w', 'r'}) {
        for (auto point : {TaskOrbit::Detail::Event::Root, TaskOrbit::Detail::Event::Protected,
                           TaskOrbit::Detail::Event::Verified, TaskOrbit::Detail::Event::Release}) {
            TaskOrbit::LockFreeQueue q(2, 2, 2, 2);
            auto t = q.tryRegister();
            TaskOrbit::Pause p(q, kind, point);
            const bool committed = point == TaskOrbit::Detail::Event::Release && kind == 'w';
            for (unsigned i = committed ? 1 : 0; i < 4; ++i) {
                TaskOrbit::push(q, *t, i);
            }
            if (committed) {
                TaskOrbit::pop(q, *t, 99);
            }
            for (unsigned i = committed ? 1 : 0; i < 3; ++i) {
                TaskOrbit::pop(q, *t, i);
            }
            TaskOrbit::push(q, *t, 33);
            auto& old = *TaskOrbit::Detail::Inspect::entry(q, 0).segment;
            if (point == TaskOrbit::Detail::Event::Root) {
                TaskOrbit::push(q, *t, 4);
                EXPECT_EQ(old.life, 1u);
                TaskOrbit::pop(q, *t, 3);
                TaskOrbit::pop(q, *t, 33);
                TaskOrbit::pop(q, *t, 4);
                TaskOrbit::push(q, *t, 3);
            } else {
                EXPECT_EQ(q.tryPush(*t, 4), TaskOrbit::Status::NoSegment);
                EXPECT_EQ(old.life, 0u);
                TaskOrbit::pop(q, *t, 3);
                TaskOrbit::pop(q, *t, 33);
                TaskOrbit::push(q, *t, 3);
            }
            p.finish();
            if (kind == 'r' && point != TaskOrbit::Detail::Event::Release) {
                EXPECT_EQ(p.value, 3u);
            } else {
                TaskOrbit::pop(q, *t, 3);
            }
            if (kind == 'w' && !committed) {
                EXPECT_EQ(p.status, TaskOrbit::Status::Ok);
                TaskOrbit::pop(q, *t, 99);
            }
            for (unsigned i = 0; i < 4; ++i) {
                TaskOrbit::push(q, *t, i);
            }
            EXPECT_GE(old.life, 1u);
            TaskOrbit::Detail::Inspect::check(q);
        }
    }
}

/// Interrupts each batch direction after one completed element.
/// Other tokens interleave freely. No parameters or result. Checks prefix ownership.
TEST(S15, Interleave) {
    TaskOrbit::LockFreeQueue q(2, 2, 4, 4);
    auto t = q.tryRegister();
    TaskOrbit::Pause p(q, 'b', TaskOrbit::Detail::Event::PushItem, 1);
    TaskOrbit::push(q, *t, 3);
    p.finish();
    EXPECT_EQ(p.count, 2u);
    TaskOrbit::Pause c(q, 'c', TaskOrbit::Detail::Event::PopItem);
    TaskOrbit::pop(q, *t, 3);
    c.finish();
    EXPECT_EQ(c.count, 2u);
    EXPECT_EQ(c.value, 2u);
    TaskOrbit::Detail::Inspect::check(q);
}

/// Replays protected, retired and private states while a peer makes 32 deliveries.
/// One controller per queue. No parameters or return. Reports missed gates or stalls.
TEST(S17, Progress) {
    struct Case {
        char kind;
        TaskOrbit::Detail::Event point;
        unsigned fill = 1, drain = 0;
    };
    const Case cases[] = {
        {'r', TaskOrbit::Detail::Event::Root}, {'r', TaskOrbit::Detail::Event::Protected},
        {'r', TaskOrbit::Detail::Event::Verified}, {'r', TaskOrbit::Detail::Event::Release},
        {'w', TaskOrbit::Detail::Event::Root}, {'w', TaskOrbit::Detail::Event::Protected},
        {'w', TaskOrbit::Detail::Event::Verified}, {'w', TaskOrbit::Detail::Event::Release},
        {'w', TaskOrbit::Detail::Event::Write}, {'w', TaskOrbit::Detail::Event::Publish},
        {'w', TaskOrbit::Detail::Event::Published}, {'w', TaskOrbit::Detail::Event::Claimed},
        {'r', TaskOrbit::Detail::Event::Ticket}, {'r', TaskOrbit::Detail::Event::Metadata},
        {'r', TaskOrbit::Detail::Event::Claimed}, {'r', TaskOrbit::Detail::Event::Read},
        {'r', TaskOrbit::Detail::Event::Publish}, {'r', TaskOrbit::Detail::Event::Published},
        {'r', TaskOrbit::Detail::Event::Returned}, {'w', TaskOrbit::Detail::Event::Scan, 4},
        {'w', TaskOrbit::Detail::Event::Reset, 4}, {'w', TaskOrbit::Detail::Event::Prepared, 4},
        {'w', TaskOrbit::Detail::Event::Linked, 4}, {'w', TaskOrbit::Detail::Event::Tail, 4},
        {'r', TaskOrbit::Detail::Event::End, 5, 4}, {'r', TaskOrbit::Detail::Event::Tail, 5, 4},
        {'r', TaskOrbit::Detail::Event::Head, 5, 4}, {'r', TaskOrbit::Detail::Event::Retired, 5, 4},
        {'w', TaskOrbit::Detail::Event::Checking, 32, 29},
        {'w', TaskOrbit::Detail::Event::Reuse, 32, 29},
        {'b', TaskOrbit::Detail::Event::PushItem}, {'c', TaskOrbit::Detail::Event::PopItem, 2},
        {'m', TaskOrbit::Detail::Event::Allocate}, {'m', TaskOrbit::Detail::Event::BeforeReady},
        {'m', TaskOrbit::Detail::Event::Ready}
    };
    for (const auto& test : cases) {
        SCOPED_TRACE(static_cast<int>(test.point));
        for (int repeat = 0; repeat < 100; ++repeat) {
            TaskOrbit::LockFreeQueue q(4, 2, 8, test.kind == 'm' ? 2 : 8);
            auto t = q.tryRegister();
            for (unsigned i = 0; i < test.fill; ++i) {
                TaskOrbit::push(q, *t, i);
            }
            for (unsigned i = 0; i < test.drain; ++i) {
                TaskOrbit::pop(q, *t, i);
            }
            if (test.fill == 32) {
                TaskOrbit::push(q, *t, 32);
            }
            TaskOrbit::Pause p(q, test.kind, test.point);
            std::uint64_t out = 0;
            while (q.tryPop(*t, out) == TaskOrbit::Status::Ok) {
            }
            for (unsigned i = 0; i < 32; ++i) {
                TaskOrbit::push(q, *t, 1000 + i);
                TaskOrbit::pop(q, *t, 1000 + i);
            }
            p.finish();
            TaskOrbit::Detail::Inspect::check(q);
            ASSERT_FALSE(::testing::Test::HasFailure());
        }
    }
}

/// Forces a held writer to observe B after another thread publishes the final item.
/// Distinct tokens. No parameters or result. Checks return and retry through END.
TEST(S12, LateWriter) {
    TaskOrbit::LockFreeQueue q(2, 2, 2, 2);
    TaskOrbit::Detail::Inspect::limit(q, 6);
    auto t = q.tryRegister();
    TaskOrbit::push(q, *t, 0);
    TaskOrbit::pop(q, *t, 0);
    TaskOrbit::Pause late(q, 'w', TaskOrbit::Detail::Event::Publish, 2);
    TaskOrbit::push(q, *t, 1);
    late.finish();
    EXPECT_EQ(late.events[static_cast<unsigned>(TaskOrbit::Detail::Event::Returned)], 1u);
    TaskOrbit::pop(q, *t, 1);
    TaskOrbit::pop(q, *t, 2);
    TaskOrbit::Detail::Inspect::check(q);
}

/// Contends for the third segment while the sole manager is stopped just after ready.
/// No parameters or return value. Checks the private candidate cannot be double lent.
TEST(S16, TwoWriters) {
    TaskOrbit::LockFreeQueue q(4, 3, 5, 2);
    auto t = q.tryRegister();
    TaskOrbit::Pause manager(q, 'm', TaskOrbit::Detail::Event::Ready);
    for (unsigned i = 0; i < 8; ++i) {
        TaskOrbit::push(q, *t, i);
    }
    TaskOrbit::Pause candidate(q, 'w', TaskOrbit::Detail::Event::Prepared, 8);
    EXPECT_EQ(q.tryPush(*t, 9), TaskOrbit::Status::NoSegment);
    candidate.finish();
    TaskOrbit::push(q, *t, 9);
    manager.finish();
    EXPECT_EQ(manager.count, 3u);
    for (unsigned i = 0; i < 10; ++i) {
        TaskOrbit::pop(q, *t, i);
    }
    TaskOrbit::Detail::Inspect::check(q);
}

/// Performs 32 verified deliveries via exclusive token on shared queue q after drain.
/// No return value. Reports non-progress or a changed payload.
void progress(TaskOrbit::LockFreeQueue& q, TaskOrbit::Participant& token) {
    std::uint64_t out{};
    while (q.tryPop(token, out) == TaskOrbit::Status::Ok) {
    }
    for (unsigned i = 0; i < 32; ++i) {
        TaskOrbit::push(q, token, 1000 + i);
        TaskOrbit::pop(q, token, 1000 + i);
    }
}

/// Forces otherwise transient helping, losing CAS, rollback and protected scans.
/// Distinct workers stop on real events. No parameters or return. Reports any missed gate.
TEST(S17, Contention) {
    for (int i = 0; i < 100; ++i) {
        TaskOrbit::LockFreeQueue q(4, 3, 6, 6);
        auto t = q.tryRegister();
        {
            TaskOrbit::Pause published(q, 'w', TaskOrbit::Detail::Event::Published);
            TaskOrbit::Pause helper(q, 'w', TaskOrbit::Detail::Event::Help);
            TaskOrbit::progress(q, *t);
        }
        TaskOrbit::progress(q, *t);
        {
            TaskOrbit::Pause writer(q, 'w', TaskOrbit::Detail::Event::Publish);
            TaskOrbit::push(q, *t, 0);
            writer.step(TaskOrbit::Detail::Event::Retry);
            TaskOrbit::progress(q, *t);
        }
        TaskOrbit::progress(q, *t);
        TaskOrbit::Pause reader(q, 'r', TaskOrbit::Detail::Event::Verified);
        for (int j = 0; j < 4; ++j) {
            TaskOrbit::push(q, *t, j);
        }
        {
            TaskOrbit::Pause candidate(q, 'w', TaskOrbit::Detail::Event::Prepared);
            TaskOrbit::push(q, *t, 4);
            candidate.step(TaskOrbit::Detail::Event::Rollback);
            TaskOrbit::progress(q, *t);
        }
        for (int j = 0; j < 3; ++j) {
            TaskOrbit::push(q, *t, j);
        }
        TaskOrbit::Pause scan(q, 'w', TaskOrbit::Detail::Event::Blocked);
        TaskOrbit::progress(q, *t);
        scan.finish();
        reader.finish();
        TaskOrbit::Detail::Inspect::check(q);
        ASSERT_FALSE(::testing::Test::HasFailure());
    }
}

/// Checks 1000 forced links with two prepared writers and an active controller.
/// Each worker owns its token. No parameters or return. Checks the winner and loser ledger.
TEST(Growth, Forced) {
    TaskOrbit::LockFreeQueue q(8, 3, 5, 5);
    auto t = q.tryRegister();
    std::uint64_t links = 0, rollbacks = 0, reuse = 0;
    for (unsigned k = 0; k < 1000; ++k) {
        for (unsigned j = 0; j < 8; ++j) {
            TaskOrbit::push(q, *t, j);
        }
        TaskOrbit::Pause a(q, 'w', TaskOrbit::Detail::Event::Prepared, 8);
        TaskOrbit::Pause b(q, 'w', TaskOrbit::Detail::Event::Prepared, 9);
        a.finish();
        b.finish();
        for (auto* p : {&a, &b}) {
            links += p->events[static_cast<unsigned>(TaskOrbit::Detail::Event::Linked)];
            rollbacks += p->events[static_cast<unsigned>(TaskOrbit::Detail::Event::Rollback)];
            reuse += p->events[static_cast<unsigned>(TaskOrbit::Detail::Event::Reuse)];
        }
        for (unsigned j = 0; j < 10; ++j) {
            TaskOrbit::pop(q, *t, j);
        }
        TaskOrbit::Detail::Inspect::check(q);
        ASSERT_FALSE(::testing::Test::HasFailure());
    }
    EXPECT_EQ(links, 1000u);
    EXPECT_EQ(rollbacks, 1000u);
    EXPECT_GT(reuse, 0u);
    std::cout << "links=" << links << " rollback=" << rollbacks << " reuse=" << reuse << '\n';
}

/// Exercises stale Free and Retired CAS snapshots with a second successful grower.
/// Three distinct owners. No parameters or return. Checks retry and delayed publication.
TEST(S11, SnapshotLoss) {
    for (bool retired : {false, true}) {
        for (int repeat = 0; repeat < 100; ++repeat) {
            TaskOrbit::LockFreeQueue q(4, 3, 2, 2);
            auto t = q.tryRegister();
            if (retired) {
                for (unsigned j = 0; j < 5; ++j) {
                    TaskOrbit::push(q, *t, j);
                }
                for (unsigned j = 0; j < 5; ++j) {
                    TaskOrbit::pop(q, *t, j);
                }
            }
            for (unsigned j = 0; j < 4; ++j) {
                TaskOrbit::push(q, *t, j);
            }
            TaskOrbit::Pause first(q, 'w', TaskOrbit::Detail::Event::Observed, 6);
            TaskOrbit::Pause stale(q, 'r', TaskOrbit::Detail::Event::Protected);
            TaskOrbit::push(q, *t, 4);
            for (unsigned j = 0; j < 5; ++j) {
                TaskOrbit::pop(q, *t, j);
            }
            first.step(TaskOrbit::Detail::Event::Miss);
            stale.step(TaskOrbit::Detail::Event::Recheck);
            TaskOrbit::progress(q, *t);
            stale.finish();
            EXPECT_EQ(stale.status, TaskOrbit::Status::Empty);
            first.finish();
            EXPECT_EQ(first.status, TaskOrbit::Status::Ok);
            TaskOrbit::pop(q, *t, 6);
            TaskOrbit::Detail::Inspect::check(q);
            ASSERT_FALSE(::testing::Test::HasFailure());
        }
    }
}
}
