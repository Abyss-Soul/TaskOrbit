#include <TaskOrbit/LockFreeQueue.hpp>
#include <algorithm>
#include <array>
#include <functional>
#include <utility>
#include <stdexcept>
#include <barrier>
#include <gtest/gtest.h>
#include <thread>
#include <type_traits>
#include <vector>

namespace TaskOrbit {
/// Checks invalid dimensions independently in isolation, including overflow inputs.
/// No parameters or return value. Reports accepted invalid configurations.
TEST(S01, Dimensions) {
    for (auto s : {0u, 1u, 3u, 5u, 1048575u, 1048577u, 2097152u}) {
        EXPECT_THROW(TaskOrbit::LockFreeQueue(s, 1, 2, 2), std::invalid_argument);
    }
    for (auto p : {0u, 5u}) {
        EXPECT_THROW(TaskOrbit::LockFreeQueue(4, p, 2, 2), std::invalid_argument);
    }
    for (auto m : {0u, 1u, 1048577u}) {
        EXPECT_THROW(TaskOrbit::LockFreeQueue(4, 4, m, 2), std::invalid_argument);
    }
    for (auto i : {0u, 1u, 5u}) {
        EXPECT_THROW(TaskOrbit::LockFreeQueue(4, 4, 4, i), std::invalid_argument);
    }
    EXPECT_THROW(TaskOrbit::LockFreeQueue(UINT64_MAX, 1, 2, 2), std::invalid_argument);
    EXPECT_NO_THROW(TaskOrbit::LockFreeQueue(2, 1, 2, 2));
    static_assert(!std::is_move_constructible_v<TaskOrbit::LockFreeQueue>);
    static_assert(!std::is_copy_constructible_v<TaskOrbit::Participant>);
    static_assert(!std::is_move_assignable_v<TaskOrbit::Participant>);
}

/// Competes for the last registration of queue, writing private result won.
/// Peers hold registrations through gate. No return value.
void compete(TaskOrbit::LockFreeQueue& queue, std::barrier<>& gate, bool& won) {
    gate.arrive_and_wait();
    auto token = queue.tryRegister();
    won = token.has_value();
    gate.arrive_and_wait();
}

/// Emulates a failed second worker launch and completes both remaining phases.
/// Exclusive controller with one peer. No parameters or result. Checks registration release.
TEST(S17, WithdrawMissingPeer) {
    TaskOrbit::LockFreeQueue q(2, 1, 2, 2);
    bool won = false;
    std::barrier gate(2);
    std::jthread worker(TaskOrbit::compete, std::ref(q), std::ref(gate), std::ref(won));
    gate.arrive_and_drop();
    worker.join();
    EXPECT_TRUE(won);
    EXPECT_TRUE(q.tryRegister());
}

/// Transfers one idle token by value to this thread for queue.
/// Caller synchronizes handoff. No return value. Reports publication failure.
void handoff(TaskOrbit::LockFreeQueue& queue, TaskOrbit::Participant token) {
    EXPECT_EQ(queue.tryPush(token, 42), TaskOrbit::Status::Ok);
}

/// Reuses storage and registrations across synchronized lifetimes and queues.
/// No parameters or return value. Checks transfer, contention and isolation.
TEST(S14, LifecycleS17) {
    std::optional<TaskOrbit::LockFreeQueue> storage;
    for (unsigned pass = 0; pass < 3; ++pass) {
        auto& q = storage.emplace(4, 2, 4, 2);
        TaskOrbit::LockFreeQueue other(4, 2, 4, 2);
        auto foreign = other.tryRegister();
        auto t = q.tryRegister();
        bool a = false, b = false;
        std::barrier gate(2);
        std::jthread x(TaskOrbit::compete, std::ref(q), std::ref(gate), std::ref(a));
        try {
            std::jthread y(TaskOrbit::compete, std::ref(q), std::ref(gate), std::ref(b));
        } catch (...) {
            gate.arrive_and_drop();
            throw;
        }
        x.join();
        ASSERT_NE(a, b);
        auto second = q.tryRegister();
        ASSERT_TRUE(second);
        EXPECT_FALSE(q.tryRegister());
        std::jthread worker(TaskOrbit::handoff, std::ref(q), std::move(*second));
        worker.join();
        EXPECT_TRUE(q.tryRegister());
        std::array<std::uint64_t, 1> out{55};
        for (auto* invalid : {&*second, &*foreign}) {
            EXPECT_EQ(q.tryPush(*invalid, 8), TaskOrbit::Status::InvalidParticipant);
            EXPECT_EQ(q.tryPop(*invalid, out[0]), TaskOrbit::Status::InvalidParticipant);
            for (unsigned n : {0u, 1u}) {
                auto data = std::span(out).first(n);
                auto push = q.tryPushBulk(*invalid, data);
                auto pop = q.tryPopBulk(*invalid, data);
                EXPECT_EQ(push.status, TaskOrbit::Status::InvalidParticipant);
                EXPECT_EQ(pop.status, TaskOrbit::Status::InvalidParticipant);
                EXPECT_EQ(push.count + pop.count, 0u);
                EXPECT_EQ(out[0], 55u);
            }
        }
        EXPECT_EQ(other.tryPop(*foreign, out[0]), TaskOrbit::Status::Empty);
        EXPECT_EQ(q.tryPop(*t, out[0]), TaskOrbit::Status::Ok);
        EXPECT_EQ(out[0], 42u);
        EXPECT_EQ(q.tryPop(*t, out[0]), TaskOrbit::Status::Empty);
        EXPECT_EQ(out[0], 42u);
        if (pass) {
            EXPECT_EQ(q.tryPush(*t, pass), TaskOrbit::Status::Ok);
        }
    }
}

/// Checks all special bit patterns and repeated segment changes with one owner.
/// No parameters or return value. Reports first value or status mismatch.
TEST(S02, ValuesAndFifoS03) {
    const std::array<std::uint64_t, 7> values{
        0, UINT64_MAX, 1ull << 63, 0xaaaaaaaaaaaaaaaaull, 0x5555555555555555ull,
        (1ull << 21) | 5, 0};
    TaskOrbit::LockFreeQueue q(4, 1, 5, 5);
    auto t = q.tryRegister();
    for (unsigned round = 0; round < 100; ++round) {
        const auto n = round % 14;
        std::uint64_t out = 17;
        ASSERT_EQ(q.tryPop(*t, out), TaskOrbit::Status::Empty);
        ASSERT_EQ(out, 17u);
        for (unsigned i = 0; i < n; ++i) {
            ASSERT_EQ(q.tryPush(*t, values[i % values.size()]), TaskOrbit::Status::Ok);
        }
        for (unsigned i = 0; i < n; ++i) {
            ASSERT_EQ(q.tryPop(*t, out), TaskOrbit::Status::Ok);
            ASSERT_EQ(out, values[i % values.size()]);
        }
    }
}

/// Checks short writes and reads, guard words and partial retries in isolation.
/// No parameters or return value. Reports any wrong prefix, status or stray write.
TEST(S04, Prefix) {
    for (unsigned n : {0u, 1u, 3u, 4u, 5u, 7u, 8u, 9u, 11u}) {
        TaskOrbit::LockFreeQueue q(4, 3, 4, 2);
        auto t = q.tryRegister();
        std::vector<std::uint64_t> input;
        for (unsigned i = 0; i < n; ++i) {
            input.push_back(i);
        }
        auto sent = q.tryPushBulk(*t, input);
        ASSERT_EQ(sent.count, std::min(n, 8u));
        ASSERT_EQ(sent.status, n > 8 ? TaskOrbit::Status::NoSegment : TaskOrbit::Status::Ok);
        if (n > 8) {
            const auto suffix = std::span(input).subspan(sent.count);
            EXPECT_EQ(q.tryPushBulk(*t, suffix).count, 0u);
            ASSERT_EQ(q.reserveSegments(3).status, TaskOrbit::Status::Ok);
            EXPECT_EQ(q.tryPushBulk(*t, suffix).count, suffix.size());
        }
        std::vector<std::uint64_t> out(n + 4, 42);
        EXPECT_EQ(q.tryPopBulk(*t, {}).status, TaskOrbit::Status::Ok);
        auto got = q.tryPopBulk(*t, std::span(out).subspan(1, n + 2));
        EXPECT_EQ(got.status, TaskOrbit::Status::Empty);
        EXPECT_EQ(got.count, n);
        EXPECT_TRUE(std::equal(input.begin(), input.end(), out.begin() + 1));
        EXPECT_EQ(out.front(), 42u);
        EXPECT_EQ(out[n + 1], 42u);
        EXPECT_EQ(out[n + 2], 42u);
        EXPECT_EQ(out.back(), 42u);
        ASSERT_EQ(q.tryPushBulk(*t, input).count, n);
        EXPECT_EQ(q.tryPopBulk(*t, std::span(out).first(n)).status, TaskOrbit::Status::Ok);
    }
}
}
