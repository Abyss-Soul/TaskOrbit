#include "Measurement.hpp"
#include <gtest/gtest.h>

namespace TaskOrbit {
/// Verifies trace snapshots before and after retirement, growth and reuse.
/// Exclusive checkpoints. No parameters or return value. Checks exact state counts.
TEST(Drivers, Resources) {
    TaskOrbit::LockFreeQueue q(2, 1, 3, 2);
    auto t = q.tryRegister();
    EXPECT_EQ(TaskOrbit::Detail::Inspect::resources(q), (std::array<std::uint64_t, 4>{1, 1, 0, 0}));
    for (unsigned j = 0; j < 4; ++j) {
        EXPECT_EQ(q.tryPush(*t, j), TaskOrbit::Status::Ok);
    }
    EXPECT_EQ(TaskOrbit::Detail::Inspect::resources(q), (std::array<std::uint64_t, 4>{0, 2, 0, 0}));
    for (unsigned j = 0; j < 3; ++j) {
        std::uint64_t out{};
        ASSERT_EQ(q.tryPop(*t, out), TaskOrbit::Status::Ok);
        EXPECT_EQ(out, j);
    }
    EXPECT_EQ(TaskOrbit::Detail::Inspect::resources(q), (std::array<std::uint64_t, 4>{0, 1, 1, 0}));
    EXPECT_EQ(q.tryPush(*t, 4), TaskOrbit::Status::Ok);
    EXPECT_EQ(q.tryPush(*t, 5), TaskOrbit::Status::Ok);
    EXPECT_EQ(q.reserveSegments(3).ready, 3u);
    EXPECT_EQ(TaskOrbit::Detail::Inspect::resources(q), (std::array<std::uint64_t, 4>{1, 2, 0, 0}));
}

/// Calibrates diagnostic event counters with a private observer and known sequence.
/// No parameters or return. Checks split FQ/AQ counts and growth samples.
TEST(Drivers, Diagnostics) {
    TaskOrbit::Sample s;
    s.width = 2;
    TaskOrbit::Sample::current = &s;
    for (auto event : {TaskOrbit::Detail::Event::Scan, TaskOrbit::Detail::Event::Prepared,
                       TaskOrbit::Detail::Event::Linked, TaskOrbit::Detail::Event::Release,
                       TaskOrbit::Detail::Event::Reuse, TaskOrbit::Detail::Event::Retired,
                       TaskOrbit::Detail::Event::Blocked, TaskOrbit::Detail::Event::Rollback}) {
        TaskOrbit::Sample::observe(event, 0, 0);
    }
    for (unsigned width : {2u, 4u, 4u}) {
        TaskOrbit::Sample::observe(TaskOrbit::Detail::Event::Help, width, 0);
        TaskOrbit::Sample::observe(TaskOrbit::Detail::Event::Retry, width, 0);
    }
    TaskOrbit::Sample::current = nullptr;
    EXPECT_EQ(s.scans, 1u);
    EXPECT_EQ(s.preparing.count, 1u);
    EXPECT_EQ(s.growth.count, 1u);
    EXPECT_EQ(s.links, 1u);
    EXPECT_EQ(s.begin, 0u);
    EXPECT_EQ(s.reclaimed, 1u);
    EXPECT_EQ(s.retired, 1u);
    EXPECT_EQ(s.blocked, 1u);
    EXPECT_EQ(s.rollbacks, 1u);
    EXPECT_EQ(s.helps, 3u);
    EXPECT_EQ(s.retries, 3u);
    EXPECT_EQ(s.fqRetry, 1u);
    EXPECT_EQ(s.fqHelp, 1u);
    EXPECT_EQ(s.aqRetry, 2u);
    EXPECT_EQ(s.aqHelp, 2u);
}
}
