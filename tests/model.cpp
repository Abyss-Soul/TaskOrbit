#include "Model.hpp"
#include "Ring.hpp"
#include <gtest/gtest.h>

namespace TaskOrbit {
/// Calibrates the private FIFO oracle against known histories in isolation.
/// No parameters or return value. Fails on any misclassification.
TEST(Model, Calibration) {
    std::vector<TaskOrbit::Operation> history{
        {0, 1, 0, TaskOrbit::Action::Push, 1}, {2, 3, 1, TaskOrbit::Action::Push, 2},
        {4, 7, 2, TaskOrbit::Action::Pop, 1}, {5, 6, 3, TaskOrbit::Action::Pop, 2}};
    EXPECT_TRUE(TaskOrbit::explains(history, {}, {}));
    std::swap(history[2].value, history[3].value);
    EXPECT_TRUE(TaskOrbit::explains(history, {}, {}));
    history[3].thread = 2;
    EXPECT_FALSE(TaskOrbit::explains(history, {}, {}));
    history[3].thread = 3;
    history[2].finish = 5;
    history[3].start = 6;
    history[3].finish = 7;
    EXPECT_FALSE(TaskOrbit::explains(history, {}, {}));
    history[2].value = 1;
    EXPECT_FALSE(TaskOrbit::explains(history, {}, {}));
    history[3].action = TaskOrbit::Action::Empty;
    EXPECT_FALSE(TaskOrbit::explains(history, {}, {2}));
    history.resize(2);
    EXPECT_FALSE(TaskOrbit::explains(history, {}, {1}));
    EXPECT_FALSE(TaskOrbit::explains(history, {}, {1, 1}));
    history[1].action = TaskOrbit::Action::Rejected;
    EXPECT_FALSE(TaskOrbit::explains(history, {}, {1}));
    history[1].resourceFailure = true;
    EXPECT_TRUE(TaskOrbit::explains(history, {}, {1}));
    history[0].finish = 0;
    EXPECT_FALSE(TaskOrbit::explains(history, {}, {1}));
    history.resize(17);
    EXPECT_FALSE(TaskOrbit::explains(history, {}, {}));
}

/// Checks empty/full, delayed tail, stale CAS and wrap on private rings.
/// No parameters or return value. Fails on wrong tickets, generations or codes.
TEST(Ring, Handoff) {
    TaskOrbit::Detail::Ring free(2, true), active(2, false);
    EXPECT_EQ(active.take(), TaskOrbit::Detail::none);
    for (int j = 0; j < 40; ++j) {
        for (unsigned i = 0; i < 2; ++i) {
            ASSERT_EQ(free.take(), i);
            auto pos = active.position();
            ASSERT_TRUE(active.publish(pos, i));
            ASSERT_FALSE(active.publish(pos, 1 - i));
        }
        ASSERT_EQ(free.take(), TaskOrbit::Detail::none);
        for (unsigned i = 0; i < 2; ++i) {
            ASSERT_EQ(active.take(), i);
            ASSERT_TRUE(free.publish(free.position(), i));
        }
    }
    active.reset();
    active.cells[0].store(TaskOrbit::Detail::pack(1, 1));
    auto pos = active.position();
    EXPECT_EQ(pos.ticket, 5u);
    ASSERT_TRUE(active.publish(pos, 3));
    EXPECT_TRUE(active.position().end);
    EXPECT_EQ(active.take(), 1u);
    EXPECT_EQ(active.take(), 3u);
    EXPECT_EQ(active.take(), 3u);
    EXPECT_EQ(TaskOrbit::Detail::pack((1ull << 43) - 1, (1ull << 21) - 1), UINT64_MAX);
}
}
