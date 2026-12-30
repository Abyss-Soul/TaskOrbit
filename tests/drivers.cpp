#include "Arguments.hpp"
#include "Load.hpp"
#include <gtest/gtest.h>

namespace TaskOrbit {
/// Calibrates command boundaries and checks private accounting against corrupt IDs.
/// No parameters or return. Reports false acceptance, missing or duplicated IDs.
TEST(Drivers, Accounts) {
    for (const auto* arg : {"", "-1", "0", "3", "2x", "4294967296"}) {
        EXPECT_THROW(TaskOrbit::number(arg, 1, 2), std::invalid_argument);
    }
    EXPECT_EQ(TaskOrbit::number("1", 1, 2), 1u);
    EXPECT_EQ(TaskOrbit::number("2", 1, 2), 2u);
    TaskOrbit::Trial trial({1, 1, 2, 10, 10});
    TaskOrbit::Account totals;
    EXPECT_FALSE(trial.reconcile(totals));
    trial.accounts[1].received = {0, 0};
    EXPECT_FALSE(trial.reconcile(totals));
    trial.accounts[1].received = {0, 2};
    EXPECT_FALSE(trial.reconcile(totals));
    trial.accounts[1].received = {0, 1};
    EXPECT_TRUE(trial.reconcile(totals));
    TaskOrbit::Trial live({2, 2, 10000, 271, 10});
    EXPECT_TRUE(live.run());
}
}
