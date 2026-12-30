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
#include "Measurement.hpp"

namespace TaskOrbit {
/// Checks pure scheduling including exact ticks, burst boundaries and retained debt.
/// No parameters or return value. Reports lost or prematurely scheduled arrivals.
TEST(Drivers, Rate) {
    TaskOrbit::Plan flat(30, 3, "flat");
    EXPECT_EQ(flat.due(0), 0u);
    EXPECT_EQ(flat.due(333333333), 0u);
    EXPECT_EQ(flat.arrival(1), 333333334u);
    EXPECT_EQ(flat.due(flat.arrival(1)), 1u);
    EXPECT_EQ(flat.due(UINT64_MAX), 90u);
    EXPECT_EQ(flat.arrival(0), 0u);
    EXPECT_EQ(flat.arrival(91), 0u);
    EXPECT_EQ(flat.arrival(90), 30000000000ull);
    TaskOrbit::Plan recovery(155, 100, "recover");
    EXPECT_EQ(recovery.due(30000000000ull), 2100u);
    EXPECT_EQ(recovery.due(35000000000ull), 2700u);
    EXPECT_EQ(recovery.due(36000000000ull), 2770u);
    TaskOrbit::Plan burst(60, 100, "burst");
    EXPECT_EQ(burst.cumulative.back(), 4450u);
    TaskOrbit::Plan extreme(3600, 1000000000, "burst");
    EXPECT_EQ(extreme.arrival(extreme.cumulative.back()), 3600000000000ull);
}

/// Checks private digest, histogram, quantile eligibility and mutex boundaries.
/// No parameters or result. Reports unexpected validity or a broken control FIFO.
TEST(Drivers, Sampling) {
    TaskOrbit::Histogram a, b;
    EXPECT_EQ(a.quantile(990), -1);
    a.record(0);
    EXPECT_EQ(a.quantile(500), 0);
    a.record(32);
    EXPECT_EQ(a.quantile(1000), 33);
    EXPECT_EQ(a.quantile(0), -1);
    EXPECT_EQ(a.quantile(1001), -1);
    for (unsigned i = 0; i < 99997; ++i) {
        b.record(20);
    }
    a.add(b);
    EXPECT_EQ(a.quantile(999), -1);
    a.record(UINT64_MAX);
    EXPECT_EQ(a.quantile(999), 20);
    EXPECT_EQ(a.quantile(1000), INT64_MAX);
    TaskOrbit::Digest x, y;
    x.accept(0);
    x.accept(2);
    y.accept(1);
    y.accept(1);
    EXPECT_NE(x, y);
    TaskOrbit::Digest z;
    z.add(x);
    EXPECT_EQ(z, x);
    TaskOrbit::Control control;
    control.data.resize(2);
    std::uint64_t values[]{4, 5, 6};
    EXPECT_EQ(control.transfer(false, values, 1), 0u);
    EXPECT_EQ(control.transfer(true, values, 3), 2u);
    EXPECT_EQ(control.transfer(false, values, 1), 1u);
    EXPECT_EQ(control.transfer(true, values + 2, 1), 1u);
    EXPECT_EQ(control.transfer(false, values, 3), 2u);
    EXPECT_EQ(values[0], 5u);
    EXPECT_EQ(values[1], 6u);
}

/// Runs each supported adapter on independent queues with bounded workers.
/// No parameters or return value. Fails on digest mismatch or undelivered debt.
TEST(Drivers, Adapters) {
    for (std::string_view mode : {"single", "bulk", "mutex", "pair", "control"}) {
        const bool pair = mode == "pair" || mode == "control";
        TaskOrbit::Parameters params{mode, 1, pair ? 0u : 1u, 4, 2, mode == "bulk" ? 4u : 2u,
            mode == "bulk" ? 4u : 1u, 1, 47, 0, mode == "bulk" ? 2u : 1u, 10000, 1, "flat"};
        TaskOrbit::Measurement point(params);
        EXPECT_TRUE(point.run(false));
        EXPECT_EQ(point.samples[0].in.count, params.rate * params.seconds);
        EXPECT_GT(point.samples[0].push.count, 0u);
        EXPECT_GT(point.samples[pair ? 0 : 1].pop.count, 0u);
    }
}
}
