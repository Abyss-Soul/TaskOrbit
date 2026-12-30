#include "p08/Screen.hpp"
#include <gtest/gtest.h>
#include <cstdlib>
#include <sys/wait.h>

namespace TaskOrbit::P08 {
/// Builds synthetic 1P1C inputs for a registered wave or native screen.
/// The delivery rate varies by round. Private fixture, returns CSV.
std::string fixture(bool native) {
    std::ostringstream csv;
    for (unsigned r : {2u, 3u, 1u}) {
        const auto seed = 70810007 + (native ? 1000 : 0) + 100 * r;
        const auto ns = 1000000000ull * r;
        for (std::string_view queue : {"control", "faa", "lprq"}) {
            for (std::string_view mode : {"clean", "sample", "audit"}) {
                if ((mode == "audit" && !native) || (queue == "control" && mode != "clean")) continue;
                csv << std::setprecision(15) << "case," << queue << (native ? ",native" : ",wave")
                    << ",1,1,10000000," << seed << ',' << mode << ",2,0\nwarm,2000000000,1000000\n"
                    << "worker,0,10000000,10000000,0," << ns << "\nworker,1,10000000,10000000,0,"
                    << ns << "\nrun," << seed << ",10000000,10000000,11,12," << ns << ',' << r << ",0\n";
                if (mode == "audit") csv << "peak,8193,8200\n";
                if (queue != "control") csv << "growth,27,0\n";
                const auto w = TaskOrbit::P08::timed(seed, 0, 10000000);
                const auto c = TaskOrbit::P08::timed(seed, 1, 10000000);
                for (std::string_view name : {"push", "pop", "pressure", "empty", "write_all", "read_all", "all"}) {
                    csv << "latency," << name;
                    if (mode != "sample" || name == "pressure" || name == "empty") {
                        csv << ",0,-1,-1,-1,-1,-1,-1,-1\n";
                    } else {
                        const auto n = name == "all" ? w + c : (name == "push" || name == "write_all" ? w : c);
                        csv << ',' << n << ",1,1,1,1,1,1,1\n";
                    }
                }
                csv << "total,10000000,10000000,10000000,10000000,0,0,11,12," << ns << ','
                    << r << ',' << 1e7 / r << ',' << r / 10. << '\n';
            }
        }
    }
    return csv.str();
}
}

namespace TaskOrbit::P08 {
struct FailedFlush final : std::stringbuf {
    /// Simulates a late write error. Exclusive buffer, no input. Returns failure.
    int sync() override { return -1; }
};
}

/// Checks sampling group edges, the short final block and a failed final flush.
/// Private data and streams. No input or output.
TEST(P08, MaskAndFlush) {
    EXPECT_EQ(TaskOrbit::P08::timed(0, 0, 0), 0u);
    EXPECT_EQ(TaskOrbit::P08::timed(0, 0, 1), 1u);
    for (auto seed : {0u, UINT32_MAX}) {
        EXPECT_EQ(TaskOrbit::P08::timed(seed, 127, 32), 1u);
        EXPECT_EQ(TaskOrbit::P08::timed(seed, 127, 4064), 127u);
        EXPECT_EQ(TaskOrbit::P08::timed(seed, 127, 4093), 128u);
        EXPECT_EQ(TaskOrbit::P08::timed(seed, 127, 4093ull * 10000), 1280000u);
    }
    std::istringstream input(TaskOrbit::P08::fixture(false));
    TaskOrbit::P08::FailedFlush buffer;
    std::ostream output(&buffer);
    TaskOrbit::P08::screen(input, output, 1, 0, 7);
    EXPECT_TRUE(output.bad());
    EXPECT_FALSE(buffer.str().empty());
}

/// Checks the two complete campaigns, unordered seeds, missing rows and invalid
/// scenarios. No arguments or return value. Private streams only.
TEST(P08, Screens) {
    for (bool native : {false, true}) {
        const auto text = TaskOrbit::P08::fixture(native);
        std::istringstream in(text);
        std::ostringstream out;
        TaskOrbit::P08::screen(in, out, 1, native, 7);
        const auto result = out.str();
        EXPECT_EQ(std::count(result.begin(), result.end(), '\n'), 9);
        EXPECT_NE(result.find("lprq,median,5000000,0.2,1,1,5000000,5000000,1,1,1\n"), result.npos);
        EXPECT_NE(result.find("faa,median,5000000,0.2,1,1,5000000,5000000,1,1,1\n"), result.npos);
        for (const auto& bad : {text + text, text.substr(1), text.substr(0, text.size() / 2)}) {
            std::istringstream partial(bad);
            std::ostringstream empty;
            EXPECT_THROW(TaskOrbit::P08::screen(partial, empty, 1, native, 7), std::invalid_argument);
            EXPECT_TRUE(empty.str().empty());
        }
    }
    std::istringstream empty;
    std::ostringstream out;
    EXPECT_THROW(TaskOrbit::P08::screen(empty, out, 0, 0, 1), std::invalid_argument);
    EXPECT_THROW(TaskOrbit::P08::screen(empty, out, 7, 0, 1), std::invalid_argument);
    EXPECT_THROW(TaskOrbit::P08::screen(empty, out, 1, 2, 1), std::invalid_argument);
    EXPECT_THROW(TaskOrbit::P08::screen(empty, out, 1, 0, 0), std::invalid_argument);
    EXPECT_THROW(TaskOrbit::P08::screen(empty, out, 6, 1, 65), std::invalid_argument);
}

/// Measures selection bias with distinct success rates inside and outside
/// the timed reads. Private synthetic data. No parameters or result.
TEST(P08, SampleBias) {
    const auto data = TaskOrbit::P08::fixture(false);
    const auto first = data.find("case,faa,wave,1,1,10000000,70810207,sample");
    ASSERT_NE(first, data.npos);
    auto text = data.substr(first, data.find("case,", first + 1) - first);
    const auto w = TaskOrbit::P08::timed(70810207, 0, 10000000);
    const auto c = TaskOrbit::P08::timed(70810207, 1, 10000000);
    const auto reads = TaskOrbit::P08::timed(70810207, 1, 20000000);
    const std::pair<std::string, std::string> changes[]{
        {"worker,1,10000000,10000000", "worker,1,10000000,20000000"},
        {"pop," + std::to_string(c), "pop,100000"},
        {"empty,0,-1,-1,-1,-1,-1,-1,-1", "empty," + std::to_string(reads - 100000) + ",1,1,1,1,1,1,1"},
        {"read_all," + std::to_string(c), "read_all," + std::to_string(reads)},
        {"latency,all," + std::to_string(w + c), "latency,all," + std::to_string(w + reads)},
        {"10000000,0,0,11,12", "20000000,0,10000000,11,12"}
    };
    for (const auto& [before, after] : changes) {
        const auto at = text.find(before);
        ASSERT_NE(at, text.npos);
        text.replace(at, before.size(), after);
    }
    std::istringstream in(text);
    const auto result = TaskOrbit::P08::observe(in);
    EXPECT_DOUBLE_EQ(result.sampledReadSuccess, 100000. / reads);
    EXPECT_DOUBLE_EQ(result.otherReadSuccess, 9900000. / (20000000 - reads));
}

/// Rejects corrupt counters, duplicate seeds, missing samples and non-finite
/// metrics. No inputs or return value. Private streams only.
TEST(P08, CorruptScreen) {
    const auto good = TaskOrbit::P08::fixture(true);
    const std::pair<std::string_view, std::string_view> changes[]{
        {"warm,2000000000", "warm,1999999999"}, {"worker,0,", "worker,1,"},
        {"case,control", "case,,control"}, {"warm,2000000000", "warm,-1"},
        {",0.2\n", ",0.2x\n"}, {",0.2\n", ",nan\n"}, {",0.2\n", ",0.4\n"},
        {"peak,8193,8200", "peak,8201,8200"}, {"growth,27,0", "growth,27,0,1"},
        {"push,3", "push,1"}, {",1,1,1,1,1,1,1\n", ",1,1,1,1,999,999,1\n"},
        {",1,1,1,1,1,1,1\n", ",0.9,1,1,1,1,1,1\n"}, {"latency,pop", "latency,push"},
        {"10000000,0,0,11", "10000000,0,1,11"},
        {",1,1,10000000", ",65,1,10000000"}, {"worker,0", "worker,42949672960"}
    };
    for (const auto& [before, after] : changes) {
        auto text = good;
        const auto at = text.find(before);
        ASSERT_NE(at, text.npos);
        text.replace(at, before.size(), after);
        std::istringstream input(text);
        std::ostringstream out;
        EXPECT_THROW(TaskOrbit::P08::screen(input, out, 1, 1, 7), std::invalid_argument) << before;
        EXPECT_TRUE(out.str().empty());
    }
    const auto end = good.find("case,control", 1);
    std::istringstream duplicate(good.substr(0, end) + good);
    std::ostringstream out;
    EXPECT_THROW(TaskOrbit::P08::screen(duplicate, out, 1, 1, 7), std::invalid_argument);
    auto mismatch = good;
    const auto second = mismatch.find("case,faa");
    mismatch.replace(mismatch.find(",11,12,", second), 7, ",13,12,");
    mismatch.replace(mismatch.find(",11,12,", second), 7, ",13,12,");
    std::istringstream wrong(mismatch);
    EXPECT_THROW(TaskOrbit::P08::screen(wrong, out, 1, 1, 7), std::invalid_argument);
    auto missing = good;
    for (auto i = missing.find("70811207"); i != missing.npos; i = missing.find("70811207")) {
        missing.replace(i, 8, "70811208");
    }
    std::istringstream stale(missing);
    EXPECT_THROW(TaskOrbit::P08::screen(stale, out, 1, 1, 7), std::out_of_range);
    for (const auto* command : {"./TaskOrbitP08Screen", "./TaskOrbitP08Screen 6 1 64 </dev/null"}) {
        const auto code = std::system(command);
        ASSERT_NE(code, -1);
        ASSERT_TRUE(WIFEXITED(code));
        EXPECT_EQ(WEXITSTATUS(code), 2);
    }
}
