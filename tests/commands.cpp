#include <cstdlib>
#include <gtest/gtest.h>

namespace TaskOrbit {
/// Exercises executable entry points and diagnostic callbacks in separate processes.
/// Requires the CTest binary directory as cwd. No parameters or return. Checks exit codes.
TEST(Drivers, Commands) {
    EXPECT_EQ(std::system("./TaskOrbitStress 1 1 1000 2 0 60 2"), 0);
    EXPECT_EQ(std::system("./TaskOrbitStressTrace 2 1 10000 3 0 60"), 0);
    EXPECT_NE(std::system("./TaskOrbitStress"), 0);
    EXPECT_NE(std::system("./TaskOrbitStress 1 1 0 1 0 60"), 0);
    EXPECT_EQ(std::system("./TaskOrbitBench pair 1 0 2 2 2 1 1 5 0 1 10000 1 flat"), 0);
    EXPECT_EQ(std::system("./TaskOrbitBenchTrace bulk 2 1 4 2 4 8 2 5 0 2 0 8 flat"), 0);
    EXPECT_NE(std::system("./TaskOrbitBench"), 0);
    EXPECT_NE(std::system("./TaskOrbitBench single 1 1 2 3 2 1 1 3 0 1 0 0 flat"), 0);
    EXPECT_NE(std::system("./TaskOrbitBench single 1 1 2 2 2 1 1 3 0 1 0 0 bad"), 0);
    EXPECT_EQ(std::system("printf '0,0\\n1,4\\n' | ./TaskOrbitPlot example threads items"), 0);
    EXPECT_NE(std::system("./TaskOrbitPlot"), 0);
    EXPECT_NE(std::system("printf 'bad' | ./TaskOrbitPlot example threads items"), 0);
}
}
