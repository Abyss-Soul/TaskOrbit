#include "Screen.hpp"

/// Reads one point's complete P08 screen on stdin. Sole process coordinator.
/// argc/argv supply point index, pattern index and H. Returns 0 on success,
/// 1 on output failure or 2 on malformed, missing or inconsistent observations.
int main(int argc, char** argv) try {
    if (argc != 4) throw std::invalid_argument("point_index pattern_index H");
    TaskOrbit::P08::screen(std::cin, std::cout, TaskOrbit::number(argv[1], 1, 6),
                           TaskOrbit::number(argv[2], 0, 1), TaskOrbit::number(argv[3], 1, 64));
    return std::cout ? 0 : 1;
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 2;
}
