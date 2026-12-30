#include "Curve.hpp"
#include <iostream>

/// Renders stdin samples to stdout with argc and argv specifying title and axis labels.
/// Exclusive stream access. Returns 0 on success, 1 on output failure or 2 on input error.
int main(int argc, char** argv) try {
    if (argc != 4) {
        throw std::invalid_argument("title x_label y_label");
    }
    TaskOrbit::draw(std::cin, std::cout, argv[1], argv[2], argv[3]);
    return std::cout ? 0 : 1;
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 2;
}
