#include "Curve.hpp"
#include <gtest/gtest.h>

namespace TaskOrbit {
/// Calibrates SVG generation against complete, sparse and invalid point tables.
/// Private streams only. No parameters or return value. Checks medians and failed points.
TEST(Drivers, Curves) {
    std::ostringstream svg;
    for (const auto* bad : {"", "1", "-1,0", "2,1x", "5;4", "1,1e999"}) {
        std::istringstream input(bad);
        EXPECT_THROW(TaskOrbit::draw(input, svg, "a", "x", "y"), std::invalid_argument);
    }
    std::istringstream rows("0,0\n1,9\n1,1\n2,-1\n3,3\n");
    EXPECT_THROW(TaskOrbit::draw(rows, svg, "<", "x", "y"), std::invalid_argument);
    TaskOrbit::draw(rows, svg, "Linux", "threads", "items/s");
    EXPECT_NE(svg.str().find("1, 5 n=2"), std::string::npos);
    EXPECT_NE(svg.str().find("×1"), std::string::npos);
    EXPECT_NE(svg.str().find("0, 0 n=1"), std::string::npos);
    EXPECT_NE(svg.str().find("</svg>"), std::string::npos);
}
}
