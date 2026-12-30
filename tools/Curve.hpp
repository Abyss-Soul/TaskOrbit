#pragma once

#include <algorithm>
#include <cmath>
#include <istream>
#include <map>
#include <numeric>
#include <ostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

namespace TaskOrbit {
struct Points {
    std::vector<double> values;
    unsigned missing{};
};

/// Reads x,y pairs from private input, treating negative y as a failed observation.
/// Writes SVG with title and axis labels xName and yName to exclusive output.
/// No return value. Throws invalid_argument on missing or malformed data or labels.
inline void draw(std::istream& input, std::ostream& output, const std::string& title,
                 const std::string& xName, const std::string& yName) {
    for (const auto* label : {&title, &xName, &yName}) {
        if (label->empty() || label->find_first_of("<>&") != std::string::npos) {
            throw std::invalid_argument("invalid chart label");
        }
    }
    std::map<double, TaskOrbit::Points> points;
    std::string line;
    double xMax = 1, yMax = 1;
    while (std::getline(input, line)) {
        std::istringstream row(line);
        double x{}, y{};
        char comma{}, extra{};
        if (!(row >> x >> comma >> y) || comma != ',' || row >> extra ||
            !std::isfinite(x) || !std::isfinite(y) || x < 0) {
            throw std::invalid_argument("expected x,y");
        }
        if (y < 0) {
            ++points[x].missing;
        } else {
            points[x].values.push_back(y);
        }
        xMax = std::max(xMax, x);
        yMax = std::max(yMax, y);
    }
    if (points.empty()) {
        throw std::invalid_argument("no points");
    }
    output << "<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 1000 500' "
              "font-family='sans-serif' font-size='14' fill='#183149'>"
              "<rect width='1000' height='500' fill='white'/>"
              "<text x='30' y='34' font-size='21'>" << title << "</text>"
              "<text x='30' y='66'>" << yName << "</text>"
              "<text x='965' y='66' text-anchor='end'>Median / min–max · n per point · × missing or failed</text>";
    for (unsigned i = 0; i <= 5; ++i) {
        const auto y = 410 - 62 * i;
        output << "<path stroke='#dee5ec' d='M110 " << y << "h840'/>"
               << "<text x='102' y='" << y + 5 << "' text-anchor='end'>" << yMax * (i / 5.) << "</text>"
               << "<text x='" << 110 + i * 168 << "' y='435' text-anchor='middle'>" << xMax * (i / 5.) << "</text>";
    }
    bool connected = false;
    double prevX{}, prevY{};
    for (auto& [x, point] : points) {
        auto& v = point.values;
        const double px = 110 + x / xMax * 840;
        if (point.missing) {
            output << "<text x='" << px << "' y='87' fill='#ba391f'>×" << point.missing << "</text>";
        }
        if (v.empty()) {
            connected = false;
            continue;
        }
        std::sort(v.begin(), v.end());
        const double middle = std::midpoint(v[(v.size() - 1) / 2], v[v.size() / 2]);
        const double py = 410 - middle / yMax * 310;
        if (connected) {
            output << "<path stroke='#186289' stroke-width='2' d='M" << prevX << ' ' << prevY
                   << "L" << px << ' ' << py << "'/>";
        }
        output << "<path stroke='#4da89d' stroke-width='3' d='M" << px << ' '
               << 410 - v.front() / yMax * 310 << "V" << 410 - v.back() / yMax * 310 << "'/>"
               << "<circle r='4' fill='#154665' cx='" << px << "' cy='" << py << "'><title>"
               << x << ", " << middle << " n=" << v.size() << "</title></circle>";
        if (points.size() <= 24) {
            output << "<text x='" << px + 5 << "' y='" << py - 7 << "'>n=" << v.size() << "</text>";
        }
        connected = true;
        prevX = px;
        prevY = py;
    }
    output << "<text x='530' y='476' text-anchor='middle'>" << xName << "</text></svg>\n";
}
}
