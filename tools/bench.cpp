#include "Measurement.hpp"

namespace TaskOrbit {
/// Validates command size argc and decimal arguments argv for a single point.
/// No shared state. Returns parameters or throws invalid_argument before allocation.
inline TaskOrbit::Parameters parse(int argc, char** argv) {
    if (argc != 15) {
        throw std::invalid_argument("single|bulk|mutex|pair|control P C S I M in out seed warm_s s rate sample_every flat|recover|burst");
    }
    const TaskOrbit::Parameters p{argv[1], TaskOrbit::number(argv[2], 1, 512),
        TaskOrbit::number(argv[3], 0, 512), TaskOrbit::number(argv[4], 2, 1048576),
        TaskOrbit::number(argv[5], 2, 1048576), TaskOrbit::number(argv[6], 2, 1048576),
        TaskOrbit::number(argv[7], 1, 256), TaskOrbit::number(argv[8], 1, 256),
        TaskOrbit::number(argv[9], 0, UINT32_MAX), TaskOrbit::number(argv[10], 0, 60),
        TaskOrbit::number(argv[11], 1, 3600), TaskOrbit::number(argv[12], 0, 1000000000),
        TaskOrbit::number(argv[13], 0, 1024), argv[14]};
    const bool pair = p.mode == "pair" || p.mode == "control";
    if ((!pair && p.mode != "bulk" && p.mode != "single" && p.mode != "mutex") ||
        pair != (p.consumers == 0) || (p.mode == "pair" && p.producers != 1) ||
        ((p.mode == "single" || p.mode == "pair") && (p.input != 1 || p.output != 1)) ||
        !std::has_single_bit(p.capacity) || p.capacity < p.producers + p.consumers ||
        p.initial > p.limit || (p.limit != p.initial && (p.mode == "mutex" || pair || p.seconds < 2)) ||
        std::uint64_t(p.capacity) * p.limit > (1ull << 26) ||
        (p.producers + p.consumers) * p.seconds > 500000 ||
        (p.profile != "flat" && p.profile != "recover" && p.profile != "burst") ||
        (p.profile != "flat" && p.rate < 10)) {
        throw std::invalid_argument("unsupported point or memory budget exceeded");
    }
    return p;
}
}

/// Executes one benchmark point with argc and argv as documented by parse.
/// Exclusive process entry. Returns 0 for balanced, 1 for invalid or 2 on setup error.
int main(int argc, char** argv) try {
    const auto args = TaskOrbit::parse(argc, argv);
    if (args.warm) {
        auto warm = args;
        warm.seconds = args.warm;
        warm.limit = warm.initial;
        if (!TaskOrbit::Measurement(warm).run(false)) {
            return 1;
        }
    }
    return TaskOrbit::Measurement(args).run(true) ? 0 : 1;
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 2;
}
