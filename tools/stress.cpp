#include "Load.hpp"
#include "Arguments.hpp"

/// Runs a single-process stress sequence. Exclusive entry with argc and argv of
/// producers, consumers, items, seed, seconds and stall limit, optionally S. Returns 0 on success,
/// 1 on failed validation or 2 for an invalid invocation or setup error.
int main(int argc, char** argv) try {
    if (argc != 7 && argc != 8) {
        throw std::invalid_argument("P C items seed seconds stall_seconds [S]");
    }
    TaskOrbit::Load load{TaskOrbit::number(argv[1], 1, 512), TaskOrbit::number(argv[2], 1, 512),
        TaskOrbit::number(argv[3], 1, 10000000), TaskOrbit::number(argv[4], 0, UINT32_MAX),
        TaskOrbit::number(argv[6], 1, 600)};
    if (argc == 8) {
        load.capacity = TaskOrbit::number(argv[7], load.producers + load.consumers, 1048576);
    }
    const auto end = std::chrono::steady_clock::now() +
        std::chrono::seconds(TaskOrbit::number(argv[5], 0, 86400));
    std::cout << "seed,P,C,D,empty,pressure,links,retries,retired,reused,blocked,valid\n";
    do {
        TaskOrbit::Trial trial(load);
        if (!trial.run()) {
            return 1;
        }
        ++load.seed;
    } while (std::chrono::steady_clock::now() < end);
    return 0;
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 2;
}
