#include "Trial.hpp"

/// Runs one P08 scenario using argc/argv on an exclusive process.
/// Returns 0 after verification, 2 for bad arguments or 1 for a failed run.
int main(int argc, char** argv) {
    try {
        const auto o = TaskOrbit::P08::options(argc, argv);
        std::cout << std::setprecision(15) << "case";
        for (int i = 1; i < argc; ++i) std::cout << ',' << argv[i];
        std::cout << std::endl;
        if (o.queue == "lprq") {
            TaskOrbit::P08::measure<::LPRQueue<std::uint64_t, false, 1024, true>>(o, std::cout);
        } else if (o.queue == "faa") {
            TaskOrbit::P08::measure<::FAAArrayQueue<std::uint64_t, false, 1024, true>>(o, std::cout);
        } else if (o.queue == "orbit") {
            TaskOrbit::P08::measure<TaskOrbit::P08::Orbit>(o, std::cout);
        } else if (o.queue == "mutex") {
            TaskOrbit::P08::measure<TaskOrbit::P08::Mutex>(o, std::cout);
        } else {
            TaskOrbit::P08::measure<TaskOrbit::P08::Direct>(o, std::cout);
        }
        return std::cout ? 0 : 1;
    } catch (const std::invalid_argument& error) {
        std::cerr << error.what() << '\n';
        return 2;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
