//
// concurrent_rw_stress.cpp : stress test, not a unit test.
//
// Heavily loads a database with concurrent writer and reader threads,
// looking for corruption, partial-file/reversion bugs, orphans, missing
// files, crashes, or deadlocks caused by synchronization bugs. The actual
// data policy and run orchestration live in stress_common (see
// stress_common.h for the full rationale) -- this file is just command
// line parsing, instantiating a stress::ConcurrentRWStress with that
// configuration, and waiting for it to finish.
//
// This is deliberately not registered with CTest -- see
// stress_tests/CMakeLists.txt. Run it directly, e.g.:
//
//     ./concurrent_rw_stress /tmp/stress_db --duration 30 --writers 8 --readers 8
//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <random>

#include <CLI/CLI.hpp>

#include "stress_common.h"

int main(int argc, char *argv[]) {
    CLI::App app{"concurrent_rw_stress -- hammer a database with concurrent readers and writers, "
                "looking for corruption, orphans, missing files, crashes, or deadlocks"};
    argv = app.ensure_utf8(argv);

    stress::ConcurrentRWConfig config;

    app.add_option("root", config.root, "path to create/open the database at")->required();
    app.add_option("--writers", config.writers, "number of concurrent writer threads (default 4)");
    app.add_option("--readers", config.readers, "number of concurrent reader threads (default 4)");
    app.add_option("--duration", config.durationSeconds, "how long to run the load, in seconds (default 10)");
    app.add_option("--batch-size", config.batchSize, "records written per writer commit, and width of the "
                  "random region each write claims (default 50)");
    app.add_option("--read-span", config.readSpan, "width of the random region each read targets (default 50)");
    app.add_option("--read-batch-size", config.readBatchSize,
                  "max records requested per reader read() call (default 500)");
    app.add_option("--region-min", config.regionMin, "low end (inclusive) of the simulated time range (default -5000)");
    app.add_option("--region-max", config.regionMax, "high end (inclusive) of the simulated time range (default 5000)");
    app.add_option("--open-timeout", config.openTimeoutSeconds,
                  "seconds a thread waits for its Access to open before giving up (default 30)");
    app.add_option("--watchdog-grace", config.watchdogGraceSeconds,
                  "extra seconds beyond --duration before the watchdog declares a hang and force-exits (default 60)");
    config.seed = std::random_device{}();
    app.add_option("--seed", config.seed, "seed for reader column selection (default random)");

    CLI11_PARSE(app, argc, argv);

    stress::ConcurrentRWStress runner(config);
    return runner.run();
}
