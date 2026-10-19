//
// branch_tag_sync_stress.cpp : stress test, not a unit test.
//
// Hammers an "original" database with concurrent branch and tag creation
// and deletion, concurrent reads and writes to its main branch, while
// separately syncing -- via both push() and pull() -- five independent
// "copy" databases from the original. No thread ever reads or writes a
// copy except to synchronize it. The actual data policy and run
// orchestration live in stress_common (see stress_common.h for the full
// rationale) -- this file is just command line parsing, instantiating a
// stress::BranchTagSyncStress with that configuration, and waiting for it
// to finish.
//
// This is deliberately not registered with CTest -- see
// stress_tests/CMakeLists.txt. Run it directly, e.g.:
//
//     ./branch_tag_sync_stress /tmp/stress_db --duration 30 --copies 5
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
    CLI::App app{"branch_tag_sync_stress -- hammer a database with concurrent branch/tag "
                "creation and deletion, concurrent reads and writes, while continuously "
                "syncing (via both push and pull) several copy databases"};
    argv = app.ensure_utf8(argv);

    stress::BranchTagSyncConfig config;

    app.add_option("root", config.root,
                   "directory to create/open 'original' and 'copy1'..'copyN' databases under")
        ->required();
    app.add_option("--copies", config.copies, "number of copy databases to sync to (default 5)");
    app.add_option("--churn-threads", config.churnThreads,
                   "number of branch/tag create/delete threads (default 4)");
    app.add_option("--writers", config.writers, "number of concurrent writer threads on main (default 4)");
    app.add_option("--readers", config.readers, "number of concurrent reader threads on main (default 4)");
    app.add_option("--duration", config.durationSeconds, "how long to run the load, in seconds (default 15)");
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
    app.add_option("--branch-pool", config.branchPoolSize,
                  "number of candidate branch names churn threads create/delete from (default 8)");
    app.add_option("--tag-pool", config.tagPoolSize,
                  "number of candidate tag names churn threads create/delete from (default 8)");
    config.seed = std::random_device{}();
    app.add_option("--seed", config.seed, "seed for randomized choices (default random)");

    CLI11_PARSE(app, argc, argv);

    stress::BranchTagSyncStress runner(config);
    return runner.run();
}
