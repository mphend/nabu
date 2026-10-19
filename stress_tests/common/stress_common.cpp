//
// stress_common.cpp : shared data policy for nabu stress tests.
// See stress_common.h for the rationale.
//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include "stress_common.h"

#include <cstdio>
#include <functional>
#include <iostream>
#include <random>
#include <thread>

using namespace nabu;

namespace stress {

const size_t kMaxReportsPrinted = 20;

// ---------------------------------------------------------------------
// column radix schemes
// ---------------------------------------------------------------------
//
// Each entry describes one AddressResolver, built by buildResolver()
// below rather than AddressResolver::singleDimension() so that a scheme
// can include a fractional (sub-one-second) chain, not just an integer
// one: 'fractionalPeriods' (may be empty) are pushed via
// pushFractionalRadix(), finest first, same as 'integerPeriods' pushed
// via pushIntegerRadix() (see AddressResolver's own class comment on
// resolve()/resolveRow() for why fractional chunks always sit finer than
// every integer chunk in the resolved row: a column's leaf is its
// finest fractional period if it has any, otherwise its finest integer
// period). When a column is first created, preCreateColumns() assigns
// it one of these, chosen at random, as its own resolver -- rather than
// every column sharing one hard-coded scheme.
//
// Writers already deliberately collide with each other inside a shared
// leaf (see RATIONALE #1 in stress_common.h: any writer may land on any
// column). Varying the radix scheme per column adds an orthogonal kind
// of collision: it varies WHERE each column's leaf boundaries fall, so
// two columns can end up with identical leaf geometry (if their schemes
// happen to share a leaf size) or entirely unrelated geometry, and both
// cases get exercised across the column pool in the same run. Kept as
// its own table, separate from the code that uses it, so a combination
// can be added, removed, or tuned here directly when experimenting,
// without digging through preCreateColumns()'s logic.
//
// NOTE on the fractional-chain entries below: writer/readerThread()
// always generate record times as whole simulation seconds (see
// makeRecord()'s callers -- the fractional part of every BigNumber used
// is always 0), so a fractional chunk always resolves to the same
// (zero) value for every real write in this harness; these schemes
// don't yet exercise fractional-time collisions the way the integer
// schemes exercise integer-time ones. What they do exercise is simply
// that a per-column resolver built with a non-empty fractional chain
// commits and persists correctly at all -- including, deliberately, one
// four-layer case ({10, 10, 10} under {100} below), the same leaf-count
// depth that previously exposed the rootCommit() parent-path bug fixed
// alongside this feature (see metadata_table.cpp).
struct RadixScheme {
    std::vector<unsigned int> fractionalPeriods; // sub-one-second chain, finest first (may be empty)
    std::vector<unsigned int> integerPeriods;    // whole-second-and-up chain, finest first
};

AddressResolver buildResolver(const RadixScheme &scheme) {
    AddressResolver resolver(1);
    for (unsigned int period : scheme.fractionalPeriods)
        resolver.pushFractionalRadix(0, period);
    for (unsigned int period : scheme.integerPeriods)
        resolver.pushIntegerRadix(0, period);
    return resolver;
}

const std::vector<RadixScheme> kRadixSchemes = {
    {{}, {60, 60, 24}},        // seconds, minutes, hours
    {{}, {24, 60, 60}},        // the same three periods, reordered -- a much
                               // coarser leaf size (24) than the scheme above,
                               // despite sharing every period value with it
    {{}, {100}},               // one flat decimal-radix layer; shares no period
                               // value with any other scheme here
    {{}, {60, 100}},           // same leaf size (60) as the first scheme above --
                               // a column on this scheme and one on {60, 60, 24}
                               // land on identical leaf-bucket boundaries, even
                               // though the layers stacked above the leaf differ
    {{}, {10, 10, 10, 10}},    // four matched, much finer decimal layers
    {{1000}, {60, 60, 24}},    // one fractional layer (sub-second, below whole
                               // seconds) under the familiar seconds/minutes/
                               // hours chain -- this column's actual leaf is
                               // that fractional layer, not the integer second
    {{10, 10, 10}, {100}},     // three fine fractional layers under one coarse
                               // integer layer -- entirely fractional below the
                               // one-second mark, same four-layer depth as the
                               // {10, 10, 10, 10} entry above but reached via
                               // the fractional chain instead of the integer one
};

// ---------------------------------------------------------------------
// ErrorLog
// ---------------------------------------------------------------------

void ErrorLog::report(const std::string &who, const std::string &what) {
    std::lock_guard<std::mutex> lock(mMutex);
    mErrors.push_back(who + ": " + what);
    std::cerr << "[" << who << "] ERROR: " << what << std::endl;
}

size_t ErrorLog::size() const {
    std::lock_guard<std::mutex> lock(mMutex);
    return mErrors.size();
}

std::vector<std::string> ErrorLog::all() const {
    std::lock_guard<std::mutex> lock(mMutex);
    return mErrors;
}

// ---------------------------------------------------------------------
// record generation / parsing
// ---------------------------------------------------------------------

std::string formatRecordPayload(int64_t generation, int64_t position, int64_t batchSize, int64_t time) {
    return "generation " + std::to_string(generation) +
           ", record " + std::to_string(position) +
           " of " + std::to_string(batchSize) +
           ", time " + std::to_string(time);
}

RecordMeta parseRecord(const Record &r) {
    std::string s(r.mData->size(), '\0');
    for (size_t i = 0; i < r.mData->size(); i++)
        s[i] = (char) (*r.mData)[i];

    RecordMeta meta;
    long long generation, position, batchSize, time;
    if (sscanf(s.c_str(), "generation %lld, record %lld of %lld, time %lld",
              &generation, &position, &batchSize, &time) == 4) {
        meta.valid = true;
        meta.generation = generation;
        meta.position = position;
        meta.batchSize = batchSize;
        meta.time = time;
    }
    return meta;
}

Record makeRecord(int64_t time, int64_t generation, int64_t position, int64_t batchSize) {
    Record r;
    std::string payload = formatRecordPayload(generation, position, batchSize, time);
    for (char c : payload)
        r.mData->push_back((unsigned char) c);
    r.setTime(BigNumber(time, 0));
    return r;
}

void verifyBatch(const RecordVector &records,
                 const std::string &who,
                 const ColumnName &column,
                 StressStats &stats,
                 ErrorLog &errors) {
    bool haveFirst = false;
    bool pastFirstRun = false;
    int64_t currentGeneration = 0;
    RecordMeta previousMeta;

    for (const Record &r : records) {
        RecordMeta meta = parseRecord(r);

        if (!meta.valid || meta.time != r.getTime().integerPart()) {
            stats.corruptionCount++;
            if (stats.corruptionReportsPrinted++ < kMaxReportsPrinted) {
                std::string s(r.mData->size(), '\0');
                for (size_t i = 0; i < r.mData->size(); i++)
                    s[i] = (char) (*r.mData)[i];
                errors.report(who, "CORRUPTION: column '" + column.getLiteral() +
                                   "' record at time " + r.getTime().print() +
                                   " has a malformed or self-inconsistent payload '" + s + "'");
            }
            continue; // can't reason about generation ordering for this one
        }

        if (!haveFirst) {
            haveFirst = true;
            currentGeneration = meta.generation;
        } else if (meta.generation != currentGeneration) {
            if (meta.generation < currentGeneration && pastFirstRun &&
                previousMeta.position != previousMeta.batchSize) {
                stats.reversionCount++;
                if (stats.reversionReportsPrinted++ < kMaxReportsPrinted) {
                    errors.report(who, "REVERSION: column '" + column.getLiteral() +
                                       "' generation " + std::to_string(currentGeneration) +
                                       " only reached record " + std::to_string(previousMeta.position) +
                                       " of " + std::to_string(previousMeta.batchSize) +
                                       " before older generation " + std::to_string(meta.generation) +
                                       " reappeared at time " + r.getTime().print());
                }
            }
            pastFirstRun = true;
            currentGeneration = meta.generation;
        }

        previousMeta = meta;
    }
}

// ---------------------------------------------------------------------
// writer / reader thread bodies
// ---------------------------------------------------------------------

void writerThread(DatabaseImpPtr db,
                  std::vector<ColumnName> columns,
                  int batchSize,
                  int64_t regionMin,
                  int64_t regionMax,
                  std::atomic<int64_t> &sharedGeneration,
                  int openTimeoutSeconds,
                  unsigned int seed,
                  Clock::time_point deadline,
                  const std::string &who,
                  StressStats &stats,
                  ErrorLog &errors) {
    try {
        std::mt19937 rng(seed);
        std::uniform_int_distribution<size_t> pickColumn(0, columns.size() - 1);
        std::uniform_int_distribution<int64_t> pickStart(regionMin, regionMax - batchSize);

        while (Clock::now() < deadline) {
            const ColumnName &column = columns[pickColumn(rng)];
            int64_t start = pickStart(rng);

            // every batch in the whole run, from every writer thread,
            // gets its own distinct generation number -- see RATIONALE #1
            // for why this must be shared rather than per-thread now that
            // column choice is random rather than one-per-thread
            int64_t generation = sharedGeneration.fetch_add(1);

            // a batch must itself be in strictly increasing time order;
            // one record per consecutive integer time satisfies that
            // trivially while still being randomly placed overall. Every
            // record in the batch shares this iteration's generation
            // number, and self-describes its own position within it (see
            // verifyBatch()).
            RecordVector batch(batchSize);
            for (int i = 0; i < batchSize; i++)
                batch[i] = makeRecord(start + i, generation, i + 1, batchSize);

            // Access's default policy is eReadWrite: "reads cannot be
            // simultaneous with writes" -- any open Access (not just an
            // active write operation) whose time range intersects another
            // open access's blocks the other side for as long as it stays
            // open. Scoping both the Access and the IOOperation to exactly
            // this batch's region (never infinity(), which intersects
            // everything) lets disjoint-region threads run genuinely in
            // parallel, while overlapping ones correctly contend -- this
            // locking is scoped to time ranges, not columns, so two
            // writers landing on the same column here (see pickColumn
            // above) at disjoint regions proceed concurrently too, which
            // is the point: see RATIONALE #1.
            cor::BigNumberRange range(BigNumber(start, 0), BigNumber(start + batchSize - 1, 0));

            AccessPtr access = db->createAccess(mainBranchName(), range, eWrite);
            if (!access->open(openTimeoutSeconds)) {
                stats.openTimeouts++;
                continue;
            }

            IOOperationPtr iop = access.createIOOperation(range);
            iop->write(column, batch);
            iop->commit();

            stats.recordsWritten += batch.size();
        }
    } catch (const cor::Exception &err) {
        errors.report(who, err.what());
    } catch (const std::exception &err) {
        errors.report(who, err.what());
    }
}

void readerThread(DatabaseImpPtr db,
                  std::vector<ColumnName> columns,
                  int readSpan,
                  int readBatchSize,
                  int64_t regionMin,
                  int64_t regionMax,
                  int openTimeoutSeconds,
                  unsigned int seed,
                  Clock::time_point deadline,
                  const std::string &who,
                  StressStats &stats,
                  ErrorLog &errors) {
    try {
        std::mt19937 rng(seed);
        std::uniform_int_distribution<size_t> pickColumn(0, columns.size() - 1);
        std::uniform_int_distribution<int64_t> pickStart(regionMin, regionMax - readSpan);

        while (Clock::now() < deadline) {
            const ColumnName &column = columns[pickColumn(rng)];
            int64_t start = pickStart(rng);
            cor::BigNumberRange range(BigNumber(start, 0), BigNumber(start + readSpan - 1, 0));

            AccessPtr access = db->createAccess(mainBranchName(), range, eRead);
            if (!access->open(openTimeoutSeconds)) {
                stats.openTimeouts++;
                continue;
            }

            IOOperationPtr iop = access.createIOOperation(range);
            RecordVector records;
            iop->read(column, records, (size_t) readBatchSize);

            verifyBatch(records, who, column, stats, errors);

            stats.recordsRead += records.size();
        }
    } catch (const cor::Exception &err) {
        errors.report(who, err.what());
    } catch (const std::exception &err) {
        errors.report(who, err.what());
    }
}

// ---------------------------------------------------------------------
// column setup and cross-run state
// ---------------------------------------------------------------------

void preCreateColumns(DatabaseImpPtr db,
                      const std::vector<ColumnName> &columns,
                      int64_t regionMin,
                      int openTimeoutSeconds,
                      unsigned int seed) {
    int64_t sentinelTime = regionMin - 1;
    cor::BigNumberRange sentinelRange(BigNumber(sentinelTime, 0), BigNumber(sentinelTime, 0));

    AccessPtr setupAccess = db->createAccess(mainBranchName(), sentinelRange, eWrite);
    if (!setupAccess->open(openTimeoutSeconds))
        throw cor::Exception("could not open setup access to pre-create columns");

    std::mt19937 rng(seed);
    std::uniform_int_distribution<size_t> pickScheme(0, kRadixSchemes.size() - 1);

    for (const ColumnName &column : columns) {
        // only takes effect for this column's first-ever write -- see
        // kRadixSchemes's own comment above
        AddressResolver resolver = buildResolver(kRadixSchemes[pickScheme(rng)]);

        RecordVector sentinel(1);
        sentinel[0] = makeRecord(sentinelTime, -1, 1, 1);

        IOOperationPtr iop = setupAccess.createIOOperation(sentinelRange);
        iop->write(column, sentinel, &resolver);
        iop->commit();
    }
}

CrossRunState loadCrossRunState(DatabaseImpPtr db,
                                const ColumnName &testStateColumn,
                                int openTimeoutSeconds) {
    Json::Value priorState;
    {
        cor::BigNumberRange stateRange = cor::BigNumberRange::infinity();
        AccessPtr access = db->createAccess(mainBranchName(), stateRange, eRead);
        if (access->open(openTimeoutSeconds)) {
            IOOperationPtr iop = access.createIOOperation(stateRange);
            RecordVector records;
            iop->read(testStateColumn, records, 1);
            if (!records.empty())
                priorState = records[0].mDataObject;
        }
    }

    CrossRunState state;
    state.priorTotalWritten = priorState.get("totalWritten", 0).asInt64();
    state.priorTotalRead = priorState.get("totalRead", 0).asInt64();
    state.priorTotalCorruption = priorState.get("totalCorruption", 0).asInt64();
    state.priorTotalReversion = priorState.get("totalReversion", 0).asInt64();
    state.priorRuns = priorState.get("runs", 0).asInt64();
    state.startingGeneration = priorState.get("lastGeneration", -1).asInt64() + 1;
    return state;
}

Json::Value persistCrossRunState(DatabaseImpPtr db,
                                 const ColumnName &testStateColumn,
                                 const CrossRunState &prior,
                                 int64_t finalGeneration,
                                 const StressStats &stats,
                                 int openTimeoutSeconds) {
    Json::Value newState;
    newState["lastGeneration"] = (Json::Int64) finalGeneration;
    newState["totalWritten"] = (Json::Int64) (prior.priorTotalWritten + (int64_t) stats.recordsWritten.load());
    newState["totalRead"] = (Json::Int64) (prior.priorTotalRead + (int64_t) stats.recordsRead.load());
    newState["totalCorruption"] =
        (Json::Int64) (prior.priorTotalCorruption + (int64_t) stats.corruptionCount.load());
    newState["totalReversion"] =
        (Json::Int64) (prior.priorTotalReversion + (int64_t) stats.reversionCount.load());
    newState["runs"] = (Json::Int64) (prior.priorRuns + 1);

    cor::BigNumberRange stateRange = cor::BigNumberRange::infinity();
    AccessPtr access = db->createAccess(mainBranchName(), stateRange, eWrite);
    if (!access->open(openTimeoutSeconds))
        throw cor::Exception("could not open access to persist test_state");

    RecordVector stateRecords(1);
    stateRecords[0].setTime(BigNumber(0, 0));
    stateRecords[0].mDataObject = newState;

    IOOperationPtr iop = access.createIOOperation(stateRange);
    iop->write(testStateColumn, stateRecords);
    iop->commit();

    return newState;
}

// ---------------------------------------------------------------------
// ConcurrentRWStress
// ---------------------------------------------------------------------

ConcurrentRWStress::ConcurrentRWStress(ConcurrentRWConfig config) : mConfig(std::move(config)) {
}

int ConcurrentRWStress::run() {
    const ConcurrentRWConfig &cfg = mConfig;

    std::cout << "concurrent_rw_stress: root=" << cfg.root
              << " writers=" << cfg.writers
              << " readers=" << cfg.readers
              << " duration=" << cfg.durationSeconds << "s"
              << " batch-size=" << cfg.batchSize
              << " read-span=" << cfg.readSpan
              << " read-batch-size=" << cfg.readBatchSize
              << " region=[" << cfg.regionMin << ", " << cfg.regionMax << "]"
              << " seed=" << cfg.seed
              << std::endl;

    if (cfg.regionMax - cfg.regionMin + 1 < cfg.batchSize) {
        std::cerr << "region [" << cfg.regionMin << ", " << cfg.regionMax << "] is narrower than --batch-size "
                  << cfg.batchSize << std::endl;
        return 1;
    }
    if (cfg.regionMax - cfg.regionMin + 1 < cfg.readSpan) {
        std::cerr << "region [" << cfg.regionMin << ", " << cfg.regionMax << "] is narrower than --read-span "
                  << cfg.readSpan << std::endl;
        return 1;
    }

    ErrorLog errors;
    StressStats stats;

    try {
        DatabaseImpPtr db(new DatabaseImp(cfg.root));

        if (!db->exists()) {
            std::vector<unsigned int> periods = {60, 60, 24};
            db->tryCreateNew(AddressResolver::singleDimension(periods));
            std::cout << "created new database at " << cfg.root << std::endl;
        } else {
            std::cout << "opening existing database at " << cfg.root << std::endl;
        }
        db->initialize();

        // clean up any leftover mess from a prior, interrupted run before
        // adding fresh load
        db->cleanOrphans(std::cout);

        std::vector<ColumnName> columns;
        for (int i = 0; i < cfg.writers; i++)
            columns.push_back(ColumnName("stress_col_" + std::to_string(i)));

        ColumnName testStateColumn("test_state");
        CrossRunState priorState = loadCrossRunState(db, testStateColumn, cfg.openTimeoutSeconds);

        // offset past every seed handed to a writer/reader thread below
        // (cfg.seed + 0..writers+readers-1), so scheme selection draws
        // from its own independent stream
        preCreateColumns(db, columns, cfg.regionMin, cfg.openTimeoutSeconds,
                         cfg.seed + (unsigned int) (cfg.writers + cfg.readers));

        // one counter shared by every writer thread -- see RATIONALE #1
        // in stress_common.h for why a per-thread counter no longer works
        // now that writers choose a column at random each iteration
        std::atomic<int64_t> sharedGeneration(priorState.startingGeneration);

        Clock::time_point deadline = Clock::now() + std::chrono::seconds(cfg.durationSeconds);

        // ---- watchdog: force-exit (rather than hang forever) if the
        // worker threads have not all finished within duration + grace
        std::atomic<bool> allWorkersDone{false};
        std::thread watchdog([&]() {
            Clock::time_point hangAt = deadline + std::chrono::seconds(cfg.watchdogGraceSeconds);
            while (Clock::now() < hangAt) {
                if (allWorkersDone.load())
                    return;
                std::this_thread::sleep_for(std::chrono::seconds(1));
            }
            if (!allWorkersDone.load()) {
                std::cerr << "\n!!!! WATCHDOG: worker threads did not finish within "
                          << cfg.durationSeconds << "s + " << cfg.watchdogGraceSeconds
                          << "s grace -- declaring a hang/deadlock and force-exiting !!!!"
                          << std::endl;
                std::_Exit(2);
            }
        });
        
        // start garbage collection
        db->getGarbage().start();

        // ---- spawn workers
        std::vector<std::thread> workers;
        for (int i = 0; i < cfg.writers; i++) {
            workers.emplace_back(writerThread, db, columns, cfg.batchSize, cfg.regionMin, cfg.regionMax,
                                 std::ref(sharedGeneration),
                                 cfg.openTimeoutSeconds, cfg.seed + (unsigned int) i, deadline,
                                 "writer" + std::to_string(i), std::ref(stats), std::ref(errors));
        }
        for (int i = 0; i < cfg.readers; i++) {
            workers.emplace_back(readerThread, db, columns, cfg.readSpan, cfg.readBatchSize, cfg.regionMin,
                                 cfg.regionMax, cfg.openTimeoutSeconds,
                                 cfg.seed + (unsigned int) (cfg.writers + i), deadline,
                                 "reader" + std::to_string(i), std::ref(stats), std::ref(errors));
        }

        for (std::thread &t : workers)
            t.join();
        allWorkersDone = true;
        watchdog.join();

        std::cout << "\nworkers finished: wrote " << stats.recordsWritten.load()
                  << " records, read " << stats.recordsRead.load() << " records"
                  << " (" << stats.openTimeouts.load() << " access-open timeouts under contention)"
                  << std::endl;

        // empty the garbage generated by the load just run before checking
        // for orphans -- otherwise garbage still legitimately queued for
        // deletion (not yet processed) would be mistaken for real orphans
        std::cout << "emptying garbage queued during the run..." << std::endl;
        db->getGarbage().emptyAllInteractive();

        // ---- post-load integrity checks: same machinery hello_database uses
        AsyncStatus orphanStats = db->cleanOrphans(std::cout);
        AsyncStatus missingStats = db->countMissing(std::cout);

        bool ok = true;
        if (errors.size() != 0) {
            std::cerr << errors.size() << " thread(s) reported an error (see above)" << std::endl;
            ok = false;
        }
        if (stats.corruptionCount.load() != 0) {
            std::cerr << "FAIL: " << stats.corruptionCount.load() << " corrupted record(s) detected" << std::endl;
            ok = false;
        }
        if (stats.reversionCount.load() != 0) {
            std::cerr << "FAIL: " << stats.reversionCount.load()
                      << " reversion(s) to stale data detected (partial-file/overlapping-write bug)" << std::endl;
            ok = false;
        }
        if (orphanStats.count() != 0) {
            std::cerr << "FAIL: " << orphanStats.count() << " orphan(s) found" << std::endl;
            ok = false;
        }
        if (missingStats.count() != 0) {
            std::cerr << "FAIL: " << missingStats.count() << " missing file(s) found" << std::endl;
            ok = false;
        }
        if (cfg.writers > 0 && stats.recordsWritten.load() == 0) {
            std::cerr << "FAIL: no writer ever made progress (possible starvation/deadlock)" << std::endl;
            ok = false;
        }
        if (cfg.readers > 0 && stats.recordsRead.load() == 0) {
            std::cerr << "FAIL: no reader ever made progress (possible starvation/deadlock)" << std::endl;
            ok = false;
        }

        if (!ok) {
            std::cerr << "FAIL" << std::endl;
            return 1;
        }

        // persist cross-run state only on success: the final generation
        // (so the next run resumes rather than restarting at 0, which
        // would look like a spurious reversion), plus this run's counts
        // folded into the all-time cumulative totals. sharedGeneration
        // always holds "the next value to hand out", so one less than
        // that is the last value actually used (or, if nothing was ever
        // written, one less than the starting value -- i.e. unchanged).
        int64_t finalGeneration = sharedGeneration.load() - 1;
        Json::Value newState = persistCrossRunState(db, testStateColumn, priorState, finalGeneration,
                                                     stats, cfg.openTimeoutSeconds);

        std::cout << "cumulative (all runs against this database): "
                  << newState["runs"].asInt64() << " run(s), "
                  << newState["totalWritten"].asInt64() << " written, "
                  << newState["totalRead"].asInt64() << " read, "
                  << newState["totalCorruption"].asInt64() << " corrupted, "
                  << newState["totalReversion"].asInt64() << " reverted"
                  << std::endl;

        std::cout << "PASS" << std::endl;
        return 0;
    } catch (const cor::Exception &err) {
        std::cerr << "Error: " << err.what() << std::endl;
        return 1;
    }
}

} // namespace stress
