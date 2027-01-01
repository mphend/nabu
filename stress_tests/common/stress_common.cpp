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

#include <mcor/strutil.h>

#include <algorithm>
#include <cstdio>
#include <fstream>
#include <functional>
#include <iostream>
#include <random>
#include <thread>
#include <unistd.h>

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
// via pushIntegerRadix(). Fractional periods are fan-outs dividing one
// second, so a scheme with any must start its integer chain at 1 (one
// whole second), and its leaf is its finest fractional layer. When a
// column is first created, preCreateColumns() assigns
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
// Record times and write ranges fall partway through seconds (see
// RATIONALE #5 in stress_common.h), so the fractional schemes put
// records of different generations in the same second, and at times in
// the same millisecond leaf, while the integer schemes put several
// fractional moments in one leaf.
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
    {{1000}, {1, 60, 60, 24}}, // millisecond leaves under seconds, minutes and
                               // hours
    {{10, 10, 10}, {1, 100}},  // the same millisecond leaves, reached through
                               // tenths and hundredths of a second, under
                               // seconds and 100-second buckets
    {{4, 1000}, {1, 60}},      // leaves of a quarter millisecond, exactly one
                               // fraction step of the record times
};

namespace {

// Record times and range boundaries are multiples of this step: a
// quarter millisecond, so that moments land on the same millisecond leaf
// often enough to collide there
const int64_t kFractionSteps = 4000;
const int64_t kAttosPerStep = 1000000000000000000ll / kFractionSteps;
const int64_t kLastAttosecond = 1000000000000000000ll - 1;

// a random fraction of a second, a whole number of steps, in [lowStep, highStep]
int64_t pickFraction(std::mt19937 &rng, int64_t lowStep, int64_t highStep) {
    return std::uniform_int_distribution<int64_t>(lowStep, highStep)(rng) * kAttosPerStep;
}

} // end anonymous namespace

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

// Only the most recent are kept: a sparse run can have tens of thousands
// of empty reads, and the later ones, made once more data is in, are the
// ones most likely to have missed some.
void EmptyReadLog::add(EmptyRead read) {
    const size_t kKept = 1000;
    std::lock_guard<std::mutex> lock(mMutex);
    mReads.push_back(std::move(read));
    if (mReads.size() > kKept)
        mReads.pop_front();
}

std::vector<EmptyRead> EmptyReadLog::all() const {
    std::lock_guard<std::mutex> lock(mMutex);
    return std::vector<EmptyRead>(mReads.begin(), mReads.end());
}

// ---------------------------------------------------------------------
// record generation / parsing
// ---------------------------------------------------------------------

std::string formatRecordPayload(int64_t generation, int64_t position, int64_t batchSize, const BigNumber &time) {
    return "generation " + std::to_string(generation) +
           ", record " + std::to_string(position) +
           " of " + std::to_string(batchSize) +
           ", time " + std::to_string(time.integerPart()) +
           ", attoseconds " + std::to_string(time.fractionalPart());
}

RecordMeta parseRecord(const Record &r) {
    std::string s(r.mData->size(), '\0');
    for (size_t i = 0; i < r.mData->size(); i++)
        s[i] = (char) (*r.mData)[i];

    // records written before times had fractions end at the whole second,
    // and are read as having none
    RecordMeta meta;
    long long generation, position, batchSize, time, attoseconds = 0;
    int fields = sscanf(s.c_str(), "generation %lld, record %lld of %lld, time %lld, attoseconds %lld",
                        &generation, &position, &batchSize, &time, &attoseconds);
    if (fields == 4 || fields == 5) {
        meta.valid = true;
        meta.generation = generation;
        meta.position = position;
        meta.batchSize = batchSize;
        meta.time = BigNumber(time, attoseconds);
    }
    return meta;
}

Record makeRecord(const BigNumber &time, int64_t generation, int64_t position, int64_t batchSize) {
    Record r;
    std::string payload = formatRecordPayload(generation, position, batchSize, time);
    for (char c : payload)
        r.mData->push_back((unsigned char) c);
    r.setTime(time);
    return r;
}

void verifyBatch(const RecordVector &records,
                 const std::string &who,
                 const std::string &branch,
                 const ColumnName &column,
                 StressStats &stats,
                 ErrorLog &errors) {
    bool haveFirst = false;
    bool pastFirstRun = false;
    int64_t currentGeneration = 0;
    RecordMeta previousMeta;

    for (const Record &r : records) {
        RecordMeta meta = parseRecord(r);

        if (!meta.valid || meta.time != r.getTime()) {
            stats.corruptionCount++;
            if (stats.corruptionReportsPrinted++ < kMaxReportsPrinted) {
                std::string s(r.mData->size(), '\0');
                for (size_t i = 0; i < r.mData->size(); i++)
                    s[i] = (char) (*r.mData)[i];
                errors.report(who, "CORRUPTION: branch '" + branch + "', column '" + column.getLiteral() +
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
                    errors.report(who, "REVERSION: branch '" + branch + "', column '" + column.getLiteral() +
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

void checkColumnValidity(DatabaseImpPtr db,
                         const std::string &label,
                         const std::string &branch,
                         const std::vector<ColumnName> &columns,
                         int openTimeoutSeconds,
                         StressStats &stats,
                         ErrorLog &errors) {
    for (const ColumnName &column : columns) {
        AccessPtr access = db->createAccess(branch, cor::BigNumberRange::infinity(), eRead);
        if (!access->open(openTimeoutSeconds)) {
            errors.report(label, "could not open read access to verify column '" + column.getLiteral() +
                                 "' on branch '" + branch + "'");
            continue; // still check every other column
        }

        IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange::infinity());
        RecordVector records;
        iop->read(column, records);
        verifyBatch(records, label, branch, column, stats, errors);
    }
}

// ---------------------------------------------------------------------
// writer / reader thread bodies
// ---------------------------------------------------------------------

void writerThread(DatabaseImpPtr db,
                  std::vector<std::string> branches,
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
        std::uniform_int_distribution<size_t> pickBranch(0, branches.size() - 1);
        std::uniform_int_distribution<size_t> pickColumn(0, columns.size() - 1);
        std::uniform_int_distribution<int64_t> pickStart(regionMin, regionMax - batchSize);

        while (Clock::now() < deadline) {
            const std::string &branch = branches[pickBranch(rng)];
            const ColumnName &column = columns[pickColumn(rng)];
            int64_t start = pickStart(rng);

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
            //
            // Each record falls at a random fraction of its own second, and
            // the range starts and ends at random fractions outside the
            // first and last records, so that it covers only part of its
            // first and last seconds (see RATIONALE #5).
            std::vector<int64_t> fractions(batchSize);
            for (int i = 0; i < batchSize; i++)
                fractions[i] = pickFraction(rng, 0, kFractionSteps - 1);
            const BigNumber first(start, pickFraction(rng, 0, fractions.front() / kAttosPerStep));
            const int64_t finalStep = pickFraction(rng, fractions.back() / kAttosPerStep, kFractionSteps);
            const BigNumber final(start + batchSize - 1, std::min(finalStep, kLastAttosecond));
            cor::BigNumberRange range(first, final);

            AccessPtr access = db->createAccess(branch, range, eWrite);
            if (!access->open(openTimeoutSeconds)) {
                stats.openTimeouts++;
                continue;
            }

            // Every batch in the whole run, from every writer thread, gets
            // its own distinct generation number -- see RATIONALE #1 for
            // why this must be shared rather than per-thread now that
            // column choice is random rather than one-per-thread. Assigned
            // only now, AFTER this access has actually been granted (not
            // before, back when this thread merely decided to attempt a
            // write): for two writers with overlapping regions, the
            // access-table block above is what actually serializes their
            // commits, and it does so in whatever order each one's open()
            // call happens to be granted -- not in fetch_add() call order.
            // Assigning generation before open() let those two orders
            // disagree (lower generation granted access, and therefore
            // committing, SECOND), which verifyBatch() -- correctly, by
            // its own rule -- reports as a reversion, even though the
            // underlying commits were perfectly correct "last write wins"
            // behavior on a legitimate partial overlap. Assigning the
            // generation number here instead ties it to the same ordering
            // the access table already enforces, so the two can never
            // disagree.
            int64_t generation = sharedGeneration.fetch_add(1);

            // a batch must itself be in strictly increasing time order;
            // one record per consecutive second satisfies that trivially
            // while still being randomly placed overall. Every
            // record in the batch shares this iteration's generation
            // number, and self-describes its own position within it (see
            // verifyBatch()).
            RecordVector batch(batchSize);
            for (int i = 0; i < batchSize; i++)
                batch[i] = makeRecord(BigNumber(start + i, fractions[i]), generation, i + 1, batchSize);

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
                  std::vector<std::string> branches,
                  std::vector<ColumnName> columns,
                  int readSpan,
                  int readBatchSize,
                  int64_t regionMin,
                  int64_t regionMax,
                  const std::atomic<int64_t> &sharedGeneration,
                  int openTimeoutSeconds,
                  unsigned int seed,
                  Clock::time_point deadline,
                  const std::string &who,
                  StressStats &stats,
                  ErrorLog &errors) {
    try {
        std::mt19937 rng(seed);
        std::uniform_int_distribution<size_t> pickBranch(0, branches.size() - 1);
        std::uniform_int_distribution<size_t> pickColumn(0, columns.size() - 1);
        std::uniform_int_distribution<int64_t> pickStart(regionMin, regionMax - readSpan);

        while (Clock::now() < deadline) {
            const std::string &branch = branches[pickBranch(rng)];
            const ColumnName &column = columns[pickColumn(rng)];
            int64_t start = pickStart(rng);
            // starting and ending partway through a second, as writes do
            const int64_t finalStep = pickFraction(rng, 0, kFractionSteps);
            cor::BigNumberRange range(BigNumber(start, pickFraction(rng, 0, kFractionSteps - 1)),
                                      BigNumber(start + readSpan - 1, std::min(finalStep, kLastAttosecond)));

            AccessPtr access = db->createAccess(branch, range, eRead);
            if (!access->open(openTimeoutSeconds)) {
                stats.openTimeouts++;
                continue;
            }

            // Taken once the access is open: a writer takes its
            // generation only once its own access is open, so a writer
            // that overlaps this range and has a generation below this
            // one had committed and closed before this access opened --
            // its records, unless overwritten since, are there to read.
            // See countMissedReads().
            const int64_t generation = sharedGeneration.load();

            IOOperationPtr iop = access.createIOOperation(range);
            RecordVector records;
            iop->read(column, records, (size_t) readBatchSize);

            verifyBatch(records, who, branch, column, stats, errors);

            stats.recordsRead += records.size();
            if (records.empty())
                stats.emptyReads.add(EmptyRead{branch, column, range, generation});
        }
    } catch (const cor::Exception &err) {
        errors.report(who, err.what());
    } catch (const std::exception &err) {
        errors.report(who, err.what());
    }
}

// A record found now, in an empty read's range, with a generation below
// the one the read logged, was committed before the read's access opened
// (see readerThread()), and was not overwritten before the read: an
// overwrite that old would itself be below the logged generation, and a
// newer one replaces it. So the read missed it. Records from earlier runs
// have generations below this run's, and were there all along.
size_t countMissedReads(DatabaseImpPtr db, int openTimeoutSeconds, StressStats &stats, ErrorLog &errors) {
    size_t missed = 0;
    for (const EmptyRead &read : stats.emptyReads.all()) {
        AccessPtr access = db->createAccess(read.branch, read.range, eRead);
        if (!access->open(openTimeoutSeconds)) {
            errors.report("missed-reads", "could not open read access to re-read '" +
                                          read.column.getLiteral() + "' on branch '" + read.branch + "'");
            continue;
        }
        IOOperationPtr iop = access.createIOOperation(read.range);
        RecordVector records;
        iop->read(read.column, records);
        for (const Record &r : records) {
            RecordMeta meta = parseRecord(r);
            if (meta.valid && (meta.generation < read.generation)) {
                if (missed++ < kMaxReportsPrinted)
                    errors.report("missed-reads", "MISSED: branch '" + read.branch + "', column '" +
                                                  read.column.getLiteral() + "' read " + read.range.print() +
                                                  " as empty, but it holds generation " +
                                                  std::to_string(meta.generation) + " at " +
                                                  r.getTime().print() + ", below " +
                                                  std::to_string(read.generation));
                break;
            }
        }
    }
    return missed;
}

// ---------------------------------------------------------------------
// column setup and cross-run state
// ---------------------------------------------------------------------

namespace {

// writes each column's sentinel (see preCreateColumns()) on 'branch',
// with the resolver 'chooseScheme' gives it -- which takes effect only if
// this write creates the column
void writeSentinels(DatabaseImpPtr db,
                    const std::string &branch,
                    const std::vector<ColumnName> &columns,
                    int64_t regionMin,
                    int openTimeoutSeconds,
                    const std::function<AddressResolver(const ColumnName &)> &chooseScheme) {
    int64_t sentinelTime = regionMin - 1;
    cor::BigNumberRange sentinelRange(BigNumber(sentinelTime, 0), BigNumber(sentinelTime, 0));

    AccessPtr setupAccess = db->createAccess(branch, sentinelRange, eWrite);
    if (!setupAccess->open(openTimeoutSeconds))
        throw cor::Exception("could not open setup access to pre-create columns on '%s'", branch.c_str());

    for (const ColumnName &column : columns) {
        AddressResolver resolver = chooseScheme(column);

        RecordVector sentinel(1);
        sentinel[0] = makeRecord(BigNumber(sentinelTime, 0), -1, 1, 1);

        IOOperationPtr iop = setupAccess.createIOOperation(sentinelRange);
        iop->write(column, sentinel, &resolver);
        iop->commit();
    }
}

} // end anonymous namespace

const std::string kSideBranch = "stress_side";

void preCreateColumns(DatabaseImpPtr db,
                      const std::vector<ColumnName> &columns,
                      int64_t regionMin,
                      int openTimeoutSeconds,
                      unsigned int seed) {
    std::mt19937 rng(seed);
    std::uniform_int_distribution<size_t> pickScheme(0, kRadixSchemes.size() - 1);

    // only takes effect for each column's first-ever write -- see
    // kRadixSchemes's own comment above
    writeSentinels(db, mainBranchName(), columns, regionMin, openTimeoutSeconds,
                   [&](const ColumnName &) { return buildResolver(kRadixSchemes[pickScheme(rng)]); });
}

bool hasBranch(DatabaseImpPtr db, const std::string &branch) {
    std::set<std::string> branches;
    db->getBranches(branches);
    return branches.count(branch) != 0;
}

// The branch is made from main, so at first it shares main's columns, and
// their schemes. Each column whose scheme on the branch is still main's is
// deleted from the branch and created again, by its sentinel, under a
// scheme chosen at random from the rest; one already different (from an
// earlier run) is kept, so the branch's data carries over between runs
// as main's does. Schemes are compared by AddressResolver::print().
void prepareSideBranch(DatabaseImpPtr db,
                       const std::vector<ColumnName> &columns,
                       int64_t regionMin,
                       int openTimeoutSeconds,
                       unsigned int seed) {
    ColumnMap mainColumns;
    {
        LabelPtr main = db->openLabel(mainBranchName(), eRead, openTimeoutSeconds);
        if (!main)
            throw cor::Exception("could not open main to read its columns");
        main->getColumns(mainColumns);
    }

    db->createOrReturnBranch(kSideBranch, mainBranchName());

    std::vector<ColumnName> toCreate;
    {
        LabelPtr side = db->openLabel(kSideBranch, eWrite, openTimeoutSeconds);
        if (!side)
            throw cor::Exception("could not open '%s' for write", kSideBranch.c_str());
        ColumnMap sideColumns;
        side->getColumns(sideColumns);

        for (const ColumnName &column : columns) {
            ColumnMap::const_iterator m = mainColumns.find(column);
            if (m == mainColumns.end())
                throw cor::Exception("column '%s' is not on main (call preCreateColumns() first)",
                                     column.getLiteral().c_str());
            ColumnMap::const_iterator s = sideColumns.find(column);
            if ((s != sideColumns.end()) && (s->second.print() != m->second.print()))
                continue;
            if (s != sideColumns.end())
                side->deleteColumn(column);
            toCreate.push_back(column);
        }
    }

    std::mt19937 rng(seed);
    writeSentinels(db, kSideBranch, toCreate, regionMin, openTimeoutSeconds, [&](const ColumnName &column) {
        const std::string mainScheme = mainColumns.at(column).print();
        std::vector<AddressResolver> others;
        for (const RadixScheme &scheme : kRadixSchemes) {
            AddressResolver resolver = buildResolver(scheme);
            if (resolver.print() != mainScheme)
                others.push_back(resolver);
        }
        std::uniform_int_distribution<size_t> pick(0, others.size() - 1);
        AddressResolver chosen = others[pick(rng)];
        std::cout << kSideBranch << ": column '" << column.getLiteral() << "' created with " << chosen.print()
                  << " (main has " << mainScheme << ")" << std::endl;
        return chosen;
    });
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

namespace {

void writeCrossRunState(DatabaseImpPtr db,
                        const ColumnName &testStateColumn,
                        const Json::Value &newState,
                        int openTimeoutSeconds) {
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
}

}

void reserveGenerations(DatabaseImpPtr db,
                        const ColumnName &testStateColumn,
                        const CrossRunState &prior,
                        int openTimeoutSeconds) {
    Json::Value newState;
    newState["lastGeneration"] = (Json::Int64) (prior.startingGeneration + kGenerationReservation - 1);
    newState["totalWritten"] = (Json::Int64) prior.priorTotalWritten;
    newState["totalRead"] = (Json::Int64) prior.priorTotalRead;
    newState["totalCorruption"] = (Json::Int64) prior.priorTotalCorruption;
    newState["totalReversion"] = (Json::Int64) prior.priorTotalReversion;
    newState["runs"] = (Json::Int64) prior.priorRuns;
    writeCrossRunState(db, testStateColumn, newState, openTimeoutSeconds);
}

// A run that used more than its reservation has generation numbers that
// the next run, had this one failed, would have reused; that is an error
// in the test itself, so it throws rather than recording the state.
Json::Value persistCrossRunState(DatabaseImpPtr db,
                                 const ColumnName &testStateColumn,
                                 const CrossRunState &prior,
                                 int64_t finalGeneration,
                                 const StressStats &stats,
                                 int openTimeoutSeconds) {
    if (finalGeneration >= prior.startingGeneration + kGenerationReservation)
        throw cor::Exception("persistCrossRunState() -- generation %lld is past this run's reservation",
                             (long long) finalGeneration);

    Json::Value newState;
    newState["lastGeneration"] = (Json::Int64) finalGeneration;
    newState["totalWritten"] = (Json::Int64) (prior.priorTotalWritten + (int64_t) stats.recordsWritten.load());
    newState["totalRead"] = (Json::Int64) (prior.priorTotalRead + (int64_t) stats.recordsRead.load());
    newState["totalCorruption"] =
        (Json::Int64) (prior.priorTotalCorruption + (int64_t) stats.corruptionCount.load());
    newState["totalReversion"] =
        (Json::Int64) (prior.priorTotalReversion + (int64_t) stats.reversionCount.load());
    newState["runs"] = (Json::Int64) (prior.priorRuns + 1);
    writeCrossRunState(db, testStateColumn, newState, openTimeoutSeconds);
    return newState;
}

// ---------------------------------------------------------------------
// filesystem-level database comparison
// ---------------------------------------------------------------------

namespace fs = std::filesystem;

std::set<std::string> collectRelativePaths(const std::string &root) {
    std::set<std::string> paths;
    for (auto it = fs::recursive_directory_iterator(root, fs::directory_options::skip_permission_denied);
        it != fs::recursive_directory_iterator(); ++it) {
        if (fs::is_directory(it->symlink_status()))
            continue;
        paths.insert(fs::relative(it->path(), root).generic_string());
    }
    return paths;
}

namespace {

// Whatever a prior run left unused, even one that was killed, is in the
// garbage intents that initialize() queued: once the collector has dealt
// with them, cleanOrphans() -- here only a check -- must find nothing.
void checkStartupOrphans(DatabaseImpPtr db, const std::string &label) {
    db->getGarbage().emptyAll();
    AsyncStatus orphanStats = db->cleanOrphans(std::cout);
    if (orphanStats.count() != 0)
        throw cor::Exception("%s: %zu orphan(s) found at startup", label.c_str(), orphanStats.count());
}


std::vector<unsigned char> readFileBytes(const fs::path &path) {
    std::ifstream file(path, std::ios::binary);
    if (!file)
        throw cor::Exception("could not open '%s' for reading", path.string().c_str());
    return std::vector<unsigned char>(std::istreambuf_iterator<char>(file), std::istreambuf_iterator<char>());
}

} // end anonymous namespace

bool filesAreIdentical(const std::string &rootA, const std::string &rootB, const std::string &relativePath) {
    fs::path pathA = fs::path(rootA) / relativePath;
    fs::path pathB = fs::path(rootB) / relativePath;

    bool aIsSymlink = fs::is_symlink(fs::symlink_status(pathA));
    bool bIsSymlink = fs::is_symlink(fs::symlink_status(pathB));
    if (aIsSymlink != bIsSymlink)
        return false;

    if (aIsSymlink)
        return fs::read_symlink(pathA) == fs::read_symlink(pathB);

    return readFileBytes(pathA) == readFileBytes(pathB);
}

bool databasesAreIdentical(const std::string &rootA, const std::string &rootB,
                           const std::string &labelA, const std::string &labelB,
                           ErrorLog &errors) {
    std::set<std::string> filesA = collectRelativePaths(rootA);
    std::set<std::string> filesB = collectRelativePaths(rootB);

    bool identical = true;

    for (const std::string &path : filesA) {
        if (filesB.find(path) == filesB.end()) {
            errors.report(labelA + " vs " + labelB, "'" + path + "' exists in " + labelA + " but not " + labelB);
            identical = false;
        }
    }
    for (const std::string &path : filesB) {
        if (filesA.find(path) == filesA.end()) {
            errors.report(labelA + " vs " + labelB, "'" + path + "' exists in " + labelB + " but not " + labelA);
            identical = false;
        }
    }

    for (const std::string &path : filesA) {
        if (filesB.find(path) == filesB.end())
            continue; // already reported above as missing from B

        if (!filesAreIdentical(rootA, rootB, path)) {
            errors.report(labelA + " vs " + labelB, "'" + path + "' differs between " + labelA + " and " + labelB);
            identical = false;
        }
    }

    return identical;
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
        checkStartupOrphans(db, "database");

        std::vector<ColumnName> columns;
        for (int i = 0; i < cfg.writers; i++)
            columns.push_back(ColumnName("stress_col_" + std::to_string(i)));

        ColumnName testStateColumn("test_state");
        CrossRunState priorState = loadCrossRunState(db, testStateColumn, cfg.openTimeoutSeconds);
        reserveGenerations(db, testStateColumn, priorState, cfg.openTimeoutSeconds);

        // offset past every seed handed to a writer/reader thread below
        // (cfg.seed + 0..writers+readers-1), so scheme selection draws
        // from its own independent stream
        preCreateColumns(db, columns, cfg.regionMin, cfg.openTimeoutSeconds,
                         cfg.seed + (unsigned int) (cfg.writers + cfg.readers));
        prepareSideBranch(db, columns, cfg.regionMin, cfg.openTimeoutSeconds,
                          cfg.seed + (unsigned int) (cfg.writers + cfg.readers + 1));
        const std::vector<std::string> branches = {mainBranchName(), kSideBranch};

        // one counter shared by every writer thread -- see RATIONALE #1
        // in stress_common.h for why a per-thread counter no longer works
        // now that writers choose a column at random each iteration
        std::atomic<int64_t> sharedGeneration(priorState.startingGeneration);

        Clock::time_point deadline = Clock::now() + std::chrono::seconds(cfg.durationSeconds);

        // start garbage collection
        db->getGarbage().start();

        // ---- spawn workers
        std::vector<std::thread> workers;
        for (int i = 0; i < cfg.writers; i++) {
            workers.emplace_back(writerThread, db, branches, columns, cfg.batchSize, cfg.regionMin,
                                 cfg.regionMax, std::ref(sharedGeneration),
                                 cfg.openTimeoutSeconds, cfg.seed + (unsigned int) i, deadline,
                                 "writer" + std::to_string(i), std::ref(stats), std::ref(errors));
        }
        for (int i = 0; i < cfg.readers; i++) {
            workers.emplace_back(readerThread, db, branches, columns, cfg.readSpan, cfg.readBatchSize,
                                 cfg.regionMin, cfg.regionMax, std::cref(sharedGeneration), cfg.openTimeoutSeconds,
                                 cfg.seed + (unsigned int) (cfg.writers + i), deadline,
                                 "reader" + std::to_string(i), std::ref(stats), std::ref(errors));
        }

        for (std::thread &t : workers)
            t.join();

        std::cout << "\nworkers finished: wrote " << stats.recordsWritten.load()
                  << " records, read " << stats.recordsRead.load() << " records"
                  << " (" << stats.openTimeouts.load() << " access-open timeouts under contention)"
                  << std::endl;

        // every column on both branches, read whole
        for (const std::string &branch : branches)
            checkColumnValidity(db, "final", branch, columns, cfg.openTimeoutSeconds, stats, errors);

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
        // every read coming back empty is a failure only if some read
        // missed data that was there -- a wide region written sparsely
        // can leave every read's range empty
        if (cfg.readers > 0 && stats.recordsRead.load() == 0) {
            const size_t missed = countMissedReads(db, cfg.openTimeoutSeconds, stats, errors);
            if (missed != 0) {
                std::cerr << "FAIL: no reader ever made progress, and " << missed
                          << " read(s) missed data that was there" << std::endl;
                ok = false;
            } else {
                std::cout << "no read found data, but none missed any: " << stats.emptyReads.all().size()
                          << " empty read(s) checked" << std::endl;
            }
        }

        if (!ok) {
            std::cerr << "FAIL" << std::endl;
            return 1;
        }

        // on success, replace the reservation made at the start with the
        // final generation, and fold this run's counts into the all-time
        // cumulative totals (a failed run leaves the reservation, so the
        // next run still starts past every generation this one could have
        // used -- see RATIONALE #3). sharedGeneration
        // always holds "the next value to hand out", so one less than
        // that is the last value actually used (or, if nothing was ever
        // written, one less than the starting value -- i.e. unchanged).
        int64_t finalGeneration = sharedGeneration.load() - 1;
        Json::Value newState = persistCrossRunState(db, testStateColumn, priorState, finalGeneration,
                                                     stats, cfg.openTimeoutSeconds);

        // that commit just superseded test_state's own previous version,
        // queuing the old nodes as garbage (see MetaDataTableImp::
        // rootCommit()) -- but the collector's background thread was
        // already stop()'d above, and cor::Thread cannot be meaningfully
        // restarted once stopped (stop() latches mStopNow permanently, so
        // a later start() would spin up a thread whose run loop exits
        // immediately). emptyAll() runs the drain directly on this thread
        // instead, with no dependency on the background thread at all.
        db->getGarbage().emptyAll();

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

// ---------------------------------------------------------------------
// BranchTagSyncStress
// ---------------------------------------------------------------------

namespace {

// Creates and deletes randomly-chosen branches and tags on 'original',
// entirely independent of the read/write traffic on main. Branches are
// always forked from main (via createBranch(), so they start with real,
// inherited data by copy-on-write -- never empty); tags are taken of
// either main's or a pool branch's current head. Every one of these
// calls is already safe to race against another churn thread doing the
// same thing, or against a sync thread's concurrent push()/pull(): a
// name that no longer exists, or an origin branch that has disappeared,
// is handled by nabu itself with an early, silent no-op (see
// DatabaseImp::createBranch()/createTagOfBranchHead()'s own checks) --
// not an exception. Only a genuinely unexpected cor::Exception is
// reported here.
void churnThread(DatabaseImpPtr original,
                 std::vector<std::string> branchPool,
                 std::vector<std::string> tagPool,
                 unsigned int seed,
                 Clock::time_point deadline,
                 const std::string &who,
                 std::atomic<size_t> &churnOps,
                 ErrorLog &errors) {
    try {
        std::mt19937 rng(seed);
        std::uniform_int_distribution<int> pickAction(0, 3);
        std::uniform_int_distribution<size_t> pickBranch(0, branchPool.size() - 1);
        std::uniform_int_distribution<size_t> pickTag(0, tagPool.size() - 1);
        std::uniform_int_distribution<int> pickTagOrigin(0, 1);

        while (Clock::now() < deadline) {
            try {
                switch (pickAction(rng)) {
                case 0:
                    original->createOrReturnBranch(branchPool[pickBranch(rng)], mainBranchName());
                    break;
                case 1:
                    original->deleteBranch(branchPool[pickBranch(rng)]);
                    break;
                case 2: {
                    const std::string &branch =
                        pickTagOrigin(rng) ? std::string(mainBranchName()) : branchPool[pickBranch(rng)];
                    original->createTagOfBranchHead(tagPool[pickTag(rng)], branch, false);
                    break;
                }
                case 3:
                    original->deleteTag(tagPool[pickTag(rng)]);
                    break;
                }
                churnOps++;
            } catch (const cor::Exception &err) {
                errors.report(who, err.what());
            }
        }
    } catch (const std::exception &err) {
        errors.report(who, err.what());
    }
}

// Continually replicates 'original' into 'copy', alternating which nabu
// entry point does the replicating: push() (called on original, the
// direction a source normally initiates from) and pull() (called on
// copy, the direction a destination normally initiates from) -- both
// move data the same direction, original -> copy. copy is never written
// to any other way, so there's no reason to ever pull the other
// direction here; alternating just exercises both call paths against the
// same live contention (concurrent reads/writes and branch/tag churn on
// original) rather than only one of them.
void syncThread(DatabaseImpPtr original,
               DatabaseImpPtr copy,
               unsigned int seed,
               Clock::time_point deadline,
               const std::string &who,
               std::atomic<size_t> &syncOps,
               ErrorLog &errors) {
    std::mt19937 rng(seed);
    std::uniform_int_distribution<int> jitterMs(0, 100);

    bool usePush = true;
    while (Clock::now() < deadline) {
        try {
            if (usePush)
                original->pushAll(copy, true);
            else
                copy->pullAll(original, true);
            syncOps++;
        } catch (const cor::Exception &err) {
            errors.report(who, err.what());
        }
        usePush = !usePush;
        std::this_thread::sleep_for(std::chrono::milliseconds(jitterMs(rng)));
    }
}

// runs garbage collection to completion on 'db' (already started
// continually -- see BranchTagSyncStress::run()) and confirms it, then
// stops the background thread
void verifyGarbageCollected(DatabaseImpPtr db, const std::string &label) {
    db->getGarbage().waitUntilEmpty();
    if (!db->getGarbage().isEmpty())
        throw cor::Exception("%s: garbage collection did not complete", label.c_str());
    db->getGarbage().stop();
    std::cout << label << ": garbage collection verified complete" << std::endl;
}

} // end anonymous namespace

BranchTagSyncStress::BranchTagSyncStress(BranchTagSyncConfig config) : mConfig(std::move(config)) {
}

int BranchTagSyncStress::run() {
    const BranchTagSyncConfig &cfg = mConfig;

    std::cout << "branch_tag_sync_stress: root=" << cfg.root
              << " copies=" << cfg.copies
              << " churn-threads=" << cfg.churnThreads
              << " writers=" << cfg.writers
              << " readers=" << cfg.readers
              << " duration=" << cfg.durationSeconds << "s"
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
        // 'original'/'copyN' are each one new directory level below
        // cfg.root; tryCreateNew()/clone() only create that one level,
        // so cfg.root itself must already exist
        fs::create_directories(cfg.root);

        std::string originalRoot = cfg.root + "/original";
        DatabaseImpPtr original(new DatabaseImp(originalRoot));
        if (!original->exists()) {
            std::vector<unsigned int> periods = {60, 60, 24};
            original->tryCreateNew(AddressResolver::singleDimension(periods));
            std::cout << "created new original database at " << originalRoot << std::endl;
        } else {
            std::cout << "opening existing original database at " << originalRoot << std::endl;
        }
        original->initialize();
        checkStartupOrphans(original, "original");

        std::vector<DatabaseImpPtr> copies;
        std::vector<std::string> copyRoots;
        for (int i = 0; i < cfg.copies; i++) {
            std::string copyRoot = cfg.root + "/copy" + std::to_string(i + 1);
            DatabaseImpPtr copy(new DatabaseImp(copyRoot));
            if (!copy->exists()) {
                // clone() creates a brand-new, empty database compatible
                // with 'original' (same fingerprint and radix scheme) --
                // required by push()/pull(), which refuse to sync
                // unrelated databases. It transfers no branches or data;
                // the sync threads below do that.
                copy->clone(original);
                std::cout << "cloned new copy database at " << copyRoot << std::endl;
            } else {
                std::cout << "opening existing copy database at " << copyRoot << std::endl;
            }
            copy->initialize();
            checkStartupOrphans(copy, "copy" + std::to_string(i + 1));
            copies.push_back(copy);
            copyRoots.push_back(copyRoot);
        }

        // garbage collection runs continually, for the whole run, on
        // every database -- this is nabu's intended usage, not a
        // discrete step run after the fact
        original->getGarbage().start();
        for (DatabaseImpPtr &copy : copies)
            copy->getGarbage().start();

        std::vector<ColumnName> columns;
        for (int i = 0; i < cfg.writers; i++)
            columns.push_back(ColumnName("stress_col_" + std::to_string(i)));
        ColumnName testStateColumn("test_state");

        // ---- baseline data-validity check, before this run's own traffic
        // touches anything: the exact same per-column corruption/
        // reversion check run again at the end (see checkDatabase() below).
        // Whatever it finds here was already present in the (possibly
        // multi-run, accumulated) history of each database, so it cannot
        // have been caused by this run -- useful for telling "pre-existing"
        // apart from "introduced by this run" when narrowing down a
        // violation. Labeled distinctly from the post-run check so the two
        // passes are never confused for each other in the log. Reports via
        // 'stats'/'errors' and never stops the test; does not touch orphans/
        // missing-file checks, which run independently below either way.
        // The side branch (RATIONALE #4 in stress_common.h) exists only
        // from a database's first run on, so the baseline checks it only
        // where it is already there.
        const std::vector<std::string> branches = {mainBranchName(), kSideBranch};
        auto baseline = [&](DatabaseImpPtr db, const std::string &label) {
            printf("Baseline data-validity check on %s\n", db->getDescriptiveLiteral().c_str());
            for (const std::string &branch : branches) {
                if (hasBranch(db, branch))
                    checkColumnValidity(db, label, branch, columns, cfg.openTimeoutSeconds, stats, errors);
            }
        };
        baseline(original, "original-baseline");
        for (int i = 0; i < (int) copies.size(); i++)
            baseline(copies[i], "copy" + std::to_string(i + 1) + "-baseline");

        CrossRunState priorState = loadCrossRunState(original, testStateColumn, cfg.openTimeoutSeconds);
        reserveGenerations(original, testStateColumn, priorState, cfg.openTimeoutSeconds);

        // offset past every seed handed to a writer/reader thread below,
        // same convention as ConcurrentRWStress::run()
        preCreateColumns(original, columns, cfg.regionMin, cfg.openTimeoutSeconds,
                         cfg.seed + (unsigned int) (cfg.writers + cfg.readers));
        prepareSideBranch(original, columns, cfg.regionMin, cfg.openTimeoutSeconds,
                          cfg.seed + (unsigned int) (cfg.writers + cfg.readers + 1));

        std::atomic<int64_t> sharedGeneration(priorState.startingGeneration);

        // Random rather than sequentially-numbered names: a fixed,
        // deterministic pool ("churn_branch_0", "churn_branch_1", ...) means
        // every run of this stress test contends over the exact same names
        // as every other run, so a race where a name is recreated before the
        // previous deletion's files/resources are fully torn down -- whether
        // that previous deletion was earlier in this same run or still
        // draining from a prior process's run against this same database --
        // is indistinguishable from one run to the next. Fresh random names
        // each run isolate that race to strictly within-run reuse.
        std::vector<std::string> branchPool, tagPool;
        for (int i = 0; i < cfg.branchPoolSize; i++)
            branchPool.push_back("churn_branch_" + cor::randomString(6));
        for (int i = 0; i < cfg.tagPoolSize; i++)
            tagPool.push_back("churn_tag_" + cor::randomString(6));

        Clock::time_point deadline = Clock::now() + std::chrono::seconds(cfg.durationSeconds);

        // ---- spawn workers
        std::atomic<size_t> churnOps{0};
        std::atomic<size_t> syncOps{0};
        std::vector<std::thread> workers;

        for (int i = 0; i < cfg.writers; i++) {
            workers.emplace_back(writerThread, original, branches, columns, cfg.batchSize, cfg.regionMin,
                                 cfg.regionMax, std::ref(sharedGeneration), cfg.openTimeoutSeconds,
                                 cfg.seed + (unsigned int) i,
                                 deadline, "writer" + std::to_string(i), std::ref(stats), std::ref(errors));
        }
        for (int i = 0; i < cfg.readers; i++) {
            workers.emplace_back(readerThread, original, branches, columns, cfg.readSpan, cfg.readBatchSize,
                                 cfg.regionMin, cfg.regionMax, std::cref(sharedGeneration), cfg.openTimeoutSeconds,
                                 cfg.seed + (unsigned int) (cfg.writers + i), deadline,
                                 "reader" + std::to_string(i), std::ref(stats), std::ref(errors));
        }
        for (int i = 0; i < cfg.churnThreads; i++) {
            workers.emplace_back(churnThread, original, branchPool, tagPool,
                                 cfg.seed + (unsigned int) (cfg.writers + cfg.readers + 1 + i), deadline,
                                 "churn" + std::to_string(i), std::ref(churnOps), std::ref(errors));
        }
        for (int i = 0; i < (int) copies.size(); i++) {
            workers.emplace_back(syncThread, original, copies[i],
                                 cfg.seed + (unsigned int) (cfg.writers + cfg.readers + cfg.churnThreads + 1 + i),
                                 deadline, "sync" + std::to_string(i + 1), std::ref(syncOps), std::ref(errors));
        }

        for (std::thread &t : workers)
            t.join();

        std::cout << "\nworkers finished: wrote " << stats.recordsWritten.load()
                  << " records, read " << stats.recordsRead.load() << " records, "
                  << churnOps.load() << " churn op(s), " << syncOps.load() << " sync op(s)"
                  << std::endl;

        // ---- final convergence: one more push to every copy, now that
        // nothing else is running, to close whatever small lag the last
        // background sync iteration left open
        std::cout << "performing final convergence sync to every copy..." << std::endl;
        for (DatabaseImpPtr &copy : copies)
            original->pushAll(copy, true);

        // ---- garbage collection must be verified complete on every
        // database before comparing
        verifyGarbageCollected(original, "original");
        for (int i = 0; i < (int) copies.size(); i++)
            verifyGarbageCollected(copies[i], "copy" + std::to_string(i + 1));

        // ---- per-database integrity checks: orphans, missing files, and
        // painter's-algorithm violations against main's columns, on
        // every one of the six databases
        bool ok = true;
        auto checkDatabase = [&](DatabaseImpPtr db, const std::string &label) {
            AsyncStatus orphanStats = db->cleanOrphans(std::cout);
            AsyncStatus missingStats = db->countMissing(std::cout);
            if (orphanStats.count() != 0) {
                std::cerr << "FAIL: " << label << " has " << orphanStats.count() << " orphan(s)" << std::endl;
                ok = false;
            }
            if (missingStats.count() != 0) {
                std::cerr << "FAIL: " << label << " has " << missingStats.count() << " missing file(s)"
                          << std::endl;
                ok = false;
            }

            // same data-validity check as the pre-run baseline above, run
            // again now that the run is over -- any violation reported
            // under this (non-"-baseline") label was either introduced
            // during this run, or was already present and never got
            // cleaned up; comparing against the baseline pass's own
            // findings tells the two apart
            // (the final sync has copied the side branch everywhere)
            for (const std::string &branch : branches)
                checkColumnValidity(db, label, branch, columns, cfg.openTimeoutSeconds, stats, errors);
        };
        printf("Final correctness check on %s\n", original->getDescriptiveLiteral().c_str());
        checkDatabase(original, "original");
        for (int i = 0; i < (int) copies.size(); i++) {
            printf("Final correctness check on %s\n", copies[i]->getDescriptiveLiteral().c_str());
            checkDatabase(copies[i], "copy" + std::to_string(i + 1));
        }

        if (stats.corruptionCount.load() != 0) {
            std::cerr << "FAIL: " << stats.corruptionCount.load() << " corrupted record(s) detected" << std::endl;
            ok = false;
        }
        if (stats.reversionCount.load() != 0) {
            std::cerr << "FAIL: " << stats.reversionCount.load()
                      << " painter's-algorithm violation(s) detected" << std::endl;
            ok = false;
        }

        // ---- file-level comparison: original vs each copy must be
        // byte-for-byte identical -- external validation, independent of
        // every nabu API exercised above
        for (int i = 0; i < (int) copyRoots.size(); i++) {
            std::string label = "copy" + std::to_string(i + 1);
            if (databasesAreIdentical(originalRoot, copyRoots[i], "original", label, errors)) {
                std::cout << "original and " << label << " are file-identical" << std::endl;
            } else {
                std::cerr << "FAIL: original and " << label << " are not file-identical" << std::endl;
                ok = false;
            }
        }

        if (errors.size() != 0) {
            std::cerr << errors.size() << " thread(s) reported an error (see above)" << std::endl;
            ok = false;
        }

        if (!ok) {
            std::cerr << "FAIL" << std::endl;
            return 1;
        }

        int64_t finalGeneration = sharedGeneration.load() - 1;
        Json::Value newState = persistCrossRunState(original, testStateColumn, priorState, finalGeneration,
                                                     stats, cfg.openTimeoutSeconds);

        // same reason as ConcurrentRWStress::run(): that commit superseded
        // test_state's own previous version on 'original', queuing the old
        // nodes as garbage after verifyGarbageCollected() already stopped
        // the collector's background thread above -- use emptyAll() rather
        // than emptyAllInteractive(), since cor::Thread cannot be
        // meaningfully restarted once stopped (see ConcurrentRWStress::
        // run()'s matching comment)
        original->getGarbage().emptyAll();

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
