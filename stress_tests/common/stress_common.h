//
// stress_common.h : shared data policy for nabu stress tests.
//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// ===========================================================================
// RATIONALE
// ===========================================================================
//
// Every stress test that pits concurrent readers against concurrent writers
// on a live nabu database needs an answer to the same question: given a
// batch of records read back, how do we tell correct behavior from a bug,
// without the reader and writer threads coordinating directly with each
// other? This module is that answer, factored out so new stress tests can
// build on it rather than re-deriving it. Three ideas make it work:
//
// 1) Generation numbers, and the "painter's algorithm"
//
//    Each iteration, a writer thread picks BOTH a random column and a
//    random, contiguous strip of the simulation range, and writes one
//    batch of batchSize records there. Columns are *not* assigned one per
//    thread: any writer may land on any column, which is deliberate --
//    it lets two concurrently-running writers touch data that may fall in
//    the same underlying data file (one rendering the beginning of the
//    file, another the end, without their regions overlapping), which
//    Access-level locking does not prevent (that locking is scoped to time
//    ranges, not columns -- see writerThread()'s own comment) and which is
//    exactly the scenario most likely to expose a file read-modify-write
//    bug.
//
//    Each batch is stamped with a "generation": a single counter SHARED
//    by every writer thread for the whole run (not one counter per
//    thread -- since any thread can touch any column, two different
//    threads' independently-numbered "generation 0" would not be
//    comparable, and the check below would be meaningless). Think of each
//    generation as one coat of paint applied to a canvas (one column's
//    time range): a later (higher) generation may paint over an earlier
//    one at any time, including only partially -- that is an ordinary,
//    expected overwrite (old version -> garbage, new version replaces it).
//    The shared counter only needs to hand out a distinct number per
//    batch; it does not need to match real-time commit order (two writes
//    to disjoint regions are not ordered by Access locking at all, and
//    don't need to be for this check -- see verifyBatch()'s own comment).
//
//    What should NEVER happen is older paint reappearing in the MIDDLE of a
//    newer coat -- that is exactly a "partial file" or "reversion" bug:
//    some mechanism (a race, a half-applied commit, a stale cache entry)
//    let stale data leak back into territory a newer write already claimed.
//    verifyBatch() checks for precisely this: scanning a read's records in
//    time order, an older generation may only legitimately follow a newer
//    one once the newer one's own run has reached ITS OWN declared last
//    position -- proof that its strip ended naturally rather than being
//    interrupted. See verifyBatch()'s own comment for the exact rule,
//    including why the very first run observed in a read is exempted (a
//    random read window can start mid-strip, which looks like an
//    "incomplete" run for reasons that have nothing to do with a bug).
//
// 2) Self-describing records
//
//    Each record's payload spells out its own provenance in a short,
//    human-readable string: "generation 4, record 7 of 61, time -123,
//    attoseconds 250000000000000". Records written before times had
//    fractions lack the attoseconds, and are read as whole seconds.
//    Deliberately, the batch size (61 above) is embedded in the record
//    itself rather than assumed from the CURRENT run's --batch-size flag.
//    That is what lets data written by one run (with one batch size) be
//    correctly verified by a later run using a different one -- the
//    verification logic never needs to agree with the writer on anything
//    it wasn't told directly by the data.
//
// 3) Cross-run state, stashed in its own column
//
//    A generation counter that reset to 0 at the start of every run would
//    make verifyBatch() see every run after the first as "older data
//    reverting" -- a false positive, not a real bug, since run 2's fresh
//    generation 0 would look older than run 1's already-written, much
//    higher generation numbers at every position they overlap. So a
//    dedicated "test_state" column holds one record (its JSON payload, not
//    the painter's-algorithm string format above) recording the single
//    last generation number used, database-wide, by any writer in any
//    prior run. A fresh run seeds the shared counter from there (one past
//    the last value), making generations monotonic across the whole
//    lifetime of the database, not just within one process's run.
//
//    The same record also folds this run's counts into all-time cumulative
//    totals (records written, read, corrupted, reverted, and a run count),
//    so repeated invocations against the same database accumulate like one
//    long-running test rather than being judged solely on their own short
//    slice. The totals are only folded in after a run is judged successful
//    -- see persistCrossRunState(). The generation high-water mark cannot
//    wait for that: a run that fails, or is killed, would leave it behind,
//    and the next run would reuse its generation numbers, so that correct
//    overwrites look like reversions. So each run first reserves a block
//    of generations (reserveGenerations()), before writing anything.
//
// 4) A side branch with the same columns under different radix schemes
//
//    Alongside main, a permanent branch (kSideBranch) holds columns of the
//    same names as main's, each created on the branch with a radix scheme
//    different from main's for that name. Writers and readers pick main or
//    the side branch at random each iteration, so the collector, sync and
//    the final checks all meet one column name laid out two different ways
//    in two labels at once. See prepareSideBranch().
//
// 5) Times partway through a second
//
//    Each record falls at a random fraction of its second, in steps of a
//    quarter millisecond, and each write or read range starts and ends at
//    a random fraction too. A write therefore replaces part of the seconds
//    at its ends and keeps the rest, which leaves records of two
//    generations in one second, and sometimes in one millisecond leaf of
//    a column with fractional layers.
//
// ===========================================================================
// WHAT THIS MODULE DOES NOT COVER
// ===========================================================================
//
// Orchestration that's specific to one stress test's own design -- how many
// threads to run, for how long, which post-run checks (e.g.
// cleanOrphans()/countMissing()) decide pass/fail, CLI parsing -- is
// deliberately left to each test's own main(). This module only owns the
// *data policy*: how records are generated, how a read is verified, how
// writer/reader threads use the database per iteration, and how state
// survives between runs. Reuse it unless a new stress test has a specific,
// stated reason to use a different data policy.
//

#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <mutex>
#include <set>
#include <string>
#include <vector>

#include <mcor/big_number_range.h>

#include <nabu/access.h>
#include <nabu/database_imp.h>
#include <nabu/io_op.h>
#include <nabu/record.h>

namespace stress {

using Clock = std::chrono::steady_clock;

// ---------------------------------------------------------------------
// error reporting
// ---------------------------------------------------------------------

// thread-safe collection of error strings reported by worker threads
// during one stress run. Each stress test owns its own instance (rather
// than this module keeping global state), so independent stress programs
// -- or independent runs within one process, if that's ever useful --
// don't share state by accident.
class ErrorLog {
public:
    // records 'what' (prefixed with 'who') and also prints it to stderr
    // immediately, so a human watching a long run sees problems as they
    // happen rather than only in a final summary
    void report(const std::string &who, const std::string &what);

    size_t size() const;
    std::vector<std::string> all() const;

private:
    mutable std::mutex mMutex;
    std::vector<std::string> mErrors;
};

// ---------------------------------------------------------------------
// counters a stress test reports in its own final pass/fail summary
// ---------------------------------------------------------------------

// a read that came back empty: what it read, and the writers' generation
// counter once its access was open -- see readerThread()
struct EmptyRead {
    std::string branch;
    nabu::ColumnName column;
    cor::BigNumberRange range;
    int64_t generation;
};

// the most recent empty reads, up to a limit
class EmptyReadLog {
public:
    void add(EmptyRead read);
    std::vector<EmptyRead> all() const;

private:
    mutable std::mutex mMutex;
    std::deque<EmptyRead> mReads;
};

struct StressStats {
    std::atomic<size_t> recordsWritten{0};
    std::atomic<size_t> recordsRead{0};
    std::atomic<size_t> corruptionCount{0};
    std::atomic<size_t> reversionCount{0};
    std::atomic<size_t> openTimeouts{0};

    // how many CORRUPTION/REVERSION reports verifyBatch() has already
    // printed via the ErrorLog, each capped independently at
    // kMaxReportsPrinted so a systemic bug doesn't flood the terminal
    std::atomic<size_t> corruptionReportsPrinted{0};
    std::atomic<size_t> reversionReportsPrinted{0};

    EmptyReadLog emptyReads;
};

extern const size_t kMaxReportsPrinted;

// the side branch of RATIONALE #4
extern const std::string kSideBranch;

// ---------------------------------------------------------------------
// record generation / parsing -- see RATIONALE #2 above
// ---------------------------------------------------------------------

struct RecordMeta {
    bool valid = false;
    int64_t generation = 0;
    int64_t position = 0;
    int64_t batchSize = 0;
    BigNumber time;
};

std::string formatRecordPayload(int64_t generation, int64_t position, int64_t batchSize, const BigNumber &time);
RecordMeta parseRecord(const nabu::Record &r);
nabu::Record makeRecord(const BigNumber &time, int64_t generation, int64_t position, int64_t batchSize);

// Scans one read's worth of records (already in ascending time order, as
// returned by a forward read()) for self-consistency and generation-
// ordering ("painter's algorithm") violations -- see RATIONALE #1 above
// for the policy and this function's definition for the exact rule.
// Reports and counts violations via 'errors'/'stats'; does not throw.
void verifyBatch(const nabu::RecordVector &records,
                 const std::string &who,
                 const std::string &branch,
                 const nabu::ColumnName &column,
                 StressStats &stats,
                 ErrorLog &errors);

// Opens a read access to 'branch' over the full simulated time range and
// runs verifyBatch() against every column in 'columns', on 'db'. Meant to be
// run twice against the same database -- once before a run's own traffic
// starts, once after it ends -- so that a violation already present in
// the baseline pass cannot have been caused by the run in between. An
// access that fails to open is reported (via 'errors') and that one
// column is skipped; nothing here throws or returns early on a violation,
// so every column on every database is still checked regardless of what
// an earlier one found.
void checkColumnValidity(nabu::DatabaseImpPtr db,
                         const std::string &label,
                         const std::string &branch,
                         const std::vector<nabu::ColumnName> &columns,
                         int openTimeoutSeconds,
                         StressStats &stats,
                         ErrorLog &errors);

// ---------------------------------------------------------------------
// writer / reader thread bodies
// ---------------------------------------------------------------------
//
// Both pick a random branch from 'branches' (main and the side branch of
// RATIONALE #4), a random column from a shared pool, and a random, narrow
// sub-region of [regionMin, regionMax), each iteration, and scope their
// Access *and* IOOperation to exactly that region (never
// BigNumberRange::infinity(), which would intersect, and therefore
// serialize against, every other thread's access for as long as it stays
// open -- see AccessTable's eReadWrite policy). Column choice is
// independent of region choice, and Access locking is scoped to time
// ranges rather than columns, so two writers CAN end up concurrently
// touching the same column (even the same underlying data file) at
// disjoint regions -- deliberately, see RATIONALE #1. Each iteration opens
// a fresh, narrowly-scoped Access and lets it close before looping, rather
// than holding one open for the thread's whole lifetime, for the same
// locking reason. Both exit when 'deadline' passes; errors are caught and
// reported via 'errors' rather than propagating (so one thread's problem
// doesn't tear down the others mid-run).

// 'sharedGeneration' is one counter shared by every writer thread in the
// run (see RATIONALE #1 for why it must be shared rather than per-thread):
// each iteration grabs the next value via fetch_add(1) atomically, so
// every batch in the whole run gets a distinct generation number
// regardless of which thread or column it goes to. The caller seeds it
// (see RATIONALE #3) and, after join()ing every writer thread, should read
// it back (its value at that point is one past the last generation
// actually used) to persist the new high-water mark.
void writerThread(nabu::DatabaseImpPtr db,
                  std::vector<std::string> branches,
                  std::vector<nabu::ColumnName> columns,
                  int batchSize,
                  int64_t regionMin,
                  int64_t regionMax,
                  std::atomic<int64_t> &sharedGeneration,
                  int openTimeoutSeconds,
                  unsigned int seed,
                  Clock::time_point deadline,
                  const std::string &who,
                  StressStats &stats,
                  ErrorLog &errors);

// picks a random branch from 'branches', a random column from 'columns'
// and a random sub-region each iteration, reads it, and verifies it via
// verifyBatch(); logs each empty read in stats.emptyReads, with
// 'sharedGeneration' (the writers' counter) as it stood
void readerThread(nabu::DatabaseImpPtr db,
                  std::vector<std::string> branches,
                  std::vector<nabu::ColumnName> columns,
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
                  ErrorLog &errors);

// Reads again, once the writers have stopped, each read 'stats' logged
// as empty; returns how many hold a record older than their logged
// generation -- data the read should have found
size_t countMissedReads(nabu::DatabaseImpPtr db, int openTimeoutSeconds, StressStats &stats, ErrorLog &errors);

// ---------------------------------------------------------------------
// column setup and cross-run state -- see RATIONALE #3 above
// ---------------------------------------------------------------------

// Pre-creates each column in 'columns' with a single sentinel record
// placed just below 'regionMin' (outside the simulation range, so it is
// never a target of -- and never needs to coexist with -- the random
// regions writer/reader threads pick). This matters because AccessImp
// snapshots the branch's column table once, at construction, and never
// refreshes it: a worker thread's Access constructed before a column
// exists would never see it, reading 0 records from it forever. Call
// this once, from the main thread, before spawning any worker threads.
//
// Each column's sentinel write also carries a resolver chosen at random
// (seeded by 'seed') from a small set of candidate radix schemes -- see
// kRadixSchemes's own comment in stress_common.cpp for why: it adds
// collisions in leaf-bucket geometry across the column pool, orthogonal
// to the random-column-choice collisions RATIONALE #1 already covers.
void preCreateColumns(nabu::DatabaseImpPtr db,
                      const std::vector<nabu::ColumnName> &columns,
                      int64_t regionMin,
                      int openTimeoutSeconds,
                      unsigned int seed);

// Makes the side branch of RATIONALE #4 ready: creates it from main if it
// does not exist, and makes each of 'columns' exist on it, with a sentinel,
// under a radix scheme different from main's for the same name. Call after
// preCreateColumns(), from the main thread, before spawning any workers.
void prepareSideBranch(nabu::DatabaseImpPtr db,
                       const std::vector<nabu::ColumnName> &columns,
                       int64_t regionMin,
                       int openTimeoutSeconds,
                       unsigned int seed);

// whether 'db' has a branch named 'branch'
bool hasBranch(nabu::DatabaseImpPtr db, const std::string &branch);

// loaded cross-run state: the starting value to seed the shared generation
// counter with (one past the last value any run has ever used against
// this database), plus whatever cumulative totals already existed,
// carried forward so persistCrossRunState() can fold this run's counts
// into them
struct CrossRunState {
    int64_t startingGeneration = 0;
    int64_t priorTotalWritten = 0;
    int64_t priorTotalRead = 0;
    int64_t priorTotalCorruption = 0;
    int64_t priorTotalReversion = 0;
    int64_t priorRuns = 0;
};

// the number of generations one run may use -- see reserveGenerations()
constexpr int64_t kGenerationReservation = int64_t(1) << 32;

// reads 'testStateColumn' (creating nothing if this is the first run
// against this database -- a fresh database simply yields all-zero/empty
// defaults)
CrossRunState loadCrossRunState(nabu::DatabaseImpPtr db,
                                const nabu::ColumnName &testStateColumn,
                                int openTimeoutSeconds);

// records a generation high-water mark kGenerationReservation past
// 'prior.startingGeneration', with the cumulative totals in 'prior'
// unchanged. Call before any writer starts -- see RATIONALE #3.
void reserveGenerations(nabu::DatabaseImpPtr db,
                        const nabu::ColumnName &testStateColumn,
                        const CrossRunState &prior,
                        int openTimeoutSeconds);

// persists updated cross-run state: 'finalGeneration' (the new high-water
// mark -- see writerThread()'s own comment on 'sharedGeneration' for how
// to compute it) plus this run's 'stats' folded into the cumulative
// totals carried in 'prior'. Call only after a run has been judged
// successful -- see RATIONALE #3. Returns the new cumulative totals
// actually written (useful for printing a summary).
Json::Value persistCrossRunState(nabu::DatabaseImpPtr db,
                                 const nabu::ColumnName &testStateColumn,
                                 const CrossRunState &prior,
                                 int64_t finalGeneration,
                                 const StressStats &stats,
                                 int openTimeoutSeconds);

// ---------------------------------------------------------------------
// filesystem-level database comparison
// ---------------------------------------------------------------------
//
// A purely filesystem-level comparison of two database root directories --
// deliberately independent of any nabu API, as external validation that
// two databases (e.g. after a sync) hold exactly the same files with
// identical content, rather than a check that only exercises the same
// read path a sync (or any other nabu operation) itself used.

// collects the relative path of every file-system entry found by
// recursively walking 'root', except directories themselves (containers
// in this storage layout, not a comparable unit -- their contained
// files/symlinks are what actually matters). Symlinks are included as
// their own entries, classified via symlink_status() (never followed/
// expanded), so a symlink -- even a dangling one -- is never mistaken
// for, or silently resolved through to, whatever it points at.
std::set<std::string> collectRelativePaths(const std::string &root);

// compares the entry at 'relativePath' under both roots: a symlink is
// compared by its target string (not followed -- two databases' roots
// are entirely different absolute paths, so only the recorded target
// itself is meaningful to compare), anything else by raw byte content
bool filesAreIdentical(const std::string &rootA, const std::string &rootB, const std::string &relativePath);

// Compares two database root directories file-by-file: verifies the same
// set of files/symlinks exists under both (nothing extra, nothing
// missing) and that every entry present under both is byte-identical
// (symlinks by target). Reports every mismatch found via 'errors'
// (prefixed with 'labelA'/'labelB' so a run comparing several pairs can
// tell which pair a mismatch came from); returns true only if there were
// none.
bool databasesAreIdentical(const std::string &rootA, const std::string &rootB,
                           const std::string &labelA, const std::string &labelB,
                           ErrorLog &errors);

// ---------------------------------------------------------------------
// orchestration: the reusable shape of "hammer reads and writes at each
// other and check nothing broke"
// ---------------------------------------------------------------------

struct ConcurrentRWConfig {
    std::string root;
    int writers = 4;
    int readers = 4;
    int durationSeconds = 10;
    int batchSize = 50;
    int readSpan = 50;
    int readBatchSize = 500;
    int64_t regionMin = -5000;
    int64_t regionMax = 5000;
    int openTimeoutSeconds = 30;
    unsigned int seed = 0; // 0 is a valid seed; callers wanting randomness
                          // should draw one themselves (e.g. std::random_device)
                          // before constructing this, so it ends up in the
                          // printed configuration and is reproducible
};

// Orchestrates one full concurrent-read/write stress run: opens or creates
// the database, loads cross-run state, pre-creates columns, spawns
// writer/reader threads (see writerThread()/readerThread() above) all
// targeting random sub-regions of [regionMin, regionMax), waits for them
// to finish, runs post-run integrity checks (orphans, missing files,
// corruption, reversion), and on success persists updated cross-run
// state. A new stress test should reuse this
// (constructing it and calling run()) unless its design genuinely calls
// for something else -- see the module-level rationale above.
class ConcurrentRWStress {
public:
    explicit ConcurrentRWStress(ConcurrentRWConfig config);

    // does the entire run described above, synchronously, printing its
    // own progress/summary to stdout/stderr as it goes. Returns an exit
    // code suitable for returning directly from main() (0 = PASS, 1 =
    // FAIL); never throws (a thrown cor::Exception is caught, reported,
    // and turned into a 1).
    int run();

private:
    ConcurrentRWConfig mConfig;
};

// ---------------------------------------------------------------------
// orchestration: branch/tag churn on an "original" database, replicated
// continuously (via both push() and pull()) to several "copy" databases,
// concurrent with ordinary read/write traffic on the original
// ---------------------------------------------------------------------

struct BranchTagSyncConfig {
    std::string root; // 'original' and 'copy1'..'copyN' databases are
                      // created/opened directly under this directory
    int copies = 5;
    int churnThreads = 4;
    int writers = 4;
    int readers = 4;
    int durationSeconds = 15;
    int batchSize = 50;
    int readSpan = 50;
    int readBatchSize = 500;
    int64_t regionMin = -5000;
    int64_t regionMax = 5000;
    int openTimeoutSeconds = 30;
    int branchPoolSize = 8; // candidate branch names churn threads
                            // create/delete from, besides main
    int tagPoolSize = 8;    // candidate tag names churn threads
                            // create/delete from
    unsigned int seed = 0;
};

// Orchestrates one full run: opens or creates the 'original' database and
// 'copies' clones of it, starts garbage collection continually on all of
// them (see feedback_nabu_gc_continual's rationale -- this is nabu's
// intended usage, not a discrete step), then concurrently runs:
//   - writer/reader threads (see writerThread()/readerThread() above)
//     against 'original's main branch only
//   - churn threads that create and delete randomly-chosen branches
//     (always forked from main, so they start with real, inherited data)
//     and tags (of main's or a pool branch's current head) on 'original'
//   - one sync thread per copy, continually replicating 'original' into
//     it, alternating push() (called on original) and pull() (called on
//     the copy) so both nabu entry points for the same original->copy
//     direction get exercised against the same live contention
// No thread ever reads or writes a copy except to synchronize it.
//
// After every thread stops, performs one final convergence push to each
// copy (closing whatever small lag the last background sync iteration
// left open), waits for and confirms garbage collection has completed on
// every one of the six databases, then verifies each database in turn
// (orphans, missing files, and painter's-algorithm violations against
// main's columns -- see verifyBatch()), and finally compares the
// original's root directory against each copy's, file-by-file (see
// databasesAreIdentical()), independent of every nabu API exercised
// above. Returns an exit code suitable for returning directly from
// main() (0 = PASS, 1 = FAIL); never throws.
class BranchTagSyncStress {
public:
    explicit BranchTagSyncStress(BranchTagSyncConfig config);

    int run();

private:
    BranchTagSyncConfig mConfig;
};

} // namespace stress
