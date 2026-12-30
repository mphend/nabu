//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Tests of names that share hash buckets. Column and label names are
// placed in their hash layers by a few bits of their hash, so distinct
// names often share a bucket, and are told apart only in the leaf, by the
// full hash. These tests choose names so that every bucket used is shared,
// then add, change and remove them in random orders, on two labels whose
// trees share those buckets, checking after every step that each label
// still holds exactly what it should, and at the end that no file is left
// over or missing.

#include <algorithm>
#include <filesystem>
#include <map>
#include <random>
#include <set>
#include <string>
#include <unistd.h>
#include <vector>

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include <nabu/access.h>
#include <nabu/address_resolver.h>
#include <nabu/column.h>
#include <nabu/column_name.h>
#include <nabu/database_imp.h>
#include <nabu/io_op.h>
#include <nabu/label.h>
#include <nabu/record.h>

#include <mcor/muuid.h>

using nabu::AccessPtr;
using nabu::AddressResolver;
using nabu::ColumnName;
using nabu::DatabaseImp;
using nabu::IOOperationPtr;
using nabu::RecordVector;
using nabu::Version;

namespace {

struct TempDatabaseRoot {
    std::string mPath;
    TempDatabaseRoot() : mPath("/tmp/nabu_hash_collision_test_" + muuid::uuid::random().string()) {}
    ~TempDatabaseRoot() { std::filesystem::remove_all(mPath); }
};

struct TestDatabase : public DatabaseImp {
    using DatabaseImp::DatabaseImp;
    ~TestDatabase() { shutdown(); }

    size_t waitForCount() {
        nabu::AsyncStatus status;
        while (percentDoneAsynchronous(status) < 100)
            usleep(1000);
        return status.count();
    }

    size_t orphans() {
        cleanOrphans();
        return waitForCount();
    }

    size_t missing() {
        countMissing();
        return waitForCount();
    }
};

// every file of the database, outside .nabu, by name
std::set<std::string> files(const std::string &path) {
    std::set<std::string> r;
    for (const auto &entry : std::filesystem::recursive_directory_iterator(path)) {
        const std::string p = entry.path().string();
        if ((p.find("/.nabu") != std::string::npos) || entry.is_directory())
            continue;
        if (entry.path().filename() == "root.head")
            r.insert("root.head -> " + std::filesystem::read_symlink(entry.path()).string());
        else
            r.insert(entry.path().filename().string());
    }
    return r;
}

// 'groups' sets of 'perGroup' names, made from 'prefix' and a number, whose
// rows (as 'row' gives them) are the same within a set and differ between
// sets: every bucket the names reach is shared by a whole set
template <typename RowOf>
std::vector<std::string> collidingNames(const std::string &prefix, size_t groups, size_t perGroup, RowOf row) {
    std::map<std::string, std::vector<std::string>> byRow;
    std::vector<std::string> names;
    size_t full = 0;
    for (size_t i = 0; full < groups; i++) {
        REQUIRE(i < 1000000); // DEFENSIVE
        const std::string name = prefix + std::to_string(i);
        std::vector<std::string> &group = byRow[row(name)];
        if (group.size() == perGroup)
            continue;
        group.push_back(name);
        if (group.size() == perGroup) {
            names.insert(names.end(), group.begin(), group.end());
            full++;
        }
    }
    return names;
}

// a column's contents: (time, writer's note) pairs, in time order
typedef std::vector<std::pair<int, std::string>> Contents;
// what each column of a label holds
typedef std::map<std::string, Contents> LabelModel;

void write(DatabaseImp &db, const std::string &label, const std::string &column, const Contents &contents) {
    RecordVector records;
    for (const auto &[time, note] : contents) {
        records.emplace_back();
        records.back().setTime(time);
        records.back().mDataObject["note"] = note;
    }
    AccessPtr access = db.createAccess(label, cor::BigNumberRange::infinity(), nabu::eWrite);
    REQUIRE(access->open(5));
    IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange::infinity());
    iop->write(ColumnName(column), records);
    iop->commit();
}

Contents read(DatabaseImp &db, const std::string &label, const std::string &column) {
    AccessPtr access = db.createAccess(label, cor::BigNumberRange::infinity(), nabu::eRead);
    REQUIRE(access->open(5));
    IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange::infinity());
    RecordVector records;
    iop->read(ColumnName(column), records);
    Contents r;
    for (const nabu::Record &record : records)
        r.emplace_back((int) double(record.getTime()), record.mDataObject["note"].asString());
    return r;
}

void deleteColumn(DatabaseImp &db, const std::string &label, const std::string &column) {
    nabu::LabelPtr open = db.openLabel(label, nabu::eWrite, 5);
    REQUIRE(open);
    open->deleteColumn(ColumnName(column));
}

// the label holds exactly the columns of 'model', each with its contents
void check(DatabaseImp &db, const std::string &label, const LabelModel &model) {
    nabu::ColumnMap columns;
    db.openLabel(label)->getColumns(columns);
    std::set<std::string> names;
    for (const auto &kv : columns)
        names.insert(kv.first.getLiteral());
    std::set<std::string> expected;
    for (const auto &kv : model)
        expected.insert(kv.first);
    REQUIRE(names == expected);

    for (const auto &[column, contents] : model) {
        INFO("label " << label << ", column " << column);
        CHECK(read(db, label, column) == contents);
    }
}

}


TEST_CASE("columns sharing hash buckets keep their own data through changes on two labels",
          "[database][hash_collision]") {
    const unsigned int seed = GENERATE(1u, 2u, 3u);
    INFO("seed " << seed);
    std::mt19937 rng(seed);

    // every column-hash leaf used holds four columns
    const std::vector<std::string> names = collidingNames("col_", 6, 4, [](const std::string &name) {
        return AddressResolver::resolveColumnRow(ColumnName(name)).getLiteral();
    });

    TempDatabaseRoot root;
    TestDatabase db(root.mPath);
    REQUIRE(db.tryCreateNew(AddressResolver::singleDimension({60, 60, 24})));
    db.getGarbage().emptyAll();
    const std::set<std::string> before = files(root.mPath);

    std::map<std::string, LabelModel> model;
    const std::string main = nabu::mainBranchName();
    for (size_t i = 0; i < names.size(); i++) {
        Contents contents = {{(int) i, "main " + names[i]}, {(int) i + 100, "main " + names[i]}};
        write(db, main, names[i], contents);
        model[main][names[i]] = contents;
    }
    check(db, main, model[main]);

    // a second label sharing every bucket of main's tree
    db.createOrReturnBranch("side", main);
    model["side"] = model[main];
    check(db, "side", model["side"]);

    // a random mix of changes on either label: delete a column, or
    // rewrite one with new contents
    for (int step = 0; step < 40; step++) {
        const std::string label = (rng() % 2) ? main : "side";
        LabelModel &labelModel = model[label];
        const std::string &column = names[rng() % names.size()];
        if (labelModel.count(column) && (rng() % 3 != 0)) {
            deleteColumn(db, label, column);
            labelModel.erase(column);
        } else {
            Contents contents = {{(int) (rng() % 1000), label + " step " + std::to_string(step)}};
            write(db, label, column, contents);
            labelModel[column] = contents;
        }
        if (rng() % 4 == 0)
            db.getGarbage().emptyAll();

        INFO("after step " << step);
        check(db, main, model[main]);
        check(db, "side", model["side"]);
    }

    db.getGarbage().emptyAll();
    CHECK(db.orphans() == 0);
    CHECK(db.missing() == 0);

    // removing everything leaves the files of the empty database
    for (const std::string &label : {main, std::string("side")}) {
        std::vector<std::string> remaining;
        for (const auto &kv : model[label])
            remaining.push_back(kv.first);
        std::shuffle(remaining.begin(), remaining.end(), rng);
        for (const std::string &column : remaining) {
            deleteColumn(db, label, column);
            model[label].erase(column);
        }
        check(db, label, model[label]);
    }
    REQUIRE(db.deleteBranch("side"));
    db.getGarbage().emptyAll();
    CHECK(db.orphans() == 0);
    CHECK(db.missing() == 0);
    CHECK(files(root.mPath) == before);
}


TEST_CASE("labels sharing hash buckets resolve to their own heads through creation and deletion",
          "[database][hash_collision]") {
    const unsigned int seed = GENERATE(1u, 2u, 3u);
    INFO("seed " << seed);
    std::mt19937 rng(seed);

    // every label-hash leaf used holds three labels
    const std::vector<std::string> names = collidingNames("label_", 5, 3, [](const std::string &name) {
        return AddressResolver::resolveLabelRow(name).getLiteral();
    });

    TempDatabaseRoot root;
    TestDatabase db(root.mPath);
    REQUIRE(db.tryCreateNew(AddressResolver::singleDimension({60, 60, 24})));
    const std::string main = nabu::mainBranchName();
    write(db, main, "c", {{0, "start"}});
    db.getGarbage().emptyAll();
    const std::set<std::string> before = files(root.mPath);
    const Version mainBefore = db.lookupGlobalLabel(main);

    // each name a branch or a tag of main, with main moved on in between,
    // so the labels have different heads
    std::map<std::string, Version> heads;
    std::map<std::string, bool> isTag;
    for (size_t i = 0; i < names.size(); i++) {
        write(db, main, "c", {{0, "start"}, {(int) i + 1, "head " + std::to_string(i)}});
        if (rng() % 2) {
            REQUIRE(db.createTagOfBranchHead(names[i], main, false).second);
            isTag[names[i]] = true;
        } else {
            db.createOrReturnBranch(names[i], main);
            isTag[names[i]] = false;
        }
        heads[names[i]] = db.lookupGlobalLabel(main);
    }

    auto checkAll = [&] {
        for (const std::string &name : names) {
            INFO("label " << name);
            if (heads.count(name))
                CHECK(db.lookupGlobalLabel(name) == heads[name]);
            else
                CHECK_FALSE(db.lookupGlobalLabel(name).valid());
        }
    };
    checkAll();

    // delete them in a random order, with the collector run now and then
    std::vector<std::string> order = names;
    std::shuffle(order.begin(), order.end(), rng);
    for (const std::string &name : order) {
        REQUIRE((isTag[name] ? db.deleteTag(name) : db.deleteBranch(name)));
        heads.erase(name);
        if (rng() % 3 == 0)
            db.getGarbage().emptyAll();
        checkAll();
    }

    // main back to where it started leaves the files from before
    write(db, main, "c", {{0, "start"}});
    REQUIRE(db.lookupGlobalLabel(main) == mainBefore);
    db.getGarbage().emptyAll();
    CHECK(db.orphans() == 0);
    CHECK(db.missing() == 0);
    CHECK(files(root.mPath) == before);
}
