//
// nlocate.cpp : locate the data file that would hold a given moment of data
// for one column, on a branch or snapshot of the nabu database rooted at
// (or above) the current working directory -- without reading any data.
//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <iostream>

#include <CLI/CLI.hpp>

#include <mcor/mfile.h>
#include <mcor/mtime.h>
#include <mcor/strutil.h>

#include <nabu/branch_imp.h>
#include <nabu/config.h>
#include <nabu/database_imp.h>

using namespace nabu;

namespace {

// returns the root of the nabu database containing the current working
// directory, or throws if CWD is not within one -- same walk-upward-
// looking-for-a-config logic as the 'nabu' utility's own rootOfCurrentNabu()
std::string rootOfCurrentNabu() {
    std::string root;
    bool valid = false;
    try {
        std::vector<std::string> pathComponents;
        cor::filesystem::canonicalPath(cor::filesystem::CWD(), pathComponents);
        while (!pathComponents.empty()) {
            // note join() will not create a leading slash, so prepend it
            root = "/" + cor::join(pathComponents, '/');
            if (nabu::Config::exists(root)) {
                valid = true;
                break;
            }
            pathComponents.pop_back();
        }
        if (!valid)
            throw cor::Exception();
    } catch (const cor::Exception &err) {
        throw cor::Exception("Not in a nabu database");
    }
    return root;
}

// 'time' is accepted either as plain integer UTC seconds, or as a
// standard date string in the same format Time::print() produces (e.g.
// "Thu Jan 01 00:00:00 1970") -- a bare integer is tried first, since
// that format can't otherwise be told apart from a malformed date
BigNumber parseTime(const std::string &s) {
    try {
        size_t pos = 0;
        long long seconds = std::stoll(s, &pos);
        if (pos == s.size())
            return BigNumber(seconds, 0);
    } catch (const std::exception &) {
        // not a plain integer -- fall through to date parsing
    }

    return cor::Time(s);
}

} // end anonymous namespace

int main(int argc, char *argv[]) {
    CLI::App app{"nlocate -- find the data file that would hold a given moment for a "
                "column, without reading any data"};
    argv = app.ensure_utf8(argv);

    std::string branchName = mainBranchName();
    std::string tagName;
    std::string columnName;
    std::string timeArg;

    CLI::Option *branchOpt = app.add_option("-b,--branch", branchName,
                                            "branch to look in (default: main)");
    CLI::Option *tagOpt = app.add_option("-t,--tag", tagName,
                                         "snapshot to look in, instead of a branch");
    branchOpt->excludes(tagOpt);
    tagOpt->excludes(branchOpt);

    app.add_option("-c,--column", columnName, "column name")->required();
    app.add_option("time", timeArg,
                   "moment to locate: either plain integer UTC seconds, or a quoted "
                   "date like \"Thu Jan 01 00:00:00 1970\"")->required();

    CLI11_PARSE(app, argc, argv);

    try {
        DatabaseImpPtr database(new DatabaseImp(rootOfCurrentNabu()));
        database->initialize();

        // resolve the requested branch or snapshot down to its head
        // MetaDataTable and its own ColumnTable (the human name -> Column
        // mapping), uniformly for either case
        MetaDataTable root;
        ColumnTable columnTable(nullptr);
        if (!tagName.empty()) {
            TagPtr tag = database->getTag(tagName);
            if (!tag)
                throw cor::Exception("No such snapshot '%s'", tagName.c_str());
            root = tag->getHead();
            tag->getColumns(columnTable);
        } else {
            auto [isNew, branch] = database->getBranch(branchName);
            if (!branch)
                throw cor::Exception("No such branch '%s'", branchName.c_str());
            BranchImp &branchImp = branch->getImp();
            root = branchImp.getHead();
            branchImp.getColumnTable(columnTable);
        }

        ColumnTable::const_iterator ci = columnTable.find(ColumnName(columnName));
        if (ci == columnTable.end()) {
            // column was never created on this branch/snapshot at all, so
            // there is certainly no data for it at any moment
            std::cout << "no such file" << std::endl;
            return 0;
        }
        ColumnPtr column = ci->second;

        // the column's own AddressResolver (not the database's default --
        // see address_resolver.h's class comment) resolves the requested
        // moment into the leaf bucket that would hold it
        BigNumber time = parseTime(timeArg);
        ChunkRow fullPath = column->getAddressResolver().resolveRow(0, time);

        // same lookup garbage-collection/sync code uses to check
        // reachability of a bare address -- returns an invalid Version if
        // no leaf exists at this bucket, without requiring an actual
        // record at the requested moment
        Version version = root->lookupVersion(*database, *column, fullPath);
        if (!version.valid()) {
            std::cout << "no such file" << std::endl;
            return 0;
        }

        TableAddress ta(column->getId(), fullPath, version);
        std::cout << database->getFileNamer().nameOf(ta, FileType::eData) << std::endl;
    } catch (const cor::Exception &err) {
        std::cerr << "Error: " << err.what() << std::endl;
        return 1;
    }

    return 0;
}
