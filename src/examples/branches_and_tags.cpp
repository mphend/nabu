//
// branches_and_tags.cpp : example exercising branches and tags together
//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// For a branch, writes a small baseline of records, tags the branch's
// current head (freezing that state), then overwrites part of that data
// on the branch itself. Reading back from the branch afterward should show
// the new, overwritten data; reading back from the tag should still show
// the original baseline, completely unaffected by the later write -- a tag
// is a frozen snapshot of a version, not a live view. The same scenario is
// then repeated on a second, independently created branch, to show this
// holds for any branch, not just the database's default one.
//
// The radix scheme is chosen to hold one record per file, to demonstrate the
// way metadata handles this.
//

#include <iostream>
#include <string>
#include <vector>

#include <CLI/CLI.hpp>

#include <mcor/big_number_range.h>

#include <nabu/access.h>
#include <nabu/database_imp.h>
#include <nabu/io_op.h>
#include <nabu/record.h>

using namespace nabu;


int main(int argc, char *argv[]) {
    CLI::App app{"branches_and_tags -- demonstrates that a tag freezes a branch's data at the "
                "moment it was taken, independent of later changes to the origin branch"};
    argv = app.ensure_utf8(argv);

    std::string root;
    app.add_option("root", root, "path to create/open the database at")->required();

    CLI11_PARSE(app, argc, argv);

    try {
        DatabaseImpPtr db(new DatabaseImp(root));
        if (!db->exists()) {
            // leaf bucket of 1 units, 60 of those per next layer, 24 of
            // those per (unbounded) root layer.
            // Chosen to demonstrate deduplication
            std::vector<unsigned int> periods = {1, 60, 24};
            db->tryCreateNew(AddressResolver::singleDimension(periods));
            std::cout << "created new database at " << root << std::endl;
        } else {
            std::cout << "opening existing database at " << root << std::endl;
        }
        db->initialize();
        db->cleanOrphans(std::cout);
        db->countMissing(std::cout);
        db->getGarbage().start();

        const int64_t startTime = 0;
        const int64_t count = 10;
        cor::BigNumberRange entireDataRange(startTime, count);

        // ---- write data into the default branch; no branches or tags yet
        {
            RecordVector written(count);
            for (int64_t i = 0; i < count; i++) {
                Record r;
                r.fromString("original" + std::to_string(startTime + i));
                r.setTime(startTime + i);
                written[i] = r;
            }

            cor::BigNumberRange range(BigNumber(startTime, 0), BigNumber(startTime + count - 1, 0));
            AccessPtr access = db->createAccess(mainBranchName(), range, eWrite);
            if (!access->open())
                throw cor::Exception("could not open write access to branch '%s'", mainBranchName().c_str());

            IOOperationPtr iop = access.createIOOperation(range);
            iop->write("column1", written);
            iop->commit();
        }

        // take a snapshot of main
        db->createTagOfBranchHead("original", mainBranchName(), false, cor::BigNumberRange::infinity());

        // modify main by changing single record at 2
        {
            int modifiedIndex = 2;
            AccessPtr access = db->createAccess(mainBranchName(), entireDataRange, eWrite);
            access->open();
            IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange(modifiedIndex, modifiedIndex));
            RecordVector rv;
            Record r;
            r.setTime(modifiedIndex);
            r.fromString("** modified" + std::to_string(modifiedIndex));
            rv.push_back(r);
            iop->write("column1", rv); // delete
            iop->commit();
        }

        // create a new branch based on main; this will inherit the modification to main
        db->createOrReturnBranch("branch2", mainBranchName());
        std::cout << "\ncreated branch 'branch2' from '" << mainBranchName() << "'" << std::endl;

        // take a snapshot of branch2
        // note that although tags are created on branches, they are thereafter global in scope and their name
        // must not collide with any other tag. Hence 'original2' instead of 'original'.
        db->createTagOfBranchHead("original2", "branch2", false, cor::BigNumberRange::infinity());

        // modify branch2 by changing single record at 3
        {
            int modifiedIndex = 3;
            AccessPtr access = db->createAccess("branch2", entireDataRange, eWrite);
            access->open();
            IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange(modifiedIndex, modifiedIndex));
            RecordVector rv;
            Record r;
            r.setTime(modifiedIndex);
            r.fromString("** modified" + std::to_string(modifiedIndex));
            rv.push_back(r);
            iop->write("column1", rv); // delete
            iop->commit();
        }

        // modify main by changing single record at 7
        {
            int modifiedIndex = 7;
            AccessPtr access = db->createAccess(mainBranchName(), entireDataRange, eWrite);
            access->open();
            IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange(modifiedIndex, modifiedIndex));
            RecordVector rv;
            Record r;
            r.setTime(modifiedIndex);
            r.fromString("** modified" + std::to_string(modifiedIndex));
            rv.push_back(r);
            iop->write("column1", rv); // delete
            iop->commit();
        }

        // snapshot 'original'
        std::cout << "original data:" << std::endl;
        {
            // tag accesses are always read-only, so no 'eRead/eWrite' flag argument exists
            AccessPtr access = db->createTagAccess("original", entireDataRange);
            access->open();
            IOOperationPtr iop = access.createIOOperation(entireDataRange);
            RecordVector rv;
            iop->read("column1", rv);

            for (Record record : rv) {
                std::cout << record.toString() << std::endl;
            }
        }

        // main branch
        std::cout << "current main branch data" << std::endl;
        std::cout << "Expect modifications at '2' and '7' only" << std::endl;
        {
            AccessPtr access = db->createAccess(mainBranchName(), entireDataRange, eRead);
            access->open();
            IOOperationPtr iop = access.createIOOperation(entireDataRange);
            RecordVector rv;
            iop->read("column1", rv);

            for (Record record : rv) {
                std::cout << record.toString() << std::endl;
            }
        }

        // 'original2'
        std::cout << "original branch2 data:" << std::endl;
        std::cout << "Expect modifications at '2' only" << std::endl;
        {
            AccessPtr access = db->createTagAccess("original2", entireDataRange);
            access->open();
            IOOperationPtr iop = access.createIOOperation(entireDataRange);
            RecordVector rv;
            iop->read("column1", rv);

            for (Record record : rv) {
                std::cout << record.toString() << std::endl;
            }
        }

        // 'branch2'
        std::cout << "current branch2 data" << std::endl;
        std::cout << "Expect modifications at '2' and '3' only" << std::endl;
        {
            AccessPtr access = db->createAccess("branch2", entireDataRange, eRead);
            access->open();
            IOOperationPtr iop = access.createIOOperation(entireDataRange);
            RecordVector rv;
            iop->read("column1", rv);

            for (Record record : rv) {
                std::cout << record.toString() << std::endl;
            }
        }

        // Note to nabu maintainers:
        // There should be four root metadata nodes in the database, and 13 total data files
        // due to deduplication. Running this program consecutively should have no effect on
        // the database because it generates the same data and metadata.

        db->getGarbage().waitUntilEmpty();
        db->getGarbage().stop();

    } catch (const cor::Exception &err) {
        std::cerr << "Error: " << err.what() << std::endl;
        return 1;
    }

    return 0;
}
