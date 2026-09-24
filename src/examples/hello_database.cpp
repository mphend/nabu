//
// hello_database.cpp : minimal example exercising libnabu directly
//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Creates a database at the given root directory (if one does not already
// exist there), appends a handful of records to a column on the main
// branch, then opens a read Access/IOOperation and reads them back.
//
// This is a template for other one-source-file examples in this
// directory: instantiate libnabu classes directly (no server, no
// nabu_client), and parse arguments the same way src/utilities/nabu does.
//

#include <iostream>

#include <CLI/CLI.hpp>

#include <mcor/big_number_range.h>

#include <nabu/access.h>
#include <nabu/database_imp.h>
#include <nabu/io_op.h>
#include <nabu/record.h>

using namespace nabu;

int main(int argc, char *argv[]) {
    CLI::App app{"hello_database -- create and exercise a small nabu database"};
    argv = app.ensure_utf8(argv);

    std::string root;
    app.add_option("root", root, "path to create/open the database at")->required();

    CLI11_PARSE(app, argc, argv);

    try {
        DatabaseImpPtr db(new DatabaseImp(root));

        if (!db->exists()) {
            // leaf bucket of 60 units, 60 of those per next layer, 24 of
            // those per (unbounded) root layer -- arbitrary for this example
            std::vector<unsigned int> periods = {60, 60, 24};
            db->tryCreateNew(AddressResolver::singleDimension(periods));
            std::cout << "created new database at " << root << std::endl;
        } else {
            std::cout << "opening existing database at " << root << std::endl;
        }
        db->initialize();

        auto [isNew, branch] = db->getBranch(MetaKey::mainBranch());
        if (!branch)
            throw cor::Exception("could not open main branch");

        MetaKey column("hello_column");

        // write some sequential letters into some records
        RecordVector written(5);
        for (int i = 0; i < 5; i++) {
            std::vector<unsigned char> data{(unsigned char) ('a' + i)};
            written[i] = Record(BigNumber(i, 0), data);
        }

        AccessPtr access = db->createAccess(MetaKey::mainBranch(), cor::BigNumberRange::infinity(), eWrite);
        access->open("Waiting for database access..."); // open is required, but blocking is impossible here

        IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange::infinity());
        iop->write(column, written);
        iop->commit();

        RecordVector readBack;
        iop->read(column, readBack);

        std::cout << "read back " << readBack.size() << " records:" << std::endl;
        for (const Record &r : readBack) {
            std::cout << "  t=" << r.getTime().print()
                      << " data[0]=" << (char) (*r.mData)[0] << std::endl;
        }
    } catch (const cor::Exception &err) {
        std::cerr << "Error: " << err.what() << std::endl;
        return 1;
    }

    return 0;
}
