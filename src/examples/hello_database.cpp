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

        // construct a new database, if necessary, and initialize it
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

        // it is good practice to clean orphans before starting, in case the database was
        // interrupted while garbage had not yet been collected
        db->cleanOrphans(std::cout);
        // this is not necessary, and will only find anything if something besides nabu has
        // altered the data storage or if there is a bug in nabu. Put here for the latter
        // case.
        db->countMissing(std::cout);

        // ---- Write some readable data, enough to span a few leafs
        ColumnName column("hello_column");

        // write some sequential letters into some records
        RecordVector written(52);
        for (int i = 0; i < written.size(); i++) {
            // payload is integer count, and so is its 'time'
            std::ostringstream oss;
            oss << i;

            Record r;
            for (size_t j = 0; j < oss.str().size(); j++) {
                r.mData->push_back(oss.str()[j]);
            }
            r.setTime(i);
            written[i] = r;
        }

        AccessPtr access = db->createAccess(mainBranchName(), cor::BigNumberRange::infinity(), eWrite);
        access->open("Waiting for database access..."); // open is required, but blocking is impossible here

        IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange::infinity());
        iop->write(column, written); // this creates new files in the database
        iop->commit(); // and this makes them permanent, replacing whatever might have been there previously

        // collect garbage. Normally this is done continually, but executed here in a discrete step after
        // writes are done for test and demonstration
        db->getGarbage().emptyAllInteractive();

        printf("Reading back data...\n");
        RecordVector readBack;
        // no problem using the same IOOperation for reading and writing; they maintain separate state
        // so they act independently. The following read starts at the beginning of its time range, and reads
        // all data sequentially. Since 'commit' was called on the write above, it will see that data, not
        // whatever might have existed previously.
        iop->read(column, readBack);

        std::cout << "read " << readBack.size() << " records:" << std::endl;
        for (const Record &r : readBack) {
            std::string s(r.mData->size(), '-');
            for (size_t j = 0; j < r.mData->size(); j++) {
                s[j] = (*r.mData)[j];
            }

            std::cout << "  t=" << r.getTime().print()
                      << " data = " << s << std::endl;
        }
    } catch (const cor::Exception &err) {
        std::cerr << "Error: " << err.what() << std::endl;
        return 1;
    }

    return 0;
}
