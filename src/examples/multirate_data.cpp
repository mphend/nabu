//
// multirate_data.cpp : example showing data of different physical density
//
// Creates two columns, "ColumnA" and "ColumnB". The first has spans 60 units per
// leaf node, and the second spans 5. The same data will be stored in both. For
// the sake of simplicity, there is a one-to-one association of column to rate,
// but there is no such expectation in general.
//
// Since both columns store the same data, but with different radix schemes, it
// is easy to compute that ColumnB should have roughly 12 times (60 / 5) more data
// files than ColumnA.
//
// The reason one would use different radix schemes is to handle data at different
// physical rates, or data with different storage sizes per record. The object is
// to have "reasonably sized" leaf nodes. See documentation for a better description
// of this game.
//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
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

        // leaf bucket of 60 units, 60 of those per next layer, 24 of
        // those per (unbounded) root layer
        std::vector<unsigned int> periodsA = {60, 60, 24};
        nabu::AddressResolver resolverA = AddressResolver::singleDimension(periodsA);
        ColumnName columnA("A_column");

        // leaf bucket of 5 units, 5 of those per next layer, 24 of
        // those per (unbounded) root layer
        std::vector<unsigned int> periodsB = {5, 5, 24};
        nabu::AddressResolver resolverB = AddressResolver::singleDimension(periodsB);
        ColumnName columnB("B_column");

        // construct a new database, if necessary, and initialize it
        if (!db->exists()) {
            db->tryCreateNew(AddressResolver::singleDimension(periodsA));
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

        AccessPtr access = db->createAccess(mainBranch(), cor::BigNumberRange::infinity(), eWrite);
        access->open("Waiting for database access..."); // open is required, but blocking is impossible here

        // ---- Write some readable data at rate A
        {
            ColumnName column("A_column");
            // write some sequential letters into some records
            RecordVector written(5000);
            for (int i = 0; i < written.size(); i++) {
                // payload is integer count, and so is it's 'time'
                std::ostringstream oss;
                oss << i;

                Record r;
                for (size_t j = 0; j < oss.str().size(); j++) {
                    r.mData->push_back(oss.str()[j]);
                }
                r.setTime(i);
                written[i] = r;
            }

            IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange::infinity());
            iop->write(column, written, &resolverA);
            iop->commit();
        }

        // ---- Write some readable data at rate B
        {

            // write some sequential letters into some records
            RecordVector written(5000);
            for (int i = 0; i < written.size(); i++) {
                // payload is integer count, and so is it's 'time'
                std::ostringstream oss;
                oss << i;

                Record r;
                for (size_t j = 0; j < oss.str().size(); j++) {
                    r.mData->push_back(oss.str()[j]);
                }
                r.setTime(i);
                written[i] = r;
            }

            IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange::infinity());
            iop->write(columnB, written, &resolverB);
            iop->commit();
        }

        // collect garbage. Normally this is done continually, but done in a discrete step after
        // writes are done to test and demonstrate
        db->getGarbage().emptyAllInteractive();

        {
            printf("Reading back data from ColumnA...\n");
            RecordVector readBack;

            IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange::infinity());
            iop->read(columnA, readBack);
            std::cout << "read " << readBack.size() << " records:" << std::endl;

            int i = 0;
            for (const Record &r : readBack) {
                std::string s(r.mData->size(), '-');
                for (size_t j = 0; j < r.mData->size(); j++) {
                    s[j] = (*r.mData)[j];
                }

                // verify
                std::istringstream iss(s);
                int reconstructedIndex;
                iss >> reconstructedIndex;
                if (reconstructedIndex != i) {
                    throw cor::Exception("ColumnA: reconstructed index (%d) does not match index (%d)", reconstructedIndex, i);
                }
                i++;
            }
        }
        printf("Data in ColumnA validated\n");

        {
            printf("Reading back data from ColumnB...\n");
            RecordVector readBack;
            IOOperationPtr iop = access.createIOOperation(cor::BigNumberRange::infinity());
            iop->read(columnB, readBack);
            std::cout << "read " << readBack.size() << " records:" << std::endl;

            int i = 0;
            for (const Record &r : readBack) {
                std::string s(r.mData->size(), '-');
                for (size_t j = 0; j < r.mData->size(); j++) {
                    s[j] = (*r.mData)[j];
                }

                // verify
                std::istringstream iss(s);
                int reconstructedIndex;
                iss >> reconstructedIndex;
                if (reconstructedIndex != i) {
                    throw cor::Exception("ColumnB: reconstructed index (%d) does not match index (%d)", reconstructedIndex, i);
                }
                i++;
            }
        }
        printf("Data in ColumnB validated\n");

    } catch (const cor::Exception &err) {
        std::cerr << "Error: " << err.what() << std::endl;
        return 1;
    }

    return 0;
}
