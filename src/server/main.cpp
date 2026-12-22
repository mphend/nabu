//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <iostream>
#include <stdio.h>
#include <unistd.h>

#include <mcor/url.h>
#include <mcor/mexception.h>
#include <mcor/thread_analysis.h>
#include <nabu/context.h>
#include <nabu/database.h>
#include <nabu/exception.h>

#include "nabu_server.h"
#include "options.h"


void sig_int_handler(int signum) {
    printf("\nNabu Server: stopping\nThreads:");
    cor::ThreadAnalysis::get().dump();

    printf("Database context:\n");
    nabu::dumpContext();

    // Be aware that calling exit() destroys static object, but does not unwind
    // the stack. Threads will continue to run during this.
    exit(0);
}


void sig_float_exception_handler(int signum) {
    printf("Nabu Server: Floating point exception signal caught\nDatabase context:\n");
    nabu::dumpContext();
    exit(0);
}


int main(int argc, const char *argv[]) {
    signal(SIGINT, sig_int_handler);
    signal(SIGFPE, sig_float_exception_handler);

    try {
        // load the config for this program
        std::string overridesConfigFile = "/etc/nabu/local/nabu_overrides.conf";
        Options().merge(std::string("/etc/nabu/nabu.conf"));
        if (!Options().mergeIfExists(std::string("/etc/nabu/local/nabu_installation.conf")))
            printf("Warning: no installation file found (/etc/nabu/local/nabu_installation.conf)\n");
        Options().mergeIfExists(overridesConfigFile);

        nabu::DatabaseMap databases(Options().nabuDirectory(), Options().selectBlockPeriodSeconds());
        try {
            databases.load();
        } catch (const cor::Exception &err) {
            printf("Warning: %s\n", err.what());
            printf("Adding databases automatically...\n");
            try {
                databases.deduce();
            } catch (const cor::Exception &err) {
                printf("Could not deduce databases: %s\n", err.what());
                printf("Exiting\n");
                exit(0);
            }
        }
        printf("Serving the following databases:\n");
        printf("%s\n", databases.print().c_str());

        // set up each database
        {
            cor::ObjectLocker ol;
            nabu::DatabaseMap::Iterator i = databases.begin(ol);

            for (; i != databases.end(); i++) {
                nabu::DatabaseMap::Entry dbe = i->second;
                try {
                    dbe.mDatabase->initialize();
                    dbe.mDatabase->setCacheLimit(Options().cacheSizeLimit());

                    // files left unused by a process that died are queued
                    // from its intents by initialize(); the collector deletes
                    // them before cleanOrphans() looks, so that anything it
                    // finds is a real orphan
                    printf("Collecting garbage left by the previous run...\n");
                    dbe.mDatabase->getGarbage().emptyAll();

                    // clean orphans
                    printf("Cleaning orphans...\n");
                    nabu::AsyncStatus status = dbe.mDatabase->cleanOrphans(std::cout);
                    if (status.count() != 0)
                        printf("\n%zu orphans found in %zu files\n", status.count(), status.processed());

                    // check for missing files
                    printf("Checking for missing files...\n");
                    status = dbe.mDatabase->countMissing(std::cout);
                    if (status.count() != 0) {
                        printf("\n%zu missing found in %zu files\n", status.count(), status.processed());
                        throw cor::Exception("Database '%s' is corrupted, %ld files missing",
                                             i->first.c_str(),
                                             status.count());
                    }

                    // flush journals
                    printf("Flushing journals\n");
                    dbe.mDatabase->flushJournals();

                    // start journal flushing thread
                    // XXX journaling not implemented right now; after move to journal per
                    // branch, need to decide who owns threads, how many threads, etc.
                    //printf("Starting journaling\n");
                    //dbe.mDatabase->GetJournalThread().Start();

                    // start garbage collection
                    printf("Starting garbage collection\n");
                    dbe.mDatabase->getGarbage().start();
                } catch (const cor::Exception &err) {
                    printf("Could not initialize database '%s' : %s\n",
                           i->first.c_str(), err.what());
                    databases.goOffline(i->first);
                    printf("Database '%s' is OFFLINE\n", i->first.c_str());
                }
            }
        } // end lock scope on DatabaseMap

        // start a server
        nabu::Server server(databases,
                            Options().prefix(),
                            Options().simplifiedPrefix(),
                            Options().webPortNumber());
        server.start();

        while (!server.isStopped()) {
            sleep(1);
        }

        server.stop();
    } catch (const nabu::FatalException &err) {
        std::cout << "Fatal Error: " << err.what() << std::endl;
        abort();
    } catch (const cor::Exception &err) {
        std::cout << "Error: " << err.what() << std::endl;
        abort();
    } catch (const std::exception &err) {
        std::cout << "std Error: " << err.what() << std::endl;
        abort();
    }

    return 0;
}
