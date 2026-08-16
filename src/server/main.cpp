//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <iostream>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

#include <mcor/url.h>
#include <mcor/mexception.h>
#include <mcor/thread_analysis.h>
#include <nabu/context.h>
#include <nabu/database.h>
#include <nabu/exception.h>

#include "nabu_server.h"
#include "options.h"
#include "simulation.h"


void sig_int_handler(int signum)
{
    printf("\nNabu Server: stopping\nThreads:");
    cor::ThreadAnalysis::Get().Dump();

    printf("Database context:\n");
    nabu::DumpContext();

    // Be aware that calling exit() destroys static object, but does not unwind
    // the stack. Threads will continue to run during this.
    exit(0);
}

void sig_float_exception_handler(int signum)
{
    printf("Nabu Server: Floating point exception signal caught\nDatabase context:\n");
    nabu::DumpContext();
    exit(0);
}

int main(int argc, const char * argv[])
{
    signal(SIGINT, sig_int_handler);
    signal(SIGFPE, sig_float_exception_handler);

    try {

        // load the config for this program
        std::string overridesConfigFile = "/etc/nabu/local/nabu_overrides.conf";
        Options().Merge(std::string("/etc/nabu/nabu.conf"));
        if (!Options().MergeIfExists(std::string("/etc/nabu/local/nabu_installation.conf")))
            printf("Warning: no installation file found (/etc/nabu/local/nabu_installation.conf)\n");
        Options().MergeIfExists(overridesConfigFile);

        nabu::DatabaseMap databases(Options().NabuDirectory(), Options().SelectBlockPeriodSeconds());
        try {
            databases.Load();
        } catch (const cor::Exception& err)
        {
            printf("Warning: %s\n", err.what());
            printf("Adding databases automatically...\n");
            try {
                databases.Deduce();
            }
            catch (const cor::Exception& err)
            {
                printf("Could not deduce databases: %s\n", err.what());
                printf("Exiting\n");
                exit(0);
            }
        }
        printf("Serving the following databases:\n");
        printf("%s\n", databases.Print().c_str());

        // set up each database
        {
            cor::ObjectLocker ol;
            nabu::DatabaseMap::Iterator i = databases.Begin(ol);

            for (; i != databases.End(); i++)
            {
                nabu::DatabaseMap::Entry dbe = i->second;
                try
                {
                    dbe.mDatabase->Initialize();
                    dbe.mDatabase->SetCacheLimit(Options().CacheSizeLimit());

                    // clean orphans
                    printf("Cleaning orphans...\n");
                    nabu::AsyncStatus status = dbe.mDatabase->CleanOrphans(std::cout);
                    if (status.Count() != 0)
                        printf("\n%ld orphans found in %ld files\n", status.Count(), status.Processed());

                    // check for missing files
                    printf("Checking for missing files...\n");
                    status = dbe.mDatabase->CountMissing(std::cout);
                    if (status.Count() != 0)
                    {
                        printf("\n%ld missing found in %ld files\n", status.Count(), status.Processed());
                        throw cor::Exception("Database '%s' is corrupted, %ld files missing",
                                             i->first.c_str(),
                                             status.Count());
                    }

                    // flush journals
                    printf("Flushing journals\n");
                    dbe.mDatabase->FlushJournals();

                    // start journal flushing thread
                    // XXX journaling not implemented right now; after move to journal per
                    // branch, need to decide who owns threads, how many threads, etc.
                    //printf("Starting journaling\n");
                    //dbe.mDatabase->GetJournalThread().Start();

                    // start garbage collection
                    printf("Starting garbage collection\n");
                    dbe.mDatabase->GetGarbage().Start();
                }
                catch (const cor::Exception& err)
                {
                    printf("Could not initialize database '%s' : %s\n",
                           i->first.c_str(), err.what());
                    databases.GoOffline(i->first);
                    printf("Database '%s' is OFFLINE\n", i->first.c_str());
                }
            }
        } // end lock scope on DatabaseMap

        // start a server
        nabu::Server server(databases,
            Options().Prefix(),
            Options().SimplifiedPrefix(),
            Options().WebPortNumber());
        server.Start();
        
        while (!server.IsStopped())
        {
            sleep(1);
        }

        server.Stop();


    } catch (const nabu::FatalException& err) {
        std::cout << "Fatal Error: " << err.what() << std::endl;
        abort();
    }
    catch (const cor::Exception& err) {
        std::cout << "Error: " << err.what() << std::endl;
        abort();
    } catch (const std::exception& err) {
        std::cout << "std Error: " << err.what() << std::endl;
        abort();
    }

    return 0;
}

