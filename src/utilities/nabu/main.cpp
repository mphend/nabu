//
//  main.cpp : nabu utility
//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <iostream>
#include <sstream>
#include <stdio.h>

#include <CLI/CLI.hpp>

#include <mcor/mexception.h>
#include <mcor/json_safe_file.h>
#include <mcor/strutil.h>

#include <nabu/database_imp.h>
#include <nabu/config.h>
#include <nabu_client/database.h>
#include <nabu_client/iop.h>

using namespace nabu;
using namespace CLI;

const std::string localConfigFileName{"/.nabu/localconfig.*.json"};

// returns the root of the current database, or throws if CWD is not
// within a nabu database
std::string rootOfCurrentNabu();

// return the remote database as determined by the localconfig.json file
DatabasePtr getRemoteDatabase();

// return the local database based on the current working directory
DatabaseImpPtr getLocalDatabase();

// get either of the above based on useRemote flag being set or not
DatabasePtr getEitherDatabase();

// ---- parameters set by command line options

// perform operation on remote, rather than local, database
bool useRemote = false;
// explicit URL
std::string remoteUrl;
void useRemoteCB() { useRemote = true; }
// branch for operation
std::string branchName = mainBranchName();
// column matching glob
std::string columnGlob;
// all
bool all = false;
// force
bool force = false;
void forceCB() { force = true; }

// create a new database with comma (and no space) delimited radix scheme
void init(const std::vector<std::string> &radix);

// clone a remote database
// NOTE: 'clone' symbol is already defined in standard library, so avoid it
namespace Clone {
std::string mUrl;
std::string mName;

void execute();
};

// create a branch
void branchCreate(const std::vector<std::string> &args);

// delete a branch
void branchDelete(const std::string &branch);

// list all branches
void branchList();

// create a snapshot
void tagCreate(const std::vector<std::string> &args);

// delete a snapshot
void tagDelete(const std::string &tagName);

// list all snapshots
void tagList();

// set sync source
void setRemote(const std::string &url);

// pull from remote
void syncPull();

// push to remote
void syncPush();

// get data extents
void dataExtents();

// delete columns
void deleteColumns();


int main(int argc, char *argv[]) {
    try {
        CLI::App app{"nabu command line"};
        argv = app.ensure_utf8(argv);

        // new database creation
        app.add_option_function<std::vector<std::string> >("--init", init,
                                                           "<name> <radix scheme (closest_to_data ... highest)>");

        // clone a remote database
        App *cloneApp = app.add_subcommand("clone", "create empty database compatible with remote");
        cloneApp->add_option("url", Clone::mUrl, "URL of source");
        cloneApp->add_option("name", Clone::mName, "name of instance")->expected(0, 1);
        cloneApp->callback(Clone::execute);

        // set the remote
        app.add_option_function<std::string>("--set-remote", setRemote, "<URL> set remote URL");

        // branch management
        App *branchApp = app.add_subcommand("branch",
                                            "manage data branches");
        branchApp->add_flag_callback("-r, --remote", useRemoteCB, "operate on remote, rather than local, database");
        branchApp->add_option("-u, --url", remoteUrl, "URL of database");
        branchApp->add_option_function<std::vector<std::string> >("--create", branchCreate,
                                                                  "<path> <origin_branch=main> create a branch");
        branchApp->add_option_function<std::string>("--delete", branchDelete,
                                                    "<branch> delete a branch");
        branchApp->add_flag_callback("--list", branchList,
                                     "list branches");

        // tag management
        App *tagApp = app.add_subcommand("snapshot",
                                         "manage data snapshot");
        tagApp->add_flag_callback("-r, --remote", useRemoteCB, "operate on remote, rather than local, database");
        tagApp->add_option("-u, --url", remoteUrl, "URL of database");
        tagApp->add_option_function<std::vector<std::string> >("--create", tagCreate,
                                                               "<name> <branch='main'> create a snapshot");
        tagApp->add_option_function<std::string>("--delete", tagDelete,
                                                 "<snapshot> delete a snapshot");
        tagApp->add_flag_callback("--list", tagList,
                                  "list snapshots");

        // pull
        App *pull = app.add_subcommand("pull",
                                       "pull from remote");
        pull->add_option("branch", branchName, "branch glob [='main']")->expected(0, 1);
        pull->add_flag("--all", all, "all branches and tags");
        pull->callback(syncPull);

        // push
        App *push = app.add_subcommand("push",
                                       "pull from remote");
        push->add_option("branch", branchName, "branch glob [='main']")->expected(0, 1);
        push->add_flag("--all", all, "all branches and tags");
        push->callback(syncPush);

        // data extents
        App *extents = app.add_subcommand("extents",
                                          "show data extents");
        extents->add_option("columns", columnGlob, "columns with wildcards [=*]")->expected(0, 1);
        extents->add_flag_callback("-r, --remote", useRemoteCB, "operate on remote, rather than local, database");
        extents->add_option("-u, --url", remoteUrl, "URL of database");
        extents->add_option("-b, --branch", branchName, "branch [=main]");
        extents->callback(dataExtents);

        // delete columns
        App *deleteColumnsApp = app.add_subcommand("rmcol",
                                                   "delete one or more columns");
        deleteColumnsApp->add_option("columns", columnGlob, "columns with wildcards [=*]")->expected(0, 1);
        deleteColumnsApp->add_flag_callback("-r, --remote", useRemoteCB,
                                            "operate on remote, rather than local, database");
        deleteColumnsApp->add_flag_callback("-f, --force", forceCB, "do not prompt for confirmation");
        deleteColumnsApp->add_option("-u, --url", remoteUrl, "URL of database");
        deleteColumnsApp->add_option("-b, --branch", branchName, "branch [=main]");
        deleteColumnsApp->callback(deleteColumns);

        CLI11_PARSE(app, argc, argv);
    } catch (const cor::Exception &err) {
        std::cout << err.what() << std::endl;
    } catch (const std::exception &err) {
        std::cout << "std Error: " << err.what() << std::endl;
    }

    return 0;
}


std::string rootOfCurrentNabu() {
    std::string root;
    bool valid = false;
    try {
        std::vector<std::string> pathComponents;
        cor::filesystem::canonicalPath(cor::filesystem::CWD(), pathComponents);
        while (!pathComponents.empty()) {
            // note Join will not create leading slash, so prepend it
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


DatabaseImpPtr getLocalDatabase() {
    DatabaseImpPtr r(new DatabaseImp(rootOfCurrentNabu()));
    r->initialize();

    return r;
}


DatabasePtr getRemoteDatabase() {
    cor::Url url;
    std::string instance;
    if (remoteUrl.empty()) {
        Json::SafeJsonFile jsonFile(rootOfCurrentNabu() + localConfigFileName);
        if (!jsonFile.load()) {
            throw cor::Exception("Could not load local configuration; set remote with\n\n"
                "   nabu --set-remote <url>\n"
                "                ex)  http://127.0.0.1\n");
        }
        url = jsonFile.mRoot["remote"]["url"].asString();
        instance = jsonFile.mRoot["remote"]["instance"].asString();
    } else {
        url = remoteUrl;
    }

    // usually only one database is being served, so use this if unspecified
    if (instance.empty()) {
        std::set<std::string> dbs;
        nabu::client::getDatabases(url + "nabu/v1", dbs);
        if (dbs.size() == 1) // exactly one
            instance = *dbs.begin();
        else
            throw cor::Exception("Multiple database instances served at %s", url.getLiteral().c_str());
    }

    DatabasePtr remote(new client::Database(url + "/nabu/v1", instance));
    return remote;
}


DatabasePtr getEitherDatabase() {
    if (useRemote) {
        return getRemoteDatabase();
    }
    return getLocalDatabase();
}


void init(const std::vector<std::string> &args) {
    DatabaseImpPtr localImp(new DatabaseImp(args[0]));

    if (args.size() < 2) {
        throw cor::Exception("Bad args\n");
    }

    std::vector<unsigned int> periods;
    auto ii = args.begin();
    ii++; // go past path, the first argument
    for (; ii != args.end(); ii++) {
        std::istringstream iss(*ii);
        printf("parsing %s\n", ii->c_str());
        int period;
        iss >> period;
        periods.push_back(period);
        if (iss.bad() || iss.fail()) {
            throw("Bad time scheme specified");
        }
    }

    AddressResolver newAddressResolver = AddressResolver::singleDimension(periods);
    localImp->tryCreateNew(newAddressResolver);
}


namespace Clone {
void execute() {
    std::string instance;
    std::set<std::string> dbs;
    nabu::client::getDatabases(mUrl + "/nabu/v1", dbs);
    if (dbs.size() == 1) // exactly one
        instance = *dbs.begin();
    else {
        printf("Need to specify a source database instance (one of the following):\n");
        std::set<std::string>::const_iterator i = dbs.begin();
        for (; i != dbs.end(); i++)
            printf("   %s\n", i->c_str());
        return;
    }
    printf("Assuming source database instance '%s'\n", instance.c_str());

    cor::Url fullUrl = mUrl + "/nabu/v1";
    DatabasePtr remote(new client::Database(fullUrl, instance));

    if (mName.empty()) {
        mName = instance;
    }
    DatabaseImpPtr localImp(new DatabaseImp(cor::filesystem::CWD() + "/" + mName));
    localImp->clone(remote);

    Json::SafeJsonFile jsonFile(localImp->getFileNamer().getRoot() + "/" + localConfigFileName);
    jsonFile.load();
    jsonFile.mRoot["remote"]["url"] = mUrl;
    jsonFile.mRoot["remote"]["instance"] = instance;
    jsonFile.save();
}
}


void branchCreate(const std::vector<std::string> &args) {
    std::string branchName;
    std::string sourceBranch = "main";
    if (args.size() < 2)
        branchName = args[0];
    else
        sourceBranch = args[1];

    DatabasePtr db;
    if (useRemote) {
        db = getRemoteDatabase();
    } else {
        db = getLocalDatabase();
    }

    LabelPtr newBranch = db->createOrReturnBranch(branchName, sourceBranch);
    if (!newBranch)
        throw cor::Exception("Could not create '%s' from '%s'", branchName.c_str(), sourceBranch.c_str());
}


void branchDelete(const std::string &branch) {
    DatabasePtr db;
    if (useRemote) {
        db = getRemoteDatabase();
    } else {
        db = getLocalDatabase();
    }

    if (!db->deleteBranch(branch))
        throw cor::Exception("Could not delete branch '%s'", branch.c_str());
}


void branchList() {
    DatabasePtr db;
    if (useRemote) {
        db = getRemoteDatabase();
    } else {
        db = getLocalDatabase();
    }

    std::set<std::string> branches;
    db->getBranches(branches);

    printf("Branches:\n");
    for (auto branch: branches) {
        std::cout << branch << std::endl;
    }
}


void tagCreate(const std::vector<std::string> &args) {
    DatabasePtr db;
    if (useRemote) {
        db = getRemoteDatabase();
    } else {
        db = getLocalDatabase();
    }

    std::string branchName = "main";
    if (args.size() > 1)
        branchName = args[1];

    auto [isNew, newTag] = db->createTagOfBranchHead(args[0], branchName, false);
    if (!newTag)
        throw cor::Exception("Could not create tag '%s' on branch '%s'", args[0].c_str(), branchName.c_str());
}


void tagDelete(const std::string &tagName) {
    DatabasePtr db;
    if (useRemote) {
        db = getRemoteDatabase();
    } else {
        db = getLocalDatabase();
    }

    if (!db->deleteTag(tagName))
        throw cor::Exception("Could not delete tag '%s'", tagName.c_str());
}


void tagList() {
    DatabasePtr db = getEitherDatabase();

    std::set<std::string> tags;
    db->getTags(tags);
    if (tags.empty()) {
        printf("no snapshots exist\n");
        return;
    }

    printf("Snapshots:\n");
    for (auto tag: tags) {
        std::cout << tag << std::endl;
    }
}


void setRemote(const std::string &url) {
    DatabaseImpPtr localImp = getLocalDatabase();

    std::string instance;
    std::set<std::string> dbs;
    nabu::client::getDatabases(url + "/nabu/v1", dbs);
    if (dbs.size() == 1) // exactly one
        instance = *dbs.begin();
    else {
        printf("Need to specify a source database instance (one of the following):\n");
        std::set<std::string>::const_iterator i = dbs.begin();
        for (; i != dbs.end(); i++)
            printf("   %s\n", i->c_str());
        return;
    }
    printf("Assuming source database instance '%s'\n", instance.c_str());

    cor::Url fullUrl = url + "/nabu/v1";
    DatabasePtr remote(new client::Database(fullUrl, instance));
    if (remote->getFingerprint() != localImp->getFingerprint()) {
        throw cor::Exception("remote %s at %s is not related to local", instance.c_str(), url.c_str());
    }

    Json::SafeJsonFile jsonFile(rootOfCurrentNabu() + localConfigFileName);
    jsonFile.load();
    jsonFile.mRoot["remote"]["url"] = url;
    jsonFile.mRoot["remote"]["instance"] = instance;
    jsonFile.save();
}


void syncPull() {
    DatabaseImpPtr localImp = getLocalDatabase();
    DatabasePtr remote = getRemoteDatabase();

    CopyStats cs;
    const bool dontTrim = false;
    if (all) {
        cs = localImp->pullAll(remote, dontTrim);
    } else {
        std::set<std::string> branches;
        remote->getBranches(branches);
        for (auto branch: branches) {
            if (cor::globMatch(branch, branchName)) {
                printf("Pulling branch '%s'\n", branch.c_str());
                cs += localImp->pull(remote, branch);
            }
        }
    }

    std::cout << cs.print() << std::endl;
}


void syncPush() {
    DatabaseImpPtr localImp = getLocalDatabase();
    DatabasePtr remote = getRemoteDatabase();

    CopyStats cs;
    const bool dontTrim = false;
    if (all) {
        cs = localImp->pushAll(remote, dontTrim);
    } else {
        std::set<std::string> branches;
        remote->getBranches(branches);
        for (auto branch: branches) {
            if (cor::globMatch(branch, branchName)) {
                printf("Pushing branch '%s'\n", branch.c_str());
                cs += localImp->push(remote, branch);
            }
        }
    }

    std::cout << cs.print() << std::endl;
}


void dataExtents() {
    DatabasePtr database = getEitherDatabase();

    nabu::ColumnTable allColumns(nullptr);
    auto [isNew, branch] = database->getBranch(branchName);

    if (!branch) {
        throw cor::Exception("Could not get branch '%s'", branchName.c_str());
    }
    branch->getColumns(allColumns);
    for (auto ii = allColumns.begin(); ii != allColumns.end(); ++ii) {
        if (columnGlob.empty() || cor::globMatch(ii->first.getLiteral(), columnGlob)) {
            cor::TimeRange tr = branch->extents(ii->first, nabu::Label::eReadable);
            printf("%-60s %s\n", ii->first.getLiteral().c_str(), tr.print().c_str());
        }
    }
}


void deleteColumns() {
    DatabasePtr database = getEitherDatabase();

    nabu::ColumnTable allColumns(nullptr);
    auto [isNew, branch] = database->getBranch(branchName);

    if (!branch) {
        throw cor::Exception("Could not get branch '%s'", branchName.c_str());
    }
    branch->getColumns(allColumns);
    for (auto ii = allColumns.begin(); ii != allColumns.end(); ++ii) {
        if (cor::globMatch(ii->first.getLiteral(), columnGlob)) {
            cor::TimeRange tr = branch->extents(ii->first, nabu::Label::eReadable);


            char yesno = 'X';
            if (!force) {
                printf("delete column %s? (%s)\n", ii->first.getLiteral().c_str(), tr.print().c_str());
                std::cin >> yesno;
                if (std::cin.fail())
                    throw cor::Exception("Bad input");
            } else {
                printf("deleting %s (%s)\n", ii->first.getLiteral().c_str(), tr.print().c_str());
            }
            if (force || (yesno == 'y' || yesno == 'Y')) {
                branch->deleteColumn(ii->first);
            }
        }
    }
}
