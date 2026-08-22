//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <interweb/request.h>
#include <mcor/json_config.h>
#include <mcor/strutil.h>
#include <mcor/url.h>

#include "access.h"
#include "branch.h"
#include "iop.h"
#include "tag.h"

#include "database.h"

#include "mcor/json_time.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {
namespace client {
void
getDatabases(const cor::Url &url, std::set<std::string> &instances) {
    try {
        http::Request rq;
        http::ParameterMap p;
        http::RequestPtr response = rq.Get(url + "/databases", p);
        response->AssertNonErrorCode();

        http::JsonPtr v = response->GetJsonPtr();
        if (!v->isArray())
            throw cor::Exception("Expected an Array");
        Json::ValueIterator i = v->begin();
        for (; i != v->end(); i++) {
            instances.insert((*i).asString());
        }
    } catch (const std::exception &err) {
        printf("URL = %s\n", (url + "/databases").getLiteral().c_str());
        throw cor::Exception("GetDatabases() -- %s", err.what());
        throw err;
    }
}


Database::Database(const cor::Url &url, const std::string &instanceName) : nabu::Database(url),
                                                                           mInstance(instanceName) {
}


Database::~Database() {
}


void
Database::getTags(std::set<std::string> &tags) {
    DEBUG_LOCAL("Database(client)::GetTags%s\n", "");
    try {
        http::Request rq;

        http::ParameterMap p;

        http::RequestPtr response = rq.Get(mUrl +
                                           "/database/" + getInstanceName() +
                                           "/tags/", p);
        response->AssertNonErrorCode();

        // convert JSON into strings

        // DEFENSIVE!
        http::JsonPtr v = response->GetJsonPtr();
        if (!v->isNull() && !v->isArray())
            throw cor::Exception("expected Array response");

        Json::ValueIterator i = v->begin();
        for (; i != v->end(); i++) {
            std::string s = (*i).asString();
            tags.insert(s);
        }
    } catch (const std::exception &err) {
        throw cor::Exception("Database::GetTags() -- %s", err.what());
        throw err;
    }
}


std::pair<bool, nabu::TagPtr>
Database::createTagAtVersion(const std::string &tagName,
                             const Version &version,
                             bool internal,
                             const cor::TimeRange &limits) {
    DEBUG_LOCAL("Database(client)::createTagAtVersion %s\n", tagName.c_str());
    try {
        http::Request rq;

        http::ParameterMap p;
        p.SetBool("internal", internal);
        p.SetTimeRange("limits", limits);
        p.SetString("version", version.GetLiteral());

        http::RequestPtr response = rq.Put(mUrl +
                                           "/database/" + getInstanceName() +
                                           "/create_tag_at_version/" + tagName, p);
        response->AssertNonErrorCode();

        bool isNew = response->GetJson()["isNew"].asBool();

        return {isNew, TagPtr(new nabu::client::Tag(*this, tagName, version))};
    } catch (const std::exception &err) {
        throw cor::Exception("Database::createTagAtVersion() -- %s", err.what());
        throw err;
    }
}


std::pair<bool, nabu::TagPtr>
Database::createTagFromTag(const std::string &tagName,
                           const std::string &sourceTagName,
                           bool internal,
                           const cor::TimeRange &limits) {
    DEBUG_LOCAL("Database(client)::createTagFromTag %s\n", tagName.c_str());
    try {
        http::Request rq;

        http::ParameterMap p;
        p.SetBool("internal", internal);
        p.SetTimeRange("limits", limits);
        p.SetString("sourceTag", sourceTagName);

        http::RequestPtr response = rq.Post(mUrl +
                                            "/database/" + getInstanceName() +
                                            "/tag_tag/" + tagName, p);
        response->AssertNonErrorCode();
        Version v;
        bool isNew;
        {
            Json::Value jv;
            response->GetJson(jv);
            v.fromJson(jv["version"]);
            isNew = jv["isNew"].asBool();
        }
        if (!v.Valid())
            return {false, TagPtr()}; // no such tag

        return {isNew, TagPtr(new nabu::client::Tag(*this, tagName, v))};
    } catch (const std::exception &err) {
        throw cor::Exception("Database::createTagFromTag() -- %s", err.what());
        throw err;
    }
}


std::pair<bool, nabu::TagPtr>
Database::createTagOfBranchHead(const std::string &tagName,
                                const std::string &branchName,
                                bool internal,
                                const cor::TimeRange &limits) {
    DEBUG_LOCAL("Database(client)::createTagOfBranchHead %s\n", branchName.c_str());
    try {
        http::Request rq;

        http::ParameterMap p;

        p.SetBool("internal", internal);
        p.SetTimeRange("limits", limits);
        p.SetString("branchName", branchName);

        http::RequestPtr response = rq.Put(mUrl +
                                           "/database/" + getInstanceName() +
                                           "/create_tag_of_branch_head/" + tagName, p);
        response->AssertNonErrorCode();
        Version v;
        bool isNew;
        {
            Json::Value jv;
            response->GetJson(jv);
            v.fromJson(jv["version"]);
            isNew = jv["isNew"].asBool();
        }
        if (!v.Valid())
            return {false, TagPtr()}; // no such branch

        return {isNew, TagPtr(new nabu::client::Tag(*this, tagName, v))};
    } catch (const std::exception &err) {
        throw cor::Exception("Database::createTagOfBranchHead() -- %s", err.what());
        throw err;
    }
}


std::shared_ptr<nabu::Tag>
Database::getTag(const std::string &tagName) {
    DEBUG_LOCAL("Database(client)::GetTag %s\n", tagName.c_str());
    try {
        http::Request rq;

        http::ParameterMap p;

        http::RequestPtr response = rq.Get(mUrl +
                                           "/database/" + getInstanceName() +
                                           "/tag/" + tagName, p);
        response->AssertNonErrorCode();
        Version v;
        {
            Json::Value jv;
            response->GetJson(jv);
            v.fromJson(jv);
        }
        if (!v.Valid())
            return TagPtr(); // no such tag

        return TagPtr(new nabu::client::Tag(*this, tagName, v));
    } catch (const std::exception &err) {
        throw cor::Exception("Database::GetTag() -- %s", err.what());
        throw err;
    }
}


bool
Database::deleteTag(const std::string &tagName) {
    DEBUG_LOCAL("Database(client)::DeleteTag %s\n", tagName.c_str());
    try {
        http::Request rq;
        http::ParameterMap p;

        http::RequestPtr response = rq.Delete(mUrl +
                                              "/database/" + getInstanceName() +
                                              "/tag/" + tagName, p);
        response->AssertNonErrorCode();

        return response->GetJson().asBool();
    } catch (const std::exception &err) {
        throw cor::Exception("Database::GetTag() -- %s", err.what());
        throw err;
    }
}


CopyStats
Database::trimTags(const std::set<std::string> &tagSet) {
    DEBUG_LOCAL("Database(client)::trimTags%s\n", "");
    try {
        http::Request rq;
        http::ParameterMap p;

        // convert set of strings into JSON object
        Json::Value send;
        std::set<std::string>::const_iterator i = tagSet.begin();
        for (; i != tagSet.end(); i++)
            send.append(*i);

        p.SetJson("tags", send);
        http::RequestPtr response = rq.Post(mUrl +
                                            "/database/" + getInstanceName() +
                                            "/trim_tags/", p);
        response->AssertNonErrorCode();

        CopyStats r;
        r.fromJson(response->GetJson());
        return r;
    } catch (const std::exception &err) {
        throw cor::Exception("Database::trimTags() -- %s", err.what());
        throw err;
    }
}


std::pair<bool, nabu::BranchPtr>
Database::getBranch(const std::string &branchName, BranchFlag flag) {
    DEBUG_LOCAL("Database(client)::getBranch %s\n", branchName.c_str());
    try {
        http::Request rq;
        http::ParameterMap p;
        p.SetString("flag", branchFlagToString(flag));

        http::RequestPtr response = rq.Get(mUrl +
                                           "/database/" + getInstanceName() +
                                           "/branch/" + branchName, p);
        response->AssertNonErrorCode();

        bool isNew = response->GetJson()["isNew"].asBool();
        if (response->GetJson()["exists"].asBool())
            return {isNew, BranchPtr(new nabu::client::Branch(*this, branchName))};
        return {false, BranchPtr()}; // no such branch
    } catch (const std::exception &err) {
        throw cor::Exception("Database::getBranch() -- %s", err.what());
    }
}


nabu::BranchPtr
Database::getMain() {
    auto [isNew, main] = getBranch(nabu::MetaKey::MainBranch());
    return main;
}


void
Database::getBranches(std::set<std::string> &branches) {
    DEBUG_LOCAL("Database(client)::GetBranches%s\n", "");
    try {
        http::Request rq;

        http::ParameterMap p;

        http::RequestPtr response = rq.Get(mUrl +
                                           "/database/" + getInstanceName() +
                                           "/branches/", p);
        response->AssertNonErrorCode();
        Json::Value jv;
        response->GetJson(jv);

        branches.clear();
        if (jv.empty())
            return; // no branches

        if (!jv.isNull() && !jv.isArray())
            throw cor::Exception("Database(client)::GetBranches() -- expected Array");
        Json::Value::iterator i = jv.begin();
        for (; i != jv.end(); i++) {
            branches.insert((*i).asString());
        }
    } catch (const std::exception &err) {
        throw cor::Exception("Database::GetBranches() -- %s", err.what());
    }
}


nabu::BranchPtr
Database::createBranch(const std::string &branchName, const std::string &originBranch) {
    DEBUG_LOCAL("Database(client)::CreateBranch %s\n", branchName.c_str());
    try {
        http::Request rq;

        http::ParameterMap p;
        p.SetString("origin", originBranch);

        http::RequestPtr response = rq.Post(mUrl +
                                            "/database/" + getInstanceName() +
                                            "/branch/" + branchName, p);
        response->AssertNonErrorCode();

        return BranchPtr(new nabu::client::Branch(*this, branchName));
    } catch (const std::exception &err) {
        throw cor::Exception("Database::CreateBranch() -- %s", err.what());
    }
}


nabu::BranchPtr
Database::createBranchFromTag(const std::string &newBranchName,
                              const std::string &tagName) {
    DEBUG_LOCAL("Database(client)::CreateBranchFromTag %s\n", tagName.c_str());
    try {
        http::Request rq;

        http::ParameterMap p;

        {
            Json::Value jv;
            jv["sourceTag"] = tagName;
        }
        http::RequestPtr response = rq.Post(mUrl +
                                            "/database/" + getInstanceName() +
                                            "/branch_tag/" + newBranchName, p);
        response->AssertNonErrorCode();

        return BranchPtr(new nabu::client::Branch(*this, newBranchName));
    } catch (const std::exception &err) {
        throw cor::Exception("Database::CreateBranchFromTag() -- %s", err.what());
    }
}


bool
Database::deleteBranch(const std::string &branchName) {
    DEBUG_LOCAL("Database(client)::DeleteBranch %s\n", branchName.c_str());
    try {
        http::Request rq;

        http::ParameterMap p;
        http::RequestPtr response = rq.Delete(mUrl +
                                              "/database/" + getInstanceName() +
                                              "/branch/" + branchName, p);
        response->AssertNonErrorCode();
        return response->GetJson().asBool();
    } catch (const std::exception &err) {
        throw cor::Exception("Database::DeleteBranch() -- %s", err.what());
    }
}


CopyStats
Database::trimBranches(const std::set<std::string> &branchSet) {
    DEBUG_LOCAL("Database(client)::trimBranches%s\n", "");
    try {
        http::Request rq;

        http::ParameterMap p;

        Json::Value jv;
        std::set<std::string>::const_iterator i = branchSet.begin();
        for (; i != branchSet.end(); ++i) {
            jv.append(*i);
        }
        p.SetJson("branches", jv);

        http::RequestPtr response = rq.Post(mUrl +
                                            "/database/" + getInstanceName() +
                                            "/trim_branches", p);
        response->AssertNonErrorCode();

        CopyStats r;
        r.fromJson(response->GetJson());
        return r;
    } catch (const std::exception &err) {
        throw cor::Exception("Database::trimBranches() -- %s", err.what());
    }
}


nabu::AccessPtr
Database::createAccess(const std::string &branchName,
                       const cor::TimeRange &timeRange,
                       AccessType type) {
    DEBUG_LOCAL("Database(client)::CreateAccess %s\n", branchName.c_str());
    try {
        http::ParameterMap p;

        p.SetTimeRange("timerange", timeRange);
        p.SetString("type", accessTypeToString(type));

        http::Request rq;

        http::RequestPtr response = rq.Post(mUrl +
                                            "/database/" + getInstanceName() +
                                            "/branch/" + branchName +
                                            "/access", p);
        muuid::uuid handle;

        if (response->Code() < 300) {
            handle.set(response->GetJson().asString());
        }

        response->AssertNonErrorCode();

        auto [isNew, branch] = getBranch(branchName);
        nabu::AccessPtr r = nabu::AccessPtr(new Access(branch, handle, type, timeRange));
        return r;
    } catch (const std::exception &err) {
        throw cor::Exception("Database::CreateAccess() -- %s", err.what());
    }
}


nabu::AccessPtr
Database::createTagAccess(const std::string &branchName,
                          const cor::TimeRange &timeRange) {
    DEBUG_LOCAL("Database(client)::CreateTagAccess %s\n", branchName.c_str());
    try {
        http::ParameterMap p;
        if (timeRange.first().isOrdinary())
            p.SetTime("start", timeRange.first());
        if (timeRange.final().isOrdinary())
            p.SetTime("end", timeRange.final());

        http::Request rq;
        http::RequestPtr response = rq.Post(mUrl +
                                            "/database/" + getInstanceName() +
                                            "/branch/" + branchName +
                                            "/access_tag", p);
        muuid::uuid handle;

        if (response->Code() < 300) {
            handle.set(response->GetJson().asString());
        }

        response->AssertNonErrorCode();

        auto [isNew, branch] = getBranch(branchName);
        nabu::AccessPtr r = nabu::AccessPtr(new Access(branch, handle, eRead, timeRange));
        return r;
    } catch (const std::exception &err) {
        throw cor::Exception("Database::CreateTagAccess() -- %s", err.what());
    }
}


bool
Database::versionInUse(const TableAddress &nodeAddress) {
    DEBUG_LOCAL("Database(client)::VersionInUse %s\n", nodeAddress.GetLiteral().c_str());
    try {
        http::ParameterMap p;
        http::Request rq;

        // encode tableAddress as JSON in body
        Json::Value v;
        nodeAddress.toJson(v);
        p.SetJson("tableAddress", v);

        http::RequestPtr response = rq.Get(mUrl +
                                           "/database/" + getInstanceName() +
                                           "/version_in_use", p);

        response->AssertNonErrorCode();

        return response->GetJson().asBool();
    } catch (const std::exception &err) {
        throw cor::Exception("Database::VersionInUse() -- %s", err.what());
    }
}


void
Database::getUnusedVersions(const TableAddress &ta, MetaDataMap diffs) {
    DEBUG_LOCAL("Database(client)::GetUnusedVersions %s\n", ta.GetLiteral().c_str());
    try {
        http::ParameterMap p;
        {
            Json::Value v;
            ta.toJson(v);
            p.SetJson("address", v);
        }

        http::Request rq;
        {
            Json::Value jv;
            //printf("sent:\n%s\n", diffs->print().c_str());
            diffs->toJson(jv);
            //std::cout << "(as JSON): " << jv << std::endl;
            rq.SetJson(jv);
        }

        http::RequestPtr response = rq.Post(mUrl +
                                            "/database/" + getInstanceName() +
                                            "/unused_versions", p);

        response->AssertNonErrorCode();

        // response is the MetaDataMap with diffs trimmed
        {
            Json::Value jv;
            response->GetJson(jv);
            diffs->fromJson(jv);
        }
    } catch (const std::exception &err) {
        throw cor::Exception("Database::GetUnusedVersions() -- %s", err.what());
    }
}


void
Database::writeFile(const std::vector<unsigned char> &data,
                    const TableAddress &tableAddress,
                    FileType fileType) {
    DEBUG_LOCAL("Database(client)::WriteFile %s\n", tableAddress.GetLiteral().c_str());
    try {
        http::ParameterMap p;
        p.SetString("column", tableAddress.GetColumn().GetLiteral('_'));
        p.SetString("path", tableAddress.GetTimePath().GetLiteral('_'));
        p.SetString("version", tableAddress.GetVersion().GetLiteral());
        p.SetString("type", FileTypeToString(fileType));
        p.SetInteger("size", data.size());

        http::Request rq;
        rq.SetBinary(data);
        http::RequestPtr response = rq.Post(mUrl +
                                            "/database/" + getInstanceName() +
                                            "/file", p);

        response->AssertNonErrorCode();
    } catch (const std::exception &err) {
        throw cor::Exception("Database::WriteFile() -- %s", err.what());
    }
}


void
Database::readFile(std::vector<unsigned char> &data,
                   const TableAddress &tableAddress,
                   FileType fileType) const {
    DEBUG_LOCAL("Database(client)::ReadFile %s\n", tableAddress.GetLiteral().c_str());
    try {
        http::ParameterMap p;
        p.SetString("column", tableAddress.GetColumn().GetLiteral(':'));
        p.SetString("path", tableAddress.GetTimePath().GetLiteral(':'));
        p.SetString("version", tableAddress.GetVersion().GetLiteral());
        p.SetString("type", FileTypeToString(fileType));

        http::Request rq;
        http::RequestPtr response = rq.Get(mUrl +
                                           "/database/" + getInstanceName() +
                                           "/file", p);
        response->AssertNonErrorCode();

        data = response->GetBinary();
    } catch (const std::exception &err) {
        throw cor::Exception("Database::ReadFile() -- %s", err.what());
    }
}


bool
Database::getMetadata(MetaDataMap metaDataMap, const TableAddress &ta) const {
    DEBUG_LOCAL("Database(client)::GetMetadata %s\n", ta.GetLiteral().c_str());
    try {
        http::BinaryPtr data(new http::Binary);
        readFile(*data, ta, eMetaData);

        if (data->empty())
            return false;

        std::string doc(data->begin(), data->end());
        metaDataMap->loadDocument(doc);

        return true;
    } catch (const std::exception &err) {
        throw cor::Exception("Database::GetMetadata() -- %s", err.what());
    }
}


void
Database::persistMetadata(MetaDataMap metaDataMap, const TableAddress &ta) const {
    DEBUG_LOCAL("Database(client)::PersistMetadata %s\n", ta.GetLiteral().c_str());
    try {
        http::ParameterMap p;
        p.SetString("column", ta.GetColumn().GetLiteral('_'));
        p.SetString("path", ta.GetTimePath().GetLiteral('_'));
        p.SetString("version", ta.GetVersion().GetLiteral());
        p.SetString("type", FileTypeToString(eMetaData));

        http::Request rq;
        std::string s;
        metaDataMap->persistDocument(s);
        rq.SetText(s);

        http::RequestPtr response = rq.Post(mUrl +
                                            "/database/" + getInstanceName() +
                                            "/persistmetadata", p);
        response->AssertNonErrorCode();
    } catch (const std::exception &err) {
        throw cor::Exception("Database::PersistMetadata() -- %s", err.what());
    }
}


std::vector<unsigned int>
Database::getPeriods() const {
    DEBUG_LOCAL("Database(client)::GetPeriods %s\n", "");
    try {
        http::ParameterMap p;
        http::Request rq;
        http::RequestPtr response = rq.Get(mUrl +
                                           "/database/" + getInstanceName() +
                                           "/periods", p);
        response->AssertNonErrorCode();

        http::JsonPtr v = response->GetJsonPtr();
        if (!v->isArray())
            throw cor::Exception("expected Array response");

        std::vector<unsigned int> r;
        r.resize(v->size());
        for (int i = 0; i < v->size(); i++)
            r[i] = (*v)[i].asUInt();

        return r;
    } catch (const std::exception &err) {
        throw cor::Exception("Database::GetPeriods() -- %s", err.what());
    }
}


muuid::uuid
Database::getFingerprint() const {
    DEBUG_LOCAL("Database(client)::GetFingerprint %s\n", "");
    try {
        http::ParameterMap p;
        http::Request rq;
        http::RequestPtr response = rq.Get(mUrl +
                                           "/database/" + getInstanceName() +
                                           "/fingerprint", p);
        response->AssertNonErrorCode();

        muuid::uuid r;
        r.set(response->GetJson().asString());

        return r;
    } catch (const std::exception &err) {
        throw cor::Exception("Database::GetFingerprint() -- %s", err.what());
    }
}


int
Database::getTimeout() {
    DEBUG_LOCAL("Database(client)::GetTimeout %s\n", "");
    try {
        http::ParameterMap p;
        http::Request rq;
        http::RequestPtr response = rq.Get(mUrl +
                                           "/policy/timeout", p);
        response->AssertNonErrorCode();

        http::JsonPtr v = response->GetJsonPtr();
        if (v->isDouble())
            return v->asDouble();
        return v->asInt();
    } catch (const std::exception &err) {
        throw cor::Exception("Database::DeleteColumn() -- %s", err.what());
    }
}


void
Database::waitForGarbageEmpty() {
    DEBUG_LOCAL("Database(client)::WaitForGarbageEmpty %s\n", "");
    try {
        http::ParameterMap p;
        http::Request rq;

        http::RequestPtr response = rq.Post(mUrl +
                                            "/database/" + getInstanceName() +
                                            "/wait_for_garbage_empty", p);
        response->AssertNonErrorCode();
    } catch (const std::exception &err) {
        throw cor::Exception("Database::WaitForGarbageEmpty() -- %s", err.what());
    }
}
} // end namespaces
}
