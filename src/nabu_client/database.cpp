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
#include "iop.h"
#include "label.h"

#include "database.h"

#include "mcor/json_time.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {
namespace client {
void getDatabases(const cor::Url &url, std::set<std::string> &instances) {
    try {
        http::Request rq;
        http::ParameterMap p;
        http::RequestPtr response = rq.get(url + "/databases", p);
        response->assertNonErrorCode();

        http::JsonPtr v = response->getJsonPtr();
        if (!v->isArray())
            throw cor::Exception("Expected an Array");
        Json::ValueIterator i = v->begin();
        for (; i != v->end(); i++) {
            instances.insert((*i).asString());
        }
    } catch (const std::exception &err) {
        printf("URL = %s\n", (url + "/databases").getLiteral().c_str());
        throw cor::Exception("getDatabases() -- %s", err.what());
        throw err;
    }
}


Database::Database(const cor::Url &url, const std::string &instanceName) : nabu::Database(url),
                                                                           mInstance(instanceName) {
}


Database::~Database() {
}


void Database::getTags(std::set<std::string> &tags) {
    DEBUG_LOCAL("Database(client)::GetTags%s\n", "");
    try {
        http::Request rq;

        http::ParameterMap p;

        http::RequestPtr response = rq.get(mUrl +
                                           "/database/" + getInstanceName() +
                                           "/tags/", p);
        response->assertNonErrorCode();

        // convert JSON into strings

        // DEFENSIVE!
        http::JsonPtr v = response->getJsonPtr();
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


std::pair<bool, nabu::LabelPtr> Database::createTagAtVersion(const std::string &tagName,
                                                           const Version &version,
                                                           bool internal,
                                                           const cor::TimeRange &limits) {
    DEBUG_LOCAL("Database(client)::createTagAtVersion %s\n", tagName.c_str());
    try {
        http::Request rq;

        http::ParameterMap p;
        p.setBool("internal", internal);
        p.setTimeRange("limits", limits);
        p.setString("version", version.getLiteral());

        http::RequestPtr response = rq.put(mUrl +
                                           "/database/" + getInstanceName() +
                                           "/create_tag_at_version/" + tagName, p);
        response->assertNonErrorCode();

        bool isNew = response->getJson()["isNew"].asBool();

        return {isNew, LabelPtr(new nabu::client::Label(*this, tagName, eTag, version))};
    } catch (const std::exception &err) {
        throw cor::Exception("Database::createTagAtVersion() -- %s", err.what());
        throw err;
    }
}


std::pair<bool, nabu::LabelPtr> Database::createTagFromTag(const std::string &tagName,
                                                         const std::string &sourceTagName,
                                                         bool internal,
                                                         const cor::TimeRange &limits) {
    DEBUG_LOCAL("Database(client)::createTagFromTag %s\n", tagName.c_str());
    try {
        http::Request rq;

        http::ParameterMap p;
        p.setBool("internal", internal);
        p.setTimeRange("limits", limits);
        p.setString("sourceTag", sourceTagName);

        http::RequestPtr response = rq.post(mUrl +
                                            "/database/" + getInstanceName() +
                                            "/tag_tag/" + tagName, p);
        response->assertNonErrorCode();
        Version v;
        bool isNew;
        {
            Json::Value jv;
            response->getJson(jv);
            v.fromJson(jv["version"]);
            isNew = jv["isNew"].asBool();
        }
        if (!v.valid())
            return {false, LabelPtr()}; // no such tag

        return {isNew, LabelPtr(new nabu::client::Label(*this, tagName, eTag, v))};
    } catch (const std::exception &err) {
        throw cor::Exception("Database::createTagFromTag() -- %s", err.what());
        throw err;
    }
}


std::pair<bool, nabu::LabelPtr> Database::createTagOfBranchHead(const std::string &tagName,
                                                              const std::string &branchName,
                                                              bool internal,
                                                              const cor::TimeRange &limits) {
    DEBUG_LOCAL("Database(client)::createTagOfBranchHead %s\n", branchName.c_str());
    try {
        http::Request rq;

        http::ParameterMap p;

        p.setBool("internal", internal);
        p.setTimeRange("limits", limits);
        p.setString("branchName", branchName);

        http::RequestPtr response = rq.put(mUrl +
                                           "/database/" + getInstanceName() +
                                           "/create_tag_of_branch_head/" + tagName, p);
        response->assertNonErrorCode();
        Version v;
        bool isNew;
        {
            Json::Value jv;
            response->getJson(jv);
            v.fromJson(jv["version"]);
            isNew = jv["isNew"].asBool();
        }
        if (!v.valid())
            return {false, LabelPtr()}; // no such branch

        return {isNew, LabelPtr(new nabu::client::Label(*this, tagName, eTag, v))};
    } catch (const std::exception &err) {
        throw cor::Exception("Database::createTagOfBranchHead() -- %s", err.what());
        throw err;
    }
}


std::shared_ptr<nabu::Label> Database::getTag(const std::string &tagName) {
    DEBUG_LOCAL("Database(client)::GetTag %s\n", tagName.c_str());
    try {
        http::Request rq;

        http::ParameterMap p;

        http::RequestPtr response = rq.get(mUrl +
                                           "/database/" + getInstanceName() +
                                           "/tag/" + tagName, p);
        response->assertNonErrorCode();
        Version v;
        {
            Json::Value jv;
            response->getJson(jv);
            v.fromJson(jv);
        }
        if (!v.valid())
            return LabelPtr(); // no such tag

        return LabelPtr(new nabu::client::Label(*this, tagName, eTag, v));
    } catch (const std::exception &err) {
        throw cor::Exception("Database::GetTag() -- %s", err.what());
        throw err;
    }
}


// 'timeout' is accepted only to satisfy Database's interface -- the
// actual drain/timeout semantics (see cor::RWLock::writeLock(int))
// happen server-side, inside the server's own local DatabaseImp; it is
// not yet forwarded over the wire (left for later work, e.g. M6's
// server-side ResourceCache<Label>).
bool Database::deleteTag(const std::string &tagName, int /*timeout*/) {
    DEBUG_LOCAL("Database(client)::DeleteTag %s\n", tagName.c_str());
    try {
        http::Request rq;
        http::ParameterMap p;

        http::RequestPtr response = rq.Delete(mUrl +
                                              "/database/" + getInstanceName() +
                                              "/tag/" + tagName, p);
        response->assertNonErrorCode();

        return response->getJson().asBool();
    } catch (const std::exception &err) {
        throw cor::Exception("Database::GetTag() -- %s", err.what());
        throw err;
    }
}


CopyStats Database::trimTags(const std::set<std::string> &tagSet, int /*timeout*/) {
    DEBUG_LOCAL("Database(client)::trimTags%s\n", "");
    try {
        http::Request rq;
        http::ParameterMap p;

        // convert set of strings into JSON object
        Json::Value send;
        std::set<std::string>::const_iterator i = tagSet.begin();
        for (; i != tagSet.end(); i++)
            send.append(*i);

        p.setJson("tags", send);
        http::RequestPtr response = rq.post(mUrl +
                                            "/database/" + getInstanceName() +
                                            "/trim_tags/", p);
        response->assertNonErrorCode();

        CopyStats r;
        r.fromJson(response->getJson());
        return r;
    } catch (const std::exception &err) {
        throw cor::Exception("Database::trimTags() -- %s", err.what());
        throw err;
    }
}


std::pair<bool, nabu::LabelPtr> Database::getBranch(const std::string &branchName, BranchFlag flag) {
    DEBUG_LOCAL("Database(client)::getBranch %s\n", branchName.c_str());
    try {
        http::Request rq;
        http::ParameterMap p;
        p.setString("flag", branchFlagToString(flag));

        http::RequestPtr response = rq.get(mUrl +
                                           "/database/" + getInstanceName() +
                                           "/branch/" + branchName, p);
        response->assertNonErrorCode();

        bool isNew = response->getJson()["isNew"].asBool();
        if (response->getJson()["exists"].asBool())
            return {isNew, LabelPtr(new nabu::client::Label(*this, branchName, eBranch))};
        return {false, LabelPtr()}; // no such branch
    } catch (const std::exception &err) {
        throw cor::Exception("Database::getBranch() -- %s", err.what());
    }
}


nabu::LabelPtr Database::getMain() {
    auto [isNew, main] = getBranch(nabu::mainBranchName());
    return main;
}


void Database::getBranches(std::set<std::string> &branches) {
    DEBUG_LOCAL("Database(client)::GetBranches%s\n", "");
    try {
        http::Request rq;

        http::ParameterMap p;

        http::RequestPtr response = rq.get(mUrl +
                                           "/database/" + getInstanceName() +
                                           "/branches/", p);
        response->assertNonErrorCode();
        Json::Value jv;
        response->getJson(jv);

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


nabu::LabelPtr Database::createOrReturnBranch(const std::string &branchName, const std::string &originBranch) {
    DEBUG_LOCAL("Database(client)::CreateBranch %s\n", branchName.c_str());
    try {
        http::Request rq;

        http::ParameterMap p;
        p.setString("origin", originBranch);

        http::RequestPtr response = rq.post(mUrl +
                                            "/database/" + getInstanceName() +
                                            "/branch/" + branchName, p);
        response->assertNonErrorCode();

        return LabelPtr(new nabu::client::Label(*this, branchName, eBranch));
    } catch (const std::exception &err) {
        throw cor::Exception("Database::CreateBranch() -- %s", err.what());
    }
}


nabu::LabelPtr Database::createBranchFromTag(const std::string &newBranchName,
                                              const std::string &tagName) {
    DEBUG_LOCAL("Database(client)::CreateBranchFromTag %s\n", tagName.c_str());
    try {
        http::Request rq;

        http::ParameterMap p;

        {
            Json::Value jv;
            jv["sourceTag"] = tagName;
        }
        http::RequestPtr response = rq.post(mUrl +
                                            "/database/" + getInstanceName() +
                                            "/branch_tag/" + newBranchName, p);
        response->assertNonErrorCode();

        return LabelPtr(new nabu::client::Label(*this, newBranchName, eBranch));
    } catch (const std::exception &err) {
        throw cor::Exception("Database::CreateBranchFromTag() -- %s", err.what());
    }
}


bool Database::deleteBranch(const std::string &branchName, int /*timeout*/) {
    DEBUG_LOCAL("Database(client)::DeleteBranch %s\n", branchName.c_str());
    try {
        http::Request rq;

        http::ParameterMap p;
        http::RequestPtr response = rq.Delete(mUrl +
                                              "/database/" + getInstanceName() +
                                              "/branch/" + branchName, p);
        response->assertNonErrorCode();
        return response->getJson().asBool();
    } catch (const std::exception &err) {
        throw cor::Exception("Database::DeleteBranch() -- %s", err.what());
    }
}


CopyStats Database::trimBranches(const std::set<std::string> &branchSet, int /*timeout*/) {
    DEBUG_LOCAL("Database(client)::trimBranches%s\n", "");
    try {
        http::Request rq;

        http::ParameterMap p;

        Json::Value jv;
        std::set<std::string>::const_iterator i = branchSet.begin();
        for (; i != branchSet.end(); ++i) {
            jv.append(*i);
        }
        p.setJson("branches", jv);

        http::RequestPtr response = rq.post(mUrl +
                                            "/database/" + getInstanceName() +
                                            "/trim_branches", p);
        response->assertNonErrorCode();

        CopyStats r;
        r.fromJson(response->getJson());
        return r;
    } catch (const std::exception &err) {
        throw cor::Exception("Database::trimBranches() -- %s", err.what());
    }
}


nabu::AccessPtr Database::createAccess(const std::string &branchName,
                                       const cor::BigNumberRange &timeRange,
                                       AccessType type) {
    DEBUG_LOCAL("Database(client)::CreateAccess %s\n", branchName.c_str());
    try {
        http::ParameterMap p;

        p.setTimeRange("timerange", timeRange);
        p.setString("type", accessTypeToString(type));

        http::Request rq;

        http::RequestPtr response = rq.post(mUrl +
                                            "/database/" + getInstanceName() +
                                            "/branch/" + branchName +
                                            "/access", p);
        muuid::uuid handle;

        if (response->code() < 300) {
            handle.set(response->getJson().asString());
        }

        response->assertNonErrorCode();

        auto [isNew, branch] = getBranch(branchName);
        nabu::AccessPtr r = nabu::AccessPtr(new Access(branch, handle, type, timeRange));
        return r;
    } catch (const std::exception &err) {
        throw cor::Exception("Database::CreateAccess() -- %s", err.what());
    }
}


nabu::AccessPtr Database::createTagAccess(const std::string &branchName,
                                          const cor::BigNumberRange &timeRange) {
    DEBUG_LOCAL("Database(client)::CreateTagAccess %s\n", branchName.c_str());
    try {
        http::ParameterMap p;
        if (timeRange.first().isOrdinary())
            p.setTime("start", timeRange.first());
        if (timeRange.final().isOrdinary())
            p.setTime("end", timeRange.final());

        http::Request rq;
        http::RequestPtr response = rq.post(mUrl +
                                            "/database/" + getInstanceName() +
                                            "/branch/" + branchName +
                                            "/access_tag", p);
        muuid::uuid handle;

        if (response->code() < 300) {
            handle.set(response->getJson().asString());
        }

        response->assertNonErrorCode();

        auto [isNew, branch] = getBranch(branchName);
        nabu::AccessPtr r = nabu::AccessPtr(new Access(branch, handle, eRead, timeRange));
        return r;
    } catch (const std::exception &err) {
        throw cor::Exception("Database::CreateTagAccess() -- %s", err.what());
    }
}


bool Database::versionInUse(const NodeAddress &nodeAddress) {
    DEBUG_LOCAL("Database(client)::VersionInUse %s\n", nodeAddress.getLiteral().c_str());
    try {
        http::ParameterMap p;
        http::Request rq;

        // encode tableAddress as JSON in body
        Json::Value v;
        nodeAddress.toJson(v);
        p.setJson("tableAddress", v);

        http::RequestPtr response = rq.get(mUrl +
                                           "/database/" + getInstanceName() +
                                           "/version_in_use", p);

        response->assertNonErrorCode();

        return response->getJson().asBool();
    } catch (const std::exception &err) {
        throw cor::Exception("Database::VersionInUse() -- %s", err.what());
    }
}


void Database::getUnusedVersions(const NodeAddress &ta, MetaDataMap diffs) {
    DEBUG_LOCAL("Database(client)::GetUnusedVersions %s\n", ta.getLiteral().c_str());
    try {
        http::ParameterMap p;
        {
            Json::Value v;
            ta.toJson(v);
            p.setJson("address", v);
        }

        http::Request rq;
        {
            Json::Value jv;
            //printf("sent:\n%s\n", diffs->print().c_str());
            diffs->toJson(jv);
            //std::cout << "(as JSON): " << jv << std::endl;
            rq.setJson(jv);
        }

        http::RequestPtr response = rq.post(mUrl +
                                            "/database/" + getInstanceName() +
                                            "/unused_versions", p);

        response->assertNonErrorCode();

        // response is the MetaDataMap with diffs trimmed
        {
            Json::Value jv;
            response->getJson(jv);
            diffs->fromJson(jv);
        }
    } catch (const std::exception &err) {
        throw cor::Exception("Database::GetUnusedVersions() -- %s", err.what());
    }
}


void Database::writeFile(const std::vector<unsigned char> &data,
                         const NodeAddress &tableAddress,
                         FileType fileType) {
    DEBUG_LOCAL("Database(client)::WriteFile %s\n", tableAddress.getLiteral().c_str());
    try {
        http::ParameterMap p;
        p.setString("column", tableAddress.getColumn().getLiteral());
        p.setString("path", tableAddress.getTimePath().getLiteral('_'));
        p.setString("version", tableAddress.getVersion().getLiteral());
        p.setString("type", fileTypeToString(fileType));
        p.setInteger("size", data.size());

        http::Request rq;
        rq.setBinary(data);
        http::RequestPtr response = rq.post(mUrl +
                                            "/database/" + getInstanceName() +
                                            "/file", p);

        response->assertNonErrorCode();
    } catch (const std::exception &err) {
        throw cor::Exception("Database::WriteFile() -- %s", err.what());
    }
}


void Database::readFile(std::vector<unsigned char> &data,
                        const NodeAddress &tableAddress,
                        FileType fileType) const {
    DEBUG_LOCAL("Database(client)::ReadFile %s\n", tableAddress.getLiteral().c_str());
    try {
        http::ParameterMap p;
        p.setString("column", tableAddress.getColumn().getLiteral());
        p.setString("path", tableAddress.getTimePath().getLiteral(':'));
        p.setString("version", tableAddress.getVersion().getLiteral());
        p.setString("type", fileTypeToString(fileType));

        http::Request rq;
        http::RequestPtr response = rq.get(mUrl +
                                           "/database/" + getInstanceName() +
                                           "/file", p);
        response->assertNonErrorCode();

        data = response->getBinary();
    } catch (const std::exception &err) {
        throw cor::Exception("Database::ReadFile() -- %s", err.what());
    }
}


bool Database::getMetadata(MetaDataMap metaDataMap, const NodeAddress &ta) const {
    DEBUG_LOCAL("Database(client)::GetMetadata %s\n", ta.getLiteral().c_str());
    try {
        http::BinaryPtr data(new http::Binary);
        readFile(*data, ta, eMetaData);

        if (data->empty())
            return false;

        std::string doc(data->begin(), data->end());
        metaDataMap->loadDocument(doc, ta.getLayer(), (size_t) ta.getKind(), ta.getColumn().getLiteral());

        return true;
    } catch (const std::exception &err) {
        throw cor::Exception("Database::GetMetadata() -- %s", err.what());
    }
}


bool Database::getDirectory(Directory directory, const NodeAddress &ta) const {
    DEBUG_LOCAL("Database(client)::GetDirectory %s\n", ta.getLiteral().c_str());
    try {
        http::BinaryPtr data(new http::Binary);
        readFile(*data, ta, eColumnMap);

        if (data->empty())
            return false;

        std::string doc(data->begin(), data->end());
        directory->loadDocument(doc, ta.getLayer(), (size_t) ta.getKind());

        return true;
    } catch (const std::exception &err) {
        throw cor::Exception("Database::GetDirectory() -- %s", err.what());
    }
}


void Database::persistDirectory(Directory directory, const NodeAddress &ta) const {
    DEBUG_LOCAL("Database(client)::PersistDirectory %s\n", ta.getLiteral().c_str());
    try {
        http::ParameterMap p;
        p.setString("column", ta.getColumn().getLiteral());
        p.setString("path", ta.getTimePath().getLiteral('_'));
        p.setString("version", ta.getVersion().getLiteral());
        p.setString("type", fileTypeToString(eColumnMap));

        http::Request rq;
        std::string s;
        directory->persistDocument(s, ta.getLayer(), (size_t) ta.getKind());
        rq.setText(s);
        http::RequestPtr response = rq.post(mUrl +
                                            "/database/" + getInstanceName() +
                                            "/persistmetadata", p);
        response->assertNonErrorCode();
    } catch (const std::exception &err) {
        throw cor::Exception("Database::PersistDirectory() -- %s", err.what());
    }
}


void Database::persistMetadata(MetaDataMap metaDataMap, const NodeAddress &ta) const {
    DEBUG_LOCAL("Database(client)::PersistMetadata %s\n", ta.getLiteral().c_str());
    try {
        http::ParameterMap p;
        p.setString("column", ta.getColumn().getLiteral());
        p.setString("path", ta.getTimePath().getLiteral('_'));
        p.setString("version", ta.getVersion().getLiteral());
        p.setString("type", fileTypeToString(eMetaData));

        http::Request rq;
        std::string s;
        metaDataMap->persistDocument(s, ta.getLayer(), (size_t) ta.getKind(), ta.getColumn().getLiteral());
        rq.setText(s);

        http::RequestPtr response = rq.post(mUrl +
                                            "/database/" + getInstanceName() +
                                            "/persistmetadata", p);
        response->assertNonErrorCode();
    } catch (const std::exception &err) {
        throw cor::Exception("Database::PersistMetadata() -- %s", err.what());
    }
}


std::vector<unsigned int> Database::getDefaultPeriods() const {
    DEBUG_LOCAL("Database(client)::GetPeriods %s\n", "");
    try {
        http::ParameterMap p;
        http::Request rq;
        http::RequestPtr response = rq.get(mUrl +
                                           "/database/" + getInstanceName() +
                                           "/periods", p);
        response->assertNonErrorCode();

        http::JsonPtr v = response->getJsonPtr();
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


muuid::uuid Database::getFingerprint() const {
    DEBUG_LOCAL("Database(client)::GetFingerprint %s\n", "");
    try {
        http::ParameterMap p;
        http::Request rq;
        http::RequestPtr response = rq.get(mUrl +
                                           "/database/" + getInstanceName() +
                                           "/fingerprint", p);
        response->assertNonErrorCode();

        muuid::uuid r;
        r.set(response->getJson().asString());

        return r;
    } catch (const std::exception &err) {
        throw cor::Exception("Database::GetFingerprint() -- %s", err.what());
    }
}


int Database::getTimeout() {
    DEBUG_LOCAL("Database(client)::getTimeout %s\n", "");
    try {
        http::ParameterMap p;
        http::Request rq;
        http::RequestPtr response = rq.get(mUrl +
                                           "/policy/timeout", p);
        response->assertNonErrorCode();

        http::JsonPtr v = response->getJsonPtr();
        if (v->isDouble())
            return v->asDouble();
        return v->asInt();
    } catch (const std::exception &err) {
        throw cor::Exception("Database::DeleteColumn() -- %s", err.what());
    }
}


void Database::waitForGarbageEmpty() {
    DEBUG_LOCAL("Database(client)::WaitForGarbageEmpty %s\n", "");
    try {
        http::ParameterMap p;
        http::Request rq;

        http::RequestPtr response = rq.post(mUrl +
                                            "/database/" + getInstanceName() +
                                            "/wait_for_garbage_empty", p);
        response->assertNonErrorCode();
    } catch (const std::exception &err) {
        throw cor::Exception("Database::WaitForGarbageEmpty() -- %s", err.what());
    }
}


} // end namespaces
}
