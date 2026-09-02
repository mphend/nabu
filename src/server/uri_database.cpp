//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <mfcgi/exception.h>
#include <mfcgi/header.h>

#include <mcor/json_time.h>
#include <mcor/strutil.h>
#include <nabu/private_types.h>
#include <nabu_client/database.h>

#include "uri_database.h"

#include <mfcgi/json_parameters.h>

namespace nabu {


void ListDatabasesHandler::process(fcgi::Request &request,
                              const fcgi::KeyedFieldMap &keyedFields,
                              const fcgi::ParameterMap &parameters) {
    Json::Value v;
    v[(int) 0]; // force to array type
    cor::ObjectLocker ol;
    DatabaseMap::Iterator i = mDatabaseMap.begin(ol);
    for (int n = 0; i != mDatabaseMap.end(); i++, n++) {
        // XXX not transmitting online/offline status, just the name
        v[n] = i->first.c_str();
    }
    fcgi::Header responseHeader;
    request.reply(200, responseHeader, v);
}


void TimeoutHandler::process(fcgi::Request &request,
                        const fcgi::KeyedFieldMap &keyedFields,
                        const fcgi::ParameterMap &parameters) {
    Json::Value v = mTimeoutSeconds;

    fcgi::Header responseHeader;
    request.reply(200, responseHeader, v);
}


void DatabaseGetTags::process(fcgi::Request &request,
                         const fcgi::KeyedFieldMap &keyedFields,
                         const fcgi::ParameterMap &parameters) {
    std::set<std::string> tags;
    getDatabase(keyedFields)->getTags(tags);

    // create JSON array of tag names
    Json::Value vr;
    std::set<std::string>::const_iterator i = tags.begin();
    for (int n = 0; i != tags.end(); n++, i++) {
        vr[n] = *i;
    }

    fcgi::Header responseHeader;
    request.reply(200, responseHeader, vr);
}


void DatabaseCreateTagAtVersion::process(fcgi::Request &request,
                                    const fcgi::KeyedFieldMap &keyedFields,
                                    const fcgi::ParameterMap &parameters) {
    std::string tagName;
    try {
        tagName = keyedFields.at("tag_name");
    } catch (const cor::Exception &) {
        throw fcgi::Exception(400, "missing tag name");
    }

    cor::TimeRange limits = parameters.getTimeRange("limits");
    bool internal = parameters.getBool("internal");
    Version version;
    version.parse(parameters.getString("version"));

    auto [isNew, tag] = getDatabase(keyedFields)->createTagAtVersion(tagName, version, internal, limits);

    Json::Value v;
    if (tag) {
        tag->getVersion().toJson(v["version"]);
        v["isNew"] = isNew;
    } else {
        // XXX this should be impossible, I think
        printf("!!! DatabaseCreateTagAtVersion() -- Returning NULL tag!\n");
        Version().toJson(v["version"]);
        v["isNew"] = false;
    }

    fcgi::Header responseHeader;
    request.reply(200, responseHeader, v);
}


void DatabaseCreateTagFromTag::process(fcgi::Request &request,
                                  const fcgi::KeyedFieldMap &keyedFields,
                                  const fcgi::ParameterMap &parameters) {
    std::string tagName;
    try {
        tagName = keyedFields.at("tag_name");
    } catch (const cor::Exception &) {
        throw fcgi::Exception(400, "missing tag name");
    }

    cor::TimeRange limits = parameters.getTimeRange("limits");
    bool internal = parameters.getBool("internal");
    std::string sourceTag = parameters.getString("sourceTag");

    auto [isNew, tag] = getDatabase(keyedFields)->createTagFromTag(tagName, sourceTag, internal, limits);

    Json::Value v;
    if (tag) {
        tag->getVersion().toJson(v["version"]);
        v["isNew"] = isNew;
    } else {
        printf("!!! DatabaseCreateTagFromTag() -- Returning NULL tag!\n");
        Version().toJson(v["version"]);
        v["isNew"] = false;
    }

    fcgi::Header responseHeader;
    request.reply(200, responseHeader, v);
}


void DatabaseCreateTagOfBranchHead::process(fcgi::Request &request,
                                       const fcgi::KeyedFieldMap &keyedFields,
                                       const fcgi::ParameterMap &parameters) {
    std::string tagName;
    try {
        tagName = keyedFields.at("tag_name");
    } catch (const cor::Exception &) {
        throw fcgi::Exception(400, "missing tag name");
    }

    cor::TimeRange limits = parameters.getTimeRange("limits");
    bool internal = parameters.getBool("internal");
    std::string branchName = parameters.getString("branchName");

    auto [isNew, tag] = getDatabase(keyedFields)->createTagOfBranchHead(tagName, branchName, internal, limits);

    Json::Value v;
    if (tag) {
        tag->getVersion().toJson(v["version"]);
        v["isNew"] = isNew;
    } else {
        printf("!!! DatabaseCreateTagOfBranchHead() -- Returning NULL tag!\n");
        Version().toJson(v["version"]);
        v["isNew"] = false;
    }

    fcgi::Header responseHeader;
    request.reply(200, responseHeader, v);
}


void DatabaseGetTag::process(fcgi::Request &request,
                        const fcgi::KeyedFieldMap &keyedFields,
                        const fcgi::ParameterMap &parameters) {
    std::string tagName;
    try {
        tagName = keyedFields.at("tag_name");
    } catch (const cor::Exception &) {
        throw fcgi::Exception(400, "missing tag name");
    }

    TagPtr tag = getDatabase(keyedFields)->getTag(tagName);

    Json::Value v;
    if (tag)
        tag->getVersion().toJson(v);
    else {
        printf("!!! DatabaseGetTag() -- Returning NULL for %s!\n", tagName.c_str());
        Version().toJson(v);
    }

    fcgi::Header responseHeader;
    request.reply(200, responseHeader, v);
}


void DatabaseDeleteTag::process(fcgi::Request &request,
                           const fcgi::KeyedFieldMap &keyedFields,
                           const fcgi::ParameterMap &parameters) {
    std::string tagName;
    try {
        tagName = keyedFields.at("tag_name");
    } catch (const cor::Exception &) {
        throw fcgi::Exception(400, "missing tag name");
    }

    bool b = getDatabase(keyedFields)->deleteTag(tagName);

    fcgi::Header responseHeader;
    request.reply(200, responseHeader, b);
}


void DatabaseTrimTags::process(fcgi::Request &request,
                          const fcgi::KeyedFieldMap &keyedFields,
                          const fcgi::ParameterMap &parameters) {
    std::set<std::string> tagNames;
    Json::Value vIn = parameters.getJson("tags");

    if (!vIn.isNull() && !vIn.isArray())
        throw fcgi::Exception(400, "Expected JSON array payload");
    Json::Value::iterator i = vIn.begin();
    try {
        for (; i != vIn.end(); i++)
            tagNames.insert((*i).asString());
    } catch (...) {
        throw fcgi::Exception(400, "Expected tag names");
    }

    CopyStats r = getDatabase(keyedFields)->trimTags(tagNames);
    Json::Value vOut;
    r.toJson(vOut);

    fcgi::Header responseHeader;
    request.reply(200, responseHeader, vOut);
}


void DatabaseGetBranch::process(fcgi::Request &request,
                           const fcgi::KeyedFieldMap &keyedFields,
                           const fcgi::ParameterMap &parameters) {
    std::string branchName;
    try {
        branchName = keyedFields.at("branch_name");
    } catch (const cor::Exception &) {
        throw fcgi::Exception(400, "missing branch name");
    }

    BranchFlag flag = stringToBranchFlag(parameters.getString("flag"));
    auto [isNew, branch] = getDatabase(keyedFields)->getBranch(branchName, flag);

    // force to boolean
    Json::Value v;
    v["exists"] = (!!branch);
    v["isNew"] = isNew;

    fcgi::Header responseHeader;
    request.reply(200, responseHeader, v);
}


void DatabaseGetMain::process(fcgi::Request &request,
                         const fcgi::KeyedFieldMap &keyedFields,
                         const fcgi::ParameterMap &parameters) {
    auto [isNew, branch] = getDatabase(keyedFields)->getBranch(MetaKey::mainBranch(), eExists);

    // force to boolean
    Json::Value v = (!!branch);

    fcgi::Header responseHeader;
    request.reply(200, responseHeader, v);
}


void DatabaseGetBranches::process(fcgi::Request &request,
                             const fcgi::KeyedFieldMap &keyedFields,
                             const fcgi::ParameterMap &parameters) {
    std::set<std::string> branches;
    getDatabase(keyedFields)->getBranches(branches);

    // create JSON array of tag names
    Json::Value vr;
    std::set<std::string>::const_iterator i = branches.begin();
    for (int n = 0; i != branches.end(); n++, i++) {
        vr[n] = *i;
    }

    fcgi::Header responseHeader;
    request.reply(200, responseHeader, vr);
}


void DatabaseCreateBranch::process(fcgi::Request &request,
                              const fcgi::KeyedFieldMap &keyedFields,
                              const fcgi::ParameterMap &parameters) {
    std::string branchName;
    try {
        branchName = keyedFields.at("branch_name");
    } catch (const cor::Exception &) {
        throw fcgi::Exception(400, "missing branch name");
    }

    std::string originBranchName = parameters.getString("origin", MetaKey::mainBranch());

    std::string problem;
    if (!FileNamer::validateLabelName(branchName, problem)) {
        throw fcgi::Exception(400, "illegal branch name, '%s': %s", branchName.c_str(), problem.c_str());
    }

    getDatabase(keyedFields)->createBranch(branchName, originBranchName);

    fcgi::Header responseHeader;
    request.reply(200, responseHeader);
}


void DatabaseCreateBranchFromTag::process(fcgi::Request &request,
                                     const fcgi::KeyedFieldMap &keyedFields,
                                     const fcgi::ParameterMap &parameters) {
    std::string branchName;
    try {
        branchName = keyedFields.at("branch_name");
    } catch (const cor::Exception &) {
        throw fcgi::Exception(400, "missing branch name");
    }

    std::string problem;
    if (!FileNamer::validateLabelName(branchName, problem)) {
        throw fcgi::Exception(400, "illegal branch name, '%s': %s", branchName.c_str(), problem.c_str());
    }

    std::string originTagName = parameters.getString("sourceTag");

    getDatabase(keyedFields)->createBranchFromTag(branchName, originTagName);

    fcgi::Header responseHeader;
    request.reply(200, responseHeader);
}


void DatabaseDeleteBranch::process(fcgi::Request &request,
                              const fcgi::KeyedFieldMap &keyedFields,
                              const fcgi::ParameterMap &parameters) {
    std::string branchName;
    try {
        branchName = keyedFields.at("branch_name");
    } catch (const cor::Exception &) {
        throw fcgi::Exception(400, "missing branch name");
    }

    bool b = getDatabase(keyedFields)->deleteBranch(branchName);

    fcgi::Header responseHeader;
    request.reply(200, responseHeader, b);
}


void DatabaseTrimBranches::process(fcgi::Request &request,
                              const fcgi::KeyedFieldMap &keyedFields,
                              const fcgi::ParameterMap &parameters) {
    Json::Value vIn = parameters.getJson("branches");

    std::set<std::string> branchNames;
    if (!vIn.isArray())
        throw fcgi::Exception(400, "Expected JSON array payload");
    Json::Value::iterator i = vIn.begin();
    try {
        for (; i != vIn.end(); i++)
            branchNames.insert((*i).asString());
    } catch (...) {
        throw fcgi::Exception(400, "Expected branch names");
    }

    CopyStats r = getDatabase(keyedFields)->trimBranches(branchNames);
    Json::Value vOut;
    r.toJson(vOut);

    fcgi::Header responseHeader;
    request.reply(200, responseHeader, vOut);
}


void DatabaseVersionInUse::process(fcgi::Request &request,
                              const fcgi::KeyedFieldMap &keyedFields,
                              const fcgi::ParameterMap &parameters) {
    nabu::TableAddress ta;
    Json::Value v = parameters.getJson("tableAddress");
    ta.fromJson(v);

    bool inUse = getDatabase(keyedFields)->versionInUse(ta);

    Json::Value vr = inUse;
    fcgi::Header responseHeader;
    request.reply(200, responseHeader, vr);
}


void DatabaseGetUnusedVersions::process(fcgi::Request &request,
                                   const fcgi::KeyedFieldMap &keyedFields,
                                   const fcgi::ParameterMap &parameters) {
    nabu::TableAddress ta;

    ta.fromJson(parameters.getJson("address"));

    // payload is a metadata table of the versions at ta at the client
    Json::Value jv;

    request.getReader().read(jv);
    nabu::MetaDataMap diff(new nabu::MetaDataMapImp);

    diff->fromJson(jv);
    getDatabase(keyedFields)->getUnusedVersions(ta, diff);

    // reply is the versions trimmed
    jv = Json::Value(); // clear
    diff->toJson(jv);

    fcgi::Header responseHeader;
    request.reply(200, responseHeader, jv);
}


void DatabaseWriteFile::process(fcgi::Request &request,
                           const fcgi::KeyedFieldMap &keyedFields,
                           const fcgi::ParameterMap &parameters) {
    MetaKey column;
    column.parse(parameters.getString("column"), '_');

    TimePath path;
    path.parse(parameters.getString("path"), '_');

    Version version;
    version.parse(parameters.getString("version"));

    TableAddress ta(column, path, version);
    FileType fileType = stringToFileType(parameters.getString("type"));

    size_t size = parameters.getInteger("size");

    std::vector<unsigned char> data(size);
    size_t n = request.getReader().read((char *) data.data(), data.size());
    if (n != size) {
        // should be impossible
        printf("DatabaseWriteFile() -- size = %jd but %jd bytes read from payload\n", (intmax_t)size, (intmax_t)n);
    }

    getDatabase(keyedFields)->writeFile(data, ta, fileType);

    fcgi::Header responseHeader;
    request.reply(200, responseHeader);
}


void DatabaseReadFile::process(fcgi::Request &request,
                          const fcgi::KeyedFieldMap &keyedFields,
                          const fcgi::ParameterMap &parameters) {
    MetaKey column;
    column.parse(parameters.getString("column"), ':');

    TimePath path;
    path.parse(parameters.getString("path"), ':');

    Version version;
    version.parse(parameters.getString("version"));

    TableAddress ta(column, path, version);
    FileType fileType = stringToFileType(parameters.getString("type"));

    std::vector<unsigned char> data;
    getDatabase(keyedFields)->readFile(data, ta, fileType);

    fcgi::Header responseHeader;
    request.reply(200, responseHeader, data);
}


void DatabaseGetMetadata::process(fcgi::Request &request,
                             const fcgi::KeyedFieldMap &keyedFields,
                             const fcgi::ParameterMap &parameters) {
}


void DatabasePersistMetadata::process(fcgi::Request &request,
                                 const fcgi::KeyedFieldMap &keyedFields,
                                 const fcgi::ParameterMap &parameters) {
}


void DatabaseGetPeriods::process(fcgi::Request &request,
                            const fcgi::KeyedFieldMap &keyedFields,
                            const fcgi::ParameterMap &parameters) {
    std::vector<unsigned int> tp = getDatabase(keyedFields)->getPeriods();
    Json::Value v;
    for (unsigned int i = 0; i < tp.size(); i++)
        v[i] = tp[i];

    fcgi::Header responseHeader;
    request.reply(200, responseHeader, v);
}


void DatabaseGetFingerprint::process(fcgi::Request &request,
                                const fcgi::KeyedFieldMap &keyedFields,
                                const fcgi::ParameterMap &parameters) {
    Json::Value v = getDatabase(keyedFields)->getFingerprint().string();

    fcgi::Header responseHeader;
    request.reply(200, responseHeader, v);
}


void DatabaseCreateAccess::process(fcgi::Request &request,
                              const fcgi::KeyedFieldMap &keyedFields,
                              const fcgi::ParameterMap &parameters) {
    std::string branchName;
    try {
        branchName = keyedFields.at("branch_name");
    } catch (const cor::Exception &) {
        throw fcgi::Exception(400, "missing branch name");
    }

    cor::TimeRange tr = parameters.getTimeRange("timerange");
    AccessType accessType = stringToAccessType(parameters.getString("type"));

    AccessPtr newAccess = getDatabase(keyedFields)->createAccess(branchName, tr, accessType);
    if (!newAccess)
        throw fcgi::Exception(404, "no such branch or tag");

    mAccessCache.put(newAccess->getHandle().string(), newAccess, "", NULL, &mIopCache);
    Json::Value newUuid = newAccess->getHandle().string();

    bool ready = newAccess->open(0);

    fcgi::Header responseHeader;
    request.reply(ready ? 200 : 202, responseHeader, newUuid);
}


void DatabaseCreateTagAccess::process(fcgi::Request &request,
                                 const fcgi::KeyedFieldMap &keyedFields,
                                 const fcgi::ParameterMap &parameters) {
    std::string tagName;
    try {
        tagName = keyedFields.at("tag_name");
    } catch (const cor::Exception &) {
        throw fcgi::Exception(400, "missing tag name");
    }

    cor::TimeRange tr = parameters.getTimeRange("limits");

    AccessPtr newAccess = getDatabase(keyedFields)->createTagAccess(tagName, tr);
    if (!newAccess)
        throw fcgi::Exception(404, "no such tag '%s'", tagName.c_str());

    mAccessCache.put(newAccess->getHandle().string(), newAccess, "", NULL, &mIopCache);
    Json::Value newUuid = newAccess->getHandle().string();

    bool ready = newAccess->open(0);

    fcgi::Header responseHeader;
    request.reply(ready ? 200 : 202, responseHeader, newUuid);
}


void DatabaseWaitForGarbageEmpty::process(fcgi::Request &request,
                                     const fcgi::KeyedFieldMap &keyedFields,
                                     const fcgi::ParameterMap &parameters) {
    getDatabase(keyedFields)->waitForGarbageEmpty();

    fcgi::Header responseHeader;
    request.reply(200, responseHeader);
}


} // end namespace
