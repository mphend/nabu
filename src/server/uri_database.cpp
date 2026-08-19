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


void
ListDatabasesHandler::Process(fcgi::Request& request,
                        const fcgi::KeyedFieldMap& keyedFields,
                        const fcgi::ParameterMap& parameters)
{
    Json::Value v;
    v[(int)0];  // force to array type
    cor::ObjectLocker ol;
    DatabaseMap::Iterator i = mDatabaseMap.Begin(ol);
    for (int n = 0; i != mDatabaseMap.End(); i++, n++)
    {
        // XXX not transmitting online/offline status, just the name
        v[n] = i->first.c_str();
    }
    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, v);
}


void
TimeoutHandler::Process(fcgi::Request& request,
                        const fcgi::KeyedFieldMap& keyedFields,
                        const fcgi::ParameterMap& parameters)
{
    Json::Value v = mTimeoutSeconds;

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, v);
}

void
DatabaseGetTags::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    std::set<std::string> tags;
    GetDatabase(keyedFields)->GetTags(tags);

    // create JSON array of tag names
    Json::Value vr;
    std::set<std::string>::const_iterator i = tags.begin();
    for (int n = 0; i != tags.end(); n++, i++)
    {
        vr[n] = *i;
    }

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, vr);
}


void
DatabaseCreateTagAtVersion::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    std::string tagName;
    try {
        tagName = keyedFields.at("tag_name");
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(400, "missing tag name");
    }

    cor::TimeRange limits =  parameters.GetTimeRange("limits");
    bool internal = parameters.GetBool("internal");
    Version version;
    version.Parse(parameters.GetString("version"));

    auto [isNew, tag] = GetDatabase(keyedFields)->createTagAtVersion(tagName, version, internal, limits);

    Json::Value v;
    if (tag) {
        tag->GetVersion().ToJson(v["version"]);
        v["isNew"] = isNew;
    }
    else
    {
        // XXX this should be impossible, I think
        printf("!!! DatabaseCreateTagAtVersion() -- Returning NULL tag!\n");
        Version().ToJson(v["version"]);
        v["isNew"] = false;
    }

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, v);
}


void
DatabaseCreateTagFromTag::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    std::string tagName;
    try {
        tagName = keyedFields.at("tag_name");
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(400, "missing tag name");
    }

    cor::TimeRange limits =  parameters.GetTimeRange("limits");
    bool internal = parameters.GetBool("internal");
    std::string sourceTag = parameters.GetString("sourceTag");

    auto [isNew, tag] = GetDatabase(keyedFields)->createTagFromTag(tagName, sourceTag, internal, limits);

    Json::Value v;
    if (tag) {
        tag->GetVersion().ToJson(v["version"]);
        v["isNew"] = isNew;
    }
    else
    {
        printf("!!! DatabaseCreateTagFromTag() -- Returning NULL tag!\n");
        Version().ToJson(v["version"]);
        v["isNew"] = false;
    }

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, v);
}


void
DatabaseCreateTagOfBranchHead::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    std::string tagName;
    try {
        tagName = keyedFields.at("tag_name");
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(400, "missing tag name");
    }

    cor::TimeRange limits =  parameters.GetTimeRange("limits");
    bool internal = parameters.GetBool("internal");
    std::string branchName = parameters.GetString("branchName");

    auto [isNew, tag] = GetDatabase(keyedFields)->createTagOfBranchHead(tagName, branchName, internal, limits);

    Json::Value v;
    if (tag) {
        tag->GetVersion().ToJson(v["version"]);
        v["isNew"] = isNew;
    }
    else
    {
        printf("!!! DatabaseCreateTagOfBranchHead() -- Returning NULL tag!\n");
        Version().ToJson(v["version"]);
        v["isNew"] = false;
    }

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, v);
}


void
DatabaseGetTag::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    std::string tagName;
    try {
        tagName = keyedFields.at("tag_name");
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(400, "missing tag name");
    }

    TagPtr tag = GetDatabase(keyedFields)->GetTag(tagName);

    Json::Value v;
    if (tag)
        tag->GetVersion().ToJson(v);
    else
    {
        printf("!!! DatabaseGetTag() -- Returning NULL for %s!\n", tagName.c_str());
        Version().ToJson(v);
    }

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, v);
}


void
DatabaseDeleteTag::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    std::string tagName;
    try {
        tagName = keyedFields.at("tag_name");
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(400, "missing tag name");
    }

    bool b = GetDatabase(keyedFields)->DeleteTag(tagName);

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, b);
}


void
DatabaseTrimTags::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    std::set<std::string> tagNames;
    Json::Value vIn = parameters.GetJson("tags");

    if (!vIn.isNull() && !vIn.isArray())
        throw fcgi::Exception(400, "Expected JSON array payload");
    Json::Value::iterator i = vIn.begin();
    try
    {
        for (; i != vIn.end(); i++)
            tagNames.insert((*i).asString());
    }
    catch (...)
    {
        throw fcgi::Exception(400, "Expected tag names");
    }

    CopyStats r = GetDatabase(keyedFields)->trimTags(tagNames);
    Json::Value vOut;
    r.toJson(vOut);

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, vOut);
}


void
DatabaseGetBranch::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    std::string branchName;
    try {
        branchName = keyedFields.at("branch_name");
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(400, "missing branch name");
    }

    BranchFlag flag = StringToBranchFlag(parameters.GetString("flag"));
    auto [isNew, branch] = GetDatabase(keyedFields)->getBranch(branchName, flag);

    // force to boolean
    Json::Value v;
    v["exists"] = (!!branch);
    v["isNew"] = isNew;

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, v);
}


void
DatabaseGetMain::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    auto [isNew, branch] = GetDatabase(keyedFields)->getBranch(MetaKey::MainBranch(), eExists);

    // force to boolean
    Json::Value v = (!!branch);

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, v);
}


void
DatabaseGetBranches::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    std::set<std::string> branches;
    GetDatabase(keyedFields)->GetBranches(branches);

    // create JSON array of tag names
    Json::Value vr;
    std::set<std::string>::const_iterator i = branches.begin();
    for (int n = 0; i != branches.end(); n++, i++)
    {
        vr[n] = *i;
    }

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, vr);
}


void
DatabaseCreateBranch::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    std::string branchName;
    try {
        branchName = keyedFields.at("branch_name");
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(400, "missing branch name");
    }

    std::string originBranchName = parameters.GetString("origin", MetaKey::MainBranch());

    std::string problem;
    if (!FileNamer::ValidateLabelName(branchName, problem))
    {
        throw fcgi::Exception(400, "illegal branch name, '%s': %s", branchName.c_str(), problem.c_str());
    }

    GetDatabase(keyedFields)->CreateBranch(branchName, originBranchName);

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader);
}


void
DatabaseCreateBranchFromTag::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    std::string branchName;
    try {
        branchName = keyedFields.at("branch_name");
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(400, "missing branch name");
    }

    std::string problem;
    if (!FileNamer::ValidateLabelName(branchName, problem))
    {
        throw fcgi::Exception(400, "illegal branch name, '%s': %s", branchName.c_str(), problem.c_str());
    }

    std::string originTagName = parameters.GetString("sourceTag");

    GetDatabase(keyedFields)->CreateBranchFromTag(branchName, originTagName);

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader);
}


void
DatabaseDeleteBranch::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    std::string branchName;
    try {
        branchName = keyedFields.at("branch_name");
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(400, "missing branch name");
    }

    bool b = GetDatabase(keyedFields)->DeleteBranch(branchName);

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, b);
}


void
DatabaseTrimBranches::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    Json::Value vIn = parameters.GetJson("branches");

    std::set<std::string> branchNames;
    if (!vIn.isArray())
        throw fcgi::Exception(400, "Expected JSON array payload");
    Json::Value::iterator i = vIn.begin();
    try
    {
        for (; i != vIn.end(); i++)
            branchNames.insert((*i).asString());
    }
    catch (...)
    {
        throw fcgi::Exception(400, "Expected branch names");
    }

    CopyStats r = GetDatabase(keyedFields)->trimBranches(branchNames);
    Json::Value vOut;
    r.toJson(vOut);

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, vOut);
}


void
DatabaseVersionInUse::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    nabu::TableAddress ta;
    Json::Value v = parameters.GetJson("tableAddress");
    ta.FromJson(v);

    bool inUse = GetDatabase(keyedFields)->VersionInUse(ta);

    Json::Value vr = inUse;
    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, vr);
}


void
DatabaseGetUnusedVersions::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    nabu::TableAddress ta;

    ta.FromJson(parameters.GetJson("address"));

    // payload is a metadata table of the versions at ta at the client
    Json::Value jv;

    request.GetReader().Read(jv);
    nabu::MetaDataMap diff(new nabu::MetaDataMapImp);

    diff->FromJson(jv);
    GetDatabase(keyedFields)->GetUnusedVersions(ta, diff);

    // reply is the versions trimmed
    jv = Json::Value(); // clear
    diff->ToJson(jv);

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, jv);
}


void
DatabaseWriteFile::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    MetaKey column;
    column.Parse(parameters.GetString("column"), '_');

    TimePath path;
    path.Parse(parameters.GetString("path"), '_');

    Version version;
    version.Parse(parameters.GetString("version"));

    TableAddress ta(column, path, version);
    FileType fileType = StringToFileType(parameters.GetString("type"));

    size_t size = parameters.GetInteger("size");

    std::vector<unsigned char> data(size);
    size_t n = request.GetReader().read((char*)data.data(), data.size());
    if (n != size)
    {
        // should be impossible
        printf("DatabaseWriteFile() -- size = %ld but %ld bytes read from payload\n", size, n);
    }

    GetDatabase(keyedFields)->WriteFile(data, ta, fileType);

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader);
}


void
DatabaseReadFile::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    MetaKey column;
    column.Parse(parameters.GetString("column"), ':');

    TimePath path;
    path.Parse(parameters.GetString("path"), ':');

    Version version;
    version.Parse(parameters.GetString("version"));

    TableAddress ta(column, path, version);
    FileType fileType = StringToFileType(parameters.GetString("type"));

    std::vector<unsigned char> data;
    GetDatabase(keyedFields)->ReadFile(data, ta, fileType);

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, data);
}


void
DatabaseGetMetadata::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
}


void
DatabasePersistMetadata::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
}


void
DatabaseGetPeriods::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    std::vector<unsigned int> tp = GetDatabase(keyedFields)->GetPeriods();
    Json::Value v;
    for (int i = 0; i < tp.size(); i++)
        v[i] = tp[i];

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, v);
}


void
DatabaseGetFingerprint::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    Json::Value v = GetDatabase(keyedFields)->GetFingerprint().string();

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, v);
}


void
DatabaseCreateAccess::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    std::string branchName;
    try {
        branchName = keyedFields.at("branch_name");
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(400, "missing branch name");
    }

    cor::TimeRange tr = parameters.GetTimeRange("timerange");
    AccessType accessType = StringToAccessType(parameters.GetString("type"));

    AccessPtr newAccess = GetDatabase(keyedFields)->CreateAccess(branchName, tr, accessType);
    if (!newAccess)
        throw fcgi::Exception(404, "no such branch or tag");

    mAccessCache.Put(newAccess->getHandle().string(), newAccess, "", NULL, &mIopCache);
    Json::Value newUuid = newAccess->getHandle().string();

    bool ready = newAccess->open(0);

    fcgi::Header responseHeader;
    request.Reply(ready ? 200 : 202, responseHeader, newUuid);
}


void
DatabaseCreateTagAccess::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    std::string tagName;
    try {
        tagName = keyedFields.at("tag_name");
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(400, "missing tag name");
    }

    cor::TimeRange tr = parameters.GetTimeRange("limits");

    AccessPtr newAccess = GetDatabase(keyedFields)->CreateTagAccess(tagName, tr);
    if (!newAccess)
        throw fcgi::Exception(404, "no such tag '%s'", tagName.c_str());

    mAccessCache.Put(newAccess->getHandle().string(), newAccess, "", NULL, &mIopCache);
    Json::Value newUuid = newAccess->getHandle().string();

    bool ready = newAccess->open(0);

    fcgi::Header responseHeader;
    request.Reply(ready ? 200 : 202, responseHeader, newUuid);
}


void
DatabaseWaitForGarbageEmpty::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    GetDatabase(keyedFields)->WaitForGarbageEmpty();

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader);
}

} // end namespace
