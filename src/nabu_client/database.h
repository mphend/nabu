//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <nabu/database.h>
#include <nabu/interface_types.h>
#include <nabu/branch.h>
#include <nabu/tag.h>

#include <mcor/url.h>

namespace nabu {
namespace client {

/** Function getDatabases
 *
 *  Queries the server to find the set of databases being served
 */
void
getDatabases(const cor::Url& url, std::set<std::string>& instances);


/** class Database : a proxy to a remote database
 *
 */
class Database : public nabu::Database
{
public:
    // url is where the server is; instanceName is the specific database
    // that is being referenced at the server
    //     url is "http://dasi.nabu.cpidatalab.com/nabu/v1", for instance
    //     instanceName is "mag_data"
    Database(const cor::Url& url, const std::string& instanceName);
    virtual ~Database();

    const std::string& getInstanceName() const { return mInstance; }

    std::string getDescriptiveLiteral() const
    {
        return mUrl.getLiteral() + "/"  + getInstanceName();
    }

    // ---- Tags
    void getTags(std::set<std::string>& tags);
    std::pair<bool, std::shared_ptr<nabu::Tag>> createTagAtVersion(const std::string& tagName,
        const Version& version,
        bool internal,
        const cor::TimeRange& limits = cor::TimeRange(cor::Time::negativeInf(), cor::Time::positiveInf()));
    std::pair<bool, std::shared_ptr<nabu::Tag>> createTagFromTag(const std::string& tagName,
        const std::string& sourceTagName,
        bool internal,
        const cor::TimeRange& limits = cor::TimeRange(cor::Time::negativeInf(), cor::Time::positiveInf()));
    // create the tag at head of given branch; if tag already exists, then
    // it is returned without change.
    std::pair<bool, std::shared_ptr<nabu::Tag>> createTagOfBranchHead(const std::string& tagName,
       const std::string& branchName,
       bool internal,
       const cor::TimeRange& limits = cor::TimeRange(cor::Time::negativeInf(), cor::Time::positiveInf()));
    // return the given Tag; if no such tag exists, object will be false
    std::shared_ptr<nabu::Tag> getTag(const std::string& tagName);
    // delete the tag of the given name; returns whether tag was found.
    // This puts the root of the tag in the garbage, which will result
    // in all files unique to the tag being deleted.
    bool deleteTag(const std::string& tagName);
    // remove all tags from this that are not in tagSet
    CopyStats trimTags(const std::set<std::string>& tagSet);


    // ---- Branches
    std::pair<bool, std::shared_ptr<nabu::Branch>> getBranch(const std::string& branchName, BranchFlag flag = eExists);
    std::shared_ptr<nabu::Branch> getMain();
    void getBranches(std::set<std::string>& branches);
    std::shared_ptr<nabu::Branch> createBranch(const std::string& newBranchName,
        const std::string& originBranch = mainBranchName());
    std::shared_ptr<nabu::Branch> createBranchFromTag(const std::string& newBranchName,
        const std::string& tagName);
    bool deleteBranch(const std::string& branchName);
    // remove all branches from this that are not in branchSet
    CopyStats trimBranches(const std::set<std::string>& branchSet);


    nabu::AccessPtr createAccess(const std::string& branchName,
                                   const cor::BigNumberRange& timeRange,
                                   AccessType type);
    nabu::AccessPtr createTagAccess(const std::string& branchName,
                                   const cor::BigNumberRange& timeRange);

    bool versionInUse(const TableAddress& nodeAddress);

    void waitForGarbageEmpty();

    // remove from diffs every entry that exists there but not in the
    // MetaDataMap addressed at ta; used for synchronizing two database
    // instances
    void getUnusedVersions(const TableAddress& ta, MetaDataMap diffs);

    void writeFile(const std::vector<unsigned char>& data,
                           const TableAddress& tableAddress,
                           FileType fileType);
    void readFile(std::vector<unsigned char>& data,
                          const TableAddress& tableAddress,
                          FileType fileType) const;

    bool getMetadata(MetaDataMap metaDataMap, const TableAddress& ta) const;
    void persistMetadata(MetaDataMap metaDataMap, const TableAddress& ta) const;

    bool getColumnMap(ColumnHashMap columnHashMap, const TableAddress& ta) const;
    void persistColumnMap(ColumnHashMap columnHashMap, const TableAddress& ta) const;

    std::vector<unsigned int> getPeriods() const;
    muuid::uuid getFingerprint() const;

    // return number of seconds for IOOperationPtr and Access timeout
    int getTimeout();

protected:
    const std::string mInstance;
};


/** class DuplicateTag : duplicates a tag
 */
class DuplicateTag
{
public:
    DuplicateTag(const cor::Url& url) : mUrl(url) {}
    virtual ~DuplicateTag() {}

    void Duplicate(const std::string& existingTagName, const std::string& newTagName);

protected:
    const cor::Url mUrl;
};


/** class DeleteTag : deletes a tag
 */
class DeleteTag
{
public:
    DeleteTag(const cor::Url& url) : mUrl(url) {}
    virtual ~DeleteTag() {}

    void Delete(const std::string& tagName);

protected:
    const cor::Url mUrl;
};


}
}

