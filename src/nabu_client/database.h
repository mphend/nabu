//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#ifndef GICM_NABU_CLIENT_NABU_PROXY_H
#define GICM_NABU_CLIENT_NABU_PROXY_H

#include <nabu/database.h>
#include <nabu/interface_types.h>
#include <nabu/branch.h>
#include <nabu/tag.h>

#include <mcor/url.h>

namespace nabu {
namespace client {

/** Function GetDatabases
 *
 *  Queries the server to find the set of databases being served
 */
void
GetDatabases(const cor::Url& url, std::set<std::string>& instances);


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

    const std::string& GetInstanceName() const { return mInstance; }

    std::string GetDescriptiveLiteral() const
    {
        return mUrl.GetLiteral() + "/"  + GetInstanceName();
    }

    // ---- Tags
    void GetTags(std::set<std::string>& tags);
    std::pair<bool, std::shared_ptr<nabu::Tag>> createTagAtVersion(const std::string& tagName,
        const Version& version,
        bool internal,
        const cor::TimeRange& limits = cor::TimeRange(cor::Time::NegativeInf(), cor::Time::PositiveInf()));
    std::pair<bool, std::shared_ptr<nabu::Tag>> createTagFromTag(const std::string& tagName,
        const std::string& sourceTagName,
        bool internal,
        const cor::TimeRange& limits = cor::TimeRange(cor::Time::NegativeInf(), cor::Time::PositiveInf()));
    // create the tag at head of given branch; if tag already exists, then
    // it is returned without change.
    std::pair<bool, std::shared_ptr<nabu::Tag>> createTagOfBranchHead(const std::string& tagName,
       const std::string& branchName,
       bool internal,
       const cor::TimeRange& limits = cor::TimeRange(cor::Time::NegativeInf(), cor::Time::PositiveInf()));
    // return the given Tag; if no such tag exists, object will be false
    std::shared_ptr<nabu::Tag> GetTag(const std::string& tagName);
    // delete the tag of the given name; returns whether tag was found.
    // This puts the root of the tag in the garbage, which will result
    // in all files unique to the tag being deleted.
    bool DeleteTag(const std::string& tagName);
    // remove all tags from this that are not in tagSet
    CopyStats trimTags(const std::set<std::string>& tagSet);


    // ---- Branches
    std::pair<bool, std::shared_ptr<nabu::Branch>> getBranch(const std::string& branchName, BranchFlag flag = eExists);
    std::shared_ptr<nabu::Branch> GetMain();
    void GetBranches(std::set<std::string>& branches);
    std::shared_ptr<nabu::Branch> CreateBranch(const std::string& newBranchName,
        const std::string& originBranch = MetaKey::MainBranch());
    std::shared_ptr<nabu::Branch> CreateBranchFromTag(const std::string& newBranchName,
        const std::string& tagName);
    bool DeleteBranch(const std::string& branchName);
    // remove all branches from this that are not in branchSet
    CopyStats trimBranches(const std::set<std::string>& branchSet);


    nabu::AccessPtr CreateAccess(const std::string& branchName,
                                   const cor::TimeRange& timeRange,
                                   AccessType type);
    nabu::AccessPtr CreateTagAccess(const std::string& branchName,
                                   const cor::TimeRange& timeRange);

    bool VersionInUse(const TableAddress& nodeAddress);

    void WaitForGarbageEmpty();

    // remove from diffs every entry that exists there but not in the
    // MetaDataMap addressed at ta; used for synchronizing two database
    // instances
    void GetUnusedVersions(const TableAddress& ta, MetaDataMap diffs);

    void WriteFile(const std::vector<unsigned char>& data,
                           const TableAddress& tableAddress,
                           FileType fileType);
    void ReadFile(std::vector<unsigned char>& data,
                          const TableAddress& tableAddress,
                          FileType fileType) const;

    bool GetMetadata(MetaDataMap metaDataMap, const TableAddress& ta) const;
    void PersistMetadata(MetaDataMap metaDataMap, const TableAddress& ta) const;

    std::vector<unsigned int> GetPeriods() const;
    muuid::uuid GetFingerprint() const;

    // return number of seconds for IOOperationPtr and Access timeout
    int GetTimeout();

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

#endif
