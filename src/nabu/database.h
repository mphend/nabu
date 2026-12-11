//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <memory>
#include <string>

#include <mcor/big_number_range.h>
#include <mcor/url.h>

#include "access.h"
#include "column_hash_map.h"
#include "exception.h"
#include "metadata_map.h"
#include "private_types.h"
#include "node_address.h"

namespace nabu
{

class Label;
class DatabaseImp;

// name of the branch every database starts with
std::string mainBranchName();

/** class Database
 *
 */
class Database
{
public:
    // note this is URL proper: it can be 'file://' as well as 'http://'
    Database(const cor::Url& url);
    virtual ~Database();

    std::string getLiteral() const;

    const cor::Url& getUrl() const { return mUrl; }
    virtual const std::string& getInstanceName() const = 0;

    // this returns the full descriptive name of the database:
    //   URL + instance for a remote instance
    //   pathname for a concrete instance
    // This has no formal use, it is for logging, etc.
    virtual std::string getDescriptiveLiteral() const = 0;

    // ---- Tags
    virtual void getTags(std::set<std::string>& tags) = 0;
    // create the tag at given version; returns tag, and if new tag was created or existing tag
    // (with no change) if not
    virtual std::pair<bool, std::shared_ptr<Label>> createTagAtVersion(const std::string& tagName,
        const Version& version,
        bool internal,
        const cor::TimeRange& limits = cor::TimeRange(cor::Time::negativeInf(), cor::Time::positiveInf())) = 0;
    // create the tag from source tag; returns tag, and if new tag was created or existing tag
    // (with no change) if not
    virtual std::pair<bool, std::shared_ptr<Label>> createTagFromTag(const std::string& tagName,
        const std::string& sourceTagName,
        bool internal,
        const cor::TimeRange& limits = cor::TimeRange(cor::Time::negativeInf(), cor::Time::positiveInf())) = 0;
    // create the tag at head of branch; returns tag, and if new tag was created or existing tag
    // (with no change) if not
    virtual std::pair<bool, std::shared_ptr<Label>> createTagOfBranchHead(const std::string& tagName,
       const std::string& branchName,
       bool internal,
       const cor::TimeRange& limits = cor::TimeRange(cor::Time::negativeInf(), cor::Time::positiveInf())) = 0;
    // return the given Tag; if no such tag exists, object will be false
    virtual std::shared_ptr<Label> getTag(const std::string& tagName) = 0;
    // delete the tag of the given name; returns whether the tag was found
    // and deleted (false if 'timeout' expired waiting for other opens of
    // it to close -- see cor::RWLock::writeLock(int) for the 'timeout'
    // convention). The caller must not itself hold the tag open.
    virtual bool deleteTag(const std::string& tagName, int timeout = 0) = 0;
    // remove all tags from this that are not in tagSet
    virtual CopyStats trimTags(const std::set<std::string>& tagSet, int timeout = 0) = 0;
    // remove all tags found in this that are not in source
    CopyStats trimTags(Database& source);

    // ---- Branches
    // returns null pointer if no such branch exists, unless flag is eCreate; returns true if new branch was created
    virtual std::pair<bool, std::shared_ptr<Label>> getBranch(const std::string& branchName, BranchFlag flag = eExists) = 0;
    virtual std::shared_ptr<Label> getMain() = 0;
    virtual void getBranches(std::set<std::string>& branches) = 0;
    // create a new branch; if a branch already exists by this name, it is returned
    virtual std::shared_ptr<Label> createOrReturnBranch(const std::string& newBranchName,
        const std::string& originBranch = mainBranchName()) = 0;
    // create a new branch from a tag; if a branch already exists by this name, it is returned
    virtual std::shared_ptr<Label> createBranchFromTag(const std::string& newBranchName,
        const std::string& tagName) = 0;
    // see deleteTag() above
    virtual bool deleteBranch(const std::string& branchName, int timeout = 0) = 0;
    // remove all branches from this that are not in branchSet
    virtual CopyStats trimBranches(const std::set<std::string>& branchSet, int timeout = 0) = 0;
    // remove all branches found in this that are not in source
    CopyStats trimBranches(Database& source);

    virtual bool versionInUse(const NodeAddress& nodeAddress) = 0;

    // filter out the versions in 'diffs' that are in use in this database,
    // returning only those that are missing.
    virtual void getUnusedVersions(const NodeAddress& ta, MetaDataMap diffs) = 0;

    // print the tree of branches and labels; Debug only
    void printLabels(std::ostream& os);

    // internal synchronization use only! XXX move
    virtual void copyFileTo(Database& destination,
                            const NodeAddress& tableAddress,
                            FileType fileType) const;
    virtual void copyFileFrom(const Database& source,
                              const NodeAddress& tableAddress,
                              FileType fileType);
    virtual void writeFile(const std::vector<unsigned char>& data,
                           const NodeAddress& tableAddress,
                           FileType fileType) = 0;
    virtual void readFile(std::vector<unsigned char>& data,
                          const NodeAddress& tableAddress,
                          FileType fileType) const = 0;

    // loads metaDataMap
    virtual bool getMetadata(MetaDataMap metaDataMap, const NodeAddress& ta) const = 0;
    virtual void persistMetadata(MetaDataMap metaDataMap, const NodeAddress& ta) const = 0;

    // loads/persists the hash-keyed leaf of either hash chain (see
    // MetaDataTableImp::isDirectory()) -- one shared format for both
    // chains now, so one method pair suffices
    virtual bool getDirectory(Directory directory, const NodeAddress& ta) const = 0;
    virtual void persistDirectory(Directory directory, const NodeAddress& ta) const = 0;

    virtual std::vector<unsigned int> getDefaultPeriods() const = 0;
    virtual muuid::uuid getFingerprint() const = 0;

    // remove any labels that exist in this but not in source
    CopyStats trimLabels(Database& source);

    // ---- Labels
    // open the branch or tag of the given name in 'mode' (see Label);
    // returns null if no such label exists or 'timeout' expired (see
    // cor::RWLock::writeLock(int) for the 'timeout' convention)
    virtual std::shared_ptr<Label> openLabel(const std::string& labelName,
                                             AccessType mode = eRead,
                                             int timeout = 0) = 0;

    // Create an access of the given type on the branch; a convenience for
    // openLabel(branchName)->createAccess(); the Access keeps its Label open
    virtual AccessPtr createAccess(const std::string& branchName,
                                   const cor::BigNumberRange& timeRange,
                                   AccessType type) = 0;
    // Create read access of a tag
    virtual AccessPtr createTagAccess(const std::string& tagName,
                               const cor::BigNumberRange& timeRange) = 0;

    virtual DatabaseImp& getImp()
    {
        throw nabu::FatalException(getUrl(), "getImp() called on a non-concrete Database instance");
    }

    virtual const DatabaseImp& getImp() const
    {
        throw nabu::FatalException(getUrl(), "getImp() called on a non-concrete Database instance");
    }

    // used for testing only; wait for garbage to empty
    virtual void waitForGarbageEmpty() = 0;

protected:
    // note this is URL proper: it can be 'file://' as well as 'http://'
    const cor::Url mUrl;

private:
    Database(const Database&);
    void operator=(const Database&);
};

typedef std::shared_ptr<Database> DatabasePtr;

} // end namespace
