//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <fstream>
#include <sstream>

#include <mcor/mexception.h>
#include <mcor/strutil.h>

#include "interface_types.h"

namespace nabu {

// ePermanent is stored as "public", its name before it was renamed, so
// that existing databases still load: a label's policy is fixed at its
// first commit.
LabelLifetime stringToLabelLifetime(const std::string &s) {
    if (cor::iEquals(s, "public"))
        return ePermanent;
    if (cor::iEquals(s, "temporary"))
        return eTemporary;
    throw cor::Exception("stringToLabelLifetime -- '%s' not valid", s.c_str());
}


std::string labelLifetimeToString(LabelLifetime policy) {
    if (policy == eTemporary)
        return "temporary";
    if (policy == ePermanent)
        return "public";
    throw cor::Exception("labelLifetimeToString -- '%d' not valid", (int) policy);
}


LabelType stringToLabelType(const std::string &s) {
    if (cor::iEquals(s, "branch"))
        return eBranch;
    if (cor::iEquals(s, "tag"))
        return eTag;
    throw cor::Exception("StringToLabelType -- '%s' not valid", s.c_str());
}


std::string labelTypeToString(LabelType type) {
    if (type == eBranch)
        return "branch";
    if (type == eTag)
        return "tag";
    throw cor::Exception("LabelTypeToString -- '%d' not valid", (int) type);
}


BranchFlag stringToBranchFlag(const std::string &s) {
    if (cor::iEquals(s, "exists"))
        return eExists;
    if (cor::iEquals(s, "create"))
        return eCreate;
    throw cor::Exception("StringToBranchFlag -- '%s' not valid", s.c_str());
}


std::string branchFlagToString(BranchFlag flag) {
    if (flag == eExists)
        return "exists";
    if (flag == eCreate)
        return "create";
    throw cor::Exception("BranchFlagToString -- '%d' not valid", (int) flag);
}


AccessType stringToAccessType(const std::string &s) {
    if (cor::iEquals(s, "read"))
        return eRead;
    if (cor::iEquals(s, "write"))
        return eWrite;
    throw cor::Exception("StringToAccessType -- '%s' not valid", s.c_str());
}


std::string accessTypeToString(AccessType policy) {
    if (policy == eRead)
        return "read";
    if (policy == eWrite)
        return "write";
    throw cor::Exception("AccessTypeToString -- '%d' not valid", (int) policy);
}


std::string selectResultToString(SelectResult r) {
    if (r == eAbort)
        return "abort";
    else if (r == eTimeout)
        return "timeout";
    else if (r == eWaitAgain)
        return "waitagain";
    else
        return "complete";
}


void CopyStats::operator+=(const nabu::CopyStats &other) {
    mCopied += other.mCopied;
    mCompared += other.mCompared;
    mBranchesAdded += other.mBranchesAdded;
    mBranchesRemoved += other.mBranchesRemoved;
    mTagsAdded += other.mTagsAdded;
    mTagsRemoved += other.mTagsRemoved;
}


std::string CopyStats::print() const {
    std::ostringstream oss;
    oss << mCompared << " compared, " << mCopied << " copied\n";
    oss << mBranchesAdded << " branches added, " << mBranchesRemoved << " removed\n";
    oss << mTagsAdded << " snapshots added, " << mTagsRemoved << " removed";
    return oss.str();
}


void CopyStats::toJson(Json::Value &root) const {
    root["copied"] = static_cast<int>(mCopied);
    root["compared"] = static_cast<int>(mCompared);
    root["branches_added"] = static_cast<int>(mBranchesAdded);
    root["branches_removed"] = static_cast<int>(mBranchesRemoved);
    root["tags_added"] = static_cast<int>(mTagsAdded);
    root["tags_removed"] = static_cast<int>(mTagsRemoved);
}


void CopyStats::fromJson(const Json::Value &root) {
    mCopied = root["copied"].asInt();
    mCompared = root["compared"].asInt();
    mBranchesAdded = root["branches_added"].asInt();
    mBranchesRemoved = root["branches_removed"].asInt();
    mTagsAdded = root["tags_added"].asInt();
    mTagsRemoved = root["tags_removed"].asInt();
}
} // end namespace
