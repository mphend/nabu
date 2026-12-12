//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <json/value.h>


namespace nabu
{

// lifetime of a label (branch or tag): a normal, permanent one, or a
// temporary one for database internals, which lasts only as long as the
// process that made it
enum LabelLifetime { ePermanent, eTemporary };
LabelLifetime stringToLabelLifetime(const std::string& s);
std::string labelLifetimeToString(LabelLifetime lifetime);

// what type of entity a Label represents: a branch (mutable head) or a tag
// (an immutable snapshot of some branch's head at a point in time). This is
// identity, fixed for the Label's lifetime -- orthogonal to LabelLifetime
// above (public vs. temporary/internal), which applies to either type.
enum LabelType { eBranch, eTag };
LabelType stringToLabelType(const std::string& s);
std::string labelTypeToString(LabelType type);

// branch flags; assert that it already exist, or allow it to be created if missing
enum BranchFlag { eExists, eCreate };
BranchFlag stringToBranchFlag(const std::string& s);
std::string branchFlagToString(BranchFlag flag);

// compression types
enum CompressionType { eNoCompression = 0, eZlibCompression = 1 };

// read vs write data access
enum AccessType { eRead, eWrite, eInvalid };
AccessType stringToAccessType(const std::string& s);
std::string accessTypeToString(AccessType flag);

// access policy
// read-write  : reads cannot be simultaneous with writes
// write-mutex : reads can be simultaneous with writes, but writes
//               cannot be simultaneous with other writes
enum AccessPolicy { eReadWrite, eWriteMutex };

// direction of iteration
enum IterationDirection { eIterateForwards, eIterateBackwards };

// record type
//   time-range record
//   point-in-time record
enum RecordType { eTRR, ePITR };

// TRR type
//   event (non-divisible)
//   attribute (divisible)
enum TRRType { eEvent, eAttribute };

// result of waiting for a Select
//    Select returned because an event occurred (eComplete)
//    Select timed out
//    Select should wait again
//    Select was aborted by the system
enum SelectResult { eComplete, eWaitAgain, eTimeout, eAbort };
std::string selectResultToString(SelectResult r);

struct CopyStats
{
    CopyStats() : mCopied(0), mCompared(0), mBranchesAdded(0), mBranchesRemoved(0), mTagsAdded(0), mTagsRemoved(0)
    {}
    size_t mCopied;
    size_t mCompared;
    size_t mBranchesAdded;
    size_t mBranchesRemoved;
    size_t mTagsAdded;
    size_t mTagsRemoved;

    void operator+=(const CopyStats& other);

    std::string print() const;

    void toJson(Json::Value& root) const;
    void fromJson(const Json::Value& root);
};

// direction of synchronization
enum SyncDirection { ePush, ePull };

} // end namespace
