//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#ifndef GICM_NABU_INTERFACE_TYPES_H
#define GICM_NABU_INTERFACE_TYPES_H
#include <json/value.h>


namespace nabu
{

// type of tag; a normal, public tag, or a temporary one for database internals
enum TagType { ePublic, eTemporary };
TagType StringToTagType(const std::string& s);
std::string TagTypeToString(TagType type);

// branch flags; assert that it already exist, or allow it to be created if missing
enum BranchFlag { eExists, eCreate };
BranchFlag StringToBranchFlag(const std::string& s);
std::string BranchFlagToString(BranchFlag flag);

// compression types
enum CompressionType { eNoCompression = 0, eZlibCompression = 1 };

// read vs write data access
enum AccessType { eRead, eWrite, eInvalid };
AccessType StringToAccessType(const std::string& s);
std::string AccessTypeToString(AccessType flag);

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
std::string SelectResultToString(SelectResult r);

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

    std::string Print() const;

    void toJson(Json::Value& root) const;
    void fromJson(const Json::Value& root);
};

// direction of synchronization
enum SyncDirection { ePush, ePull };

} // end namespace

#endif
