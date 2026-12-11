//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <map>
#include <memory>
#include <set>
#include <string>

#include <mcor/mmutex.h>
#include <mcor/muuid.h>

#include "label.h"

namespace nabu
{

class AccessImp;
class DatabaseImp;
class LabelState;
class LabelImp;

typedef std::shared_ptr<LabelImp> LabelImpPtr;


/** class LabelImp : the local implementation of Label -- one open of a
 *  LabelState, holding its existence lock in this open's mode for this
 *  object's whole lifetime. Parent of the Accesses created from it, as
 *  an Access is parent of its IOOperations.
 */
class LabelImp : public Label
{
public:
    // opens 'state' in 'mode', waiting per 'timeout' (see
    // cor::RWLock::writeLock(int)); returns null on timeout, or if the
    // label was deleted
    static LabelImpPtr open(std::shared_ptr<LabelState> state, AccessType mode, int timeout = 0);

    // an open that takes no lock; database internals only (see the .cpp)
    static LabelImpPtr openInternal(std::shared_ptr<LabelState> state);

    virtual ~LabelImp();

    // ---- Label implementation
    cor::BigNumberRange extents(const ColumnName& column, ExtentsType extentsType) override;
    size_t append(const ColumnName& column, const RecordVector& newData) override;
    void moveHead(const Version& newHeadVersion) override;
    void deleteColumn(const ColumnName& column) override;
    void persist() override;
    void getColumns(ColumnMap& columns) override;
    MetaDataTable getHead() override;
    Version getVersion() const override;
    size_t totalSize() override;
    void remove() override;
    AccessPtr createAccess(const cor::BigNumberRange& timeRange, AccessType type) override;
    void tick() override {}
    void getChildKeys(std::set<std::string>& keys) override;

    DatabaseImp& getDatabaseImp() override;
    const DatabaseImp& getDatabaseImp() const override;
    LabelImp& getImp() override { return *this; }
    const LabelImp& getImp() const override { return *this; }

    LabelState& getState() { return *mState; }
    std::shared_ptr<LabelState> getStatePtr() { return mState; }

    // whether remove() has been called on this open
    bool isRemoved() const { return mRemoved; }

    // an Access with no AccessTable participation and an infinite time
    // range; database internals only (see LabelState::deleteColumn())
    AccessPtr createInternalAccess();

    // called by AccessImp's constructor and destructor
    void addAccess(AccessImp* access);
    void removeAccess(AccessImp* access);

protected:
    LabelImp(std::shared_ptr<LabelState> state, AccessType mode, bool holdsLock);

    std::shared_ptr<LabelState> mState;
    const bool mHoldsLock;
    bool mRemoved;

    mutable cor::MMutex mMutex;
    // the Accesses created from this open; non-owning
    std::map<muuid::uuid, AccessImp*> mAccesses;
};

}
