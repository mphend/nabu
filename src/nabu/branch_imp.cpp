//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//


#include <mcor/mthread.h>
#include <mcor/profiler.h>
#include <mcor/thread_analysis.h>

#include "branch_imp.h"
#include "cache.h"
#include "context.h"
#include "database_imp.h"
#include "io_op_imp.h"
#include "journal.h"
#include "leak_detector.h"
#include "trace.h"


#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)


namespace nabu {
BranchImp::BranchImp(DatabaseImp& database, const std::string& branchName, TagType type) :
    Branch(database, branchName),
    mDatabase(database),
    mType(type),
    mHeadMutex("BranchHeadMutex"),
    mDeleted(false),
    mColumnTable(this),
    mAccessTable(branchName),
    mJournalMutex("BranchJournalMutex")
{
    DEBUG_LOCAL("BranchImp constructor '%s'\n", GetLiteral().c_str());
    LeakDetector::Get().Increment("Branch");
}

BranchImp::~BranchImp()
{
    DEBUG_LOCAL("BranchImp destructor '%s'\n", GetLiteral().c_str());
    LeakDetector::Get().Decrement("Branch");

    // this object will only be destroyed if the branch has been
    // deleted, and only when the last user of the branch has
    // stopped using it.
    // During the period when "Delete" was called and this moment,
    // the branch is no longer available to open new Accesses, but
    // the data is still around.
    //printf("0x%x: BranchImp::~BranchImp() %s\n", cor::Thread::Self(), GetLiteral().c_str());

    if (IsDeleted())
    {
        mDatabase.RemoveBranchInternal(this);
        TableAddress ta(MetaKey(), TimePath(), GetHead()->GetTableAddress().GetVersion());
        mDatabase.GetGarbage().Insert(Garbage::Entry(ta, FileType::eRoot));

        std::string symlinkName(mDatabase.GetFileNamer().GetRoot() + "/branches/" + GetLiteral() + ".head");
        if (!cor::filesystem::remove(symlinkName))
        {
            printf("WARNING: Could not delete %s\n", symlinkName.c_str());
        }
    }
}

size_t
BranchImp::Append(const MetaKey& column, const RecordVector& records)
{
    if (records.empty())
        return 0;

    cor::Time ft = records.front().GetTime();
    cor::Time lt = records.back().GetTime();
    Context ctx("Branch::Append column %s, %s to %s  (%s to %s)",
                column.GetLiteral().c_str(),
                ft.Print().c_str(),
                lt.Print().c_str(),
                mDatabase.GetTimeScheme().GetPath(ft).GetLiteral().c_str(),
                mDatabase.GetTimeScheme().GetPath(lt).GetLiteral().c_str()
                );
    cor::ObjectLocker ol(mJournalMutex, "DB " + mDatabase.GetLiteral() + " Append");

    if (mJournals.find(column) == mJournals.end())
    {
        mJournals[column] = Journal(new JournalImp(this, column));
    }
    Journal& journal = mJournals[column];

    size_t i;
    for (i = 0; i < records.size(); i++)
    {
        Record r = records[i];
        const cor::Time& lastTime = journal->GetLastTime();
        if (lastTime.Valid() && (r.GetTime() <= lastTime))
        {
            printf("Warning: Ignoring non-increasing time value in Append to %s (current = %s, last = %s)\n",
                   column.GetLiteral().c_str(),
                   r.GetTime().Print().c_str(),
                   lastTime.Print().c_str());
            continue;
        }
        else
            break; // first valid record means rest are valid (assuming ascending time order!)
    }
    if (i == records.size())
        return 0; // nothing to do; all records were stale

    RecordVector v(records.size() - i);
    size_t j = 0;
    for (; i != records.size(); i++, j++)
        v[j] = records[i];

    journal->Append(v);

    return v.size();
}

cor::TimeRange
BranchImp::Extents(const MetaKey& columnName, ExtentsType extentsType)
{
    DEBUG_LOCAL("BranchImp::Extents %s\n", columnName.GetLiteral().c_str());

    try {
        // get column
        ColumnPtr columnPtr = getColumn(columnName);
        if (!columnPtr) {
            throw cor::Exception("Branch %s has no column '%s'", GetLiteral().c_str(), columnName.GetLiteral().c_str());
        }

        std::string columnId = columnPtr->getId().string();

        cor::TimeRange tr = GetHead()->RootWriteExtents(mDatabase, columnId);

        // if looking for readable extents, include any records in the journal
        if (extentsType == eReadable)
        {
            Journal journal = GetJournal(columnId);
            if (journal)
            {
                tr = tr.SuperUnion(journal->Extents());
            }
        }

        return tr;

    } catch (cor::Exception& err)
    {
        err.setWhat("BranchImp::Extents() -- %s", err.what());
        throw err;
    }
}

void
BranchImp::MoveHead(const Version& newHead)
{
    DEBUG_LOCAL("BranchImp::MoveHead branch %s moving head to %s\n",
                GetLiteral().c_str(),
                newHead.GetLiteral().c_str());

    cor::ObjectLocker ol(mHeadMutex, "DB " + mDatabase.GetLiteral() + " MoveHead");

    Version discarded = mHeadVersion;
    mHeadVersion = newHead;

    // put contents of old head, if present, into garbage
    // (unless the head didn't move!)
    if (discarded.Valid() && (discarded != newHead))
    {
        TableAddress ta(MetaKey(), TimePath(), discarded);
        Garbage::Entry entry(ta, FileType::eRoot);
        mDatabase.GetGarbage().Insert(entry);
    }
}

void BranchImp::setColumns(const ColumnTable& columns) {
    cor::ObjectLocker ol(mHeadMutex, "setColumns");
    mColumnTable = columns;
    mColumnTable.persist(columnAliasGlob());
}

void
BranchImp::Persist()
{
    DEBUG_LOCAL("BranchImp::Persist() branch %s, version %s\n", GetLiteral().c_str(), mHeadVersion.GetLiteral().c_str());

    std::string symlinkName(mDatabase.GetFileNamer().GetRoot() + "/branches/" + GetLiteral() + ".head");
    //printf("symlinkName: %s\n", symlinkName.c_str());
    std::string tempSymlinkName(mDatabase.GetFileNamer().GetRoot() + "/branches/" + ColumnId::random().string() + ".head");
    //printf("tempSymlinkName: %s\n", tempSymlinkName.c_str());
    //std::string newRootPath = mDatabase.GetFileNamer().NameOf(newHead->GetTableAddress(), eMetaData);
    std::string newRootPath = "../root." + mHeadVersion.GetLiteral() + ".met";
    //printf("newRootPath: %s\n", newRootPath.c_str());
    cor::filesystem::createSymlink(tempSymlinkName, newRootPath);
    cor::filesystem::rename(tempSymlinkName, symlinkName);
    //printf("renamed %s to %s\n", tempSymlinkName.c_str(), symlinkName.c_str());
}

void
BranchImp::commit(const ColumnId& columnId,
            const std::map<TimePath, Garbage::Entry>& writtenLeaves,
            const cor::TimeRange& extent)
{
    DEBUG_LOCAL("BranchImp::Commit %s %s\n", columnId.string().c_str(), extent.Print().c_str());
    cor::ObjectLocker ol(mHeadMutex, "DB " + mDatabase.GetLiteral() + " Commit");

    Context ctx("BranchImp::Commit column %s %s",
                columnId.string().c_str(),
                extent.Print().c_str());

    // avoid using GetHead here due to recursion being prohibited by RWLock
    TableAddress ta(MetaKey(), TimePath(), mHeadVersion);
    MetaDataTable head = Cache::Get().Find(mDatabase, ta);

    MetaDataTableImp* newHead = head->Replicate();

    Cache::Get().Remove(head);

    newHead->RootCommit(mDatabase, columnId.string(), writtenLeaves, extent);
    newHead->HashVersion();
    newHead->Persist(mDatabase);

    // add new version to cache
    Cache::Get().Put(MetaDataTable(newHead));

    // update info about branch, and persist
    mHeadVersion = newHead->GetTableAddress().GetVersion();
    Persist();

    // put old version of this root in garbage
    mDatabase.GetGarbage().Insert(Garbage::Entry(head->GetTableAddress(), FileType::eMetaData));
}

void BranchImp::getColumns(std::set<MetaKey> &columns) const {
    try {
        DEBUG_LOCAL("BranchImp::getColumns%s\n","");

        cor::ObjectLocker ol(mHeadMutex, "getColumns");
        for (auto ii = mColumnTable.begin(); ii != mColumnTable.end(); ++ii) {
            columns.insert(ii->first);
        }
    } catch (cor::Exception& err)
    {
        err.setWhat("BranchImp::getColumns() -- %s", err.what());
        throw err;
    }
}

void
BranchImp::DeleteColumn(const MetaKey& columnName)
{
    try {
        DEBUG_LOCAL("BranchImp::DeleteColumn %s\n", columnName.GetLiteral().c_str());

        // remove the column lifetime object from the table; when the last instance
        // is destroyed, the data is deleted by deleteColumnImp below
        {
            // don't allow destructor to call deleteColumnImp while holding this mutex, thus the
            // scoping here
            cor::ObjectLocker ol(mHeadMutex, "DeleteColumn");
            auto ii = mColumnTable.find(columnName);
            if (ii != mColumnTable.end()) {
                ii->second->deleteOnDestruction(); // arm deletion of data
            }
        }
        mColumnTable.erase(columnName.GetLiteral());
        mColumnTable.persist(columnAliasGlob());

    } catch (cor::Exception& err)
    {
        err.setWhat("BranchImp::DeleteColumn() -- %s", err.what());
        throw err;
    }

}

void
BranchImp::deleteColumnImp(Column& column)
{
    try {
        printf("BranchImp::deleteColumnImp %s\n", column.getId().string().c_str());

        // delete the data for this column

        // grab write access to eternity
        cor::TimeRange tr(cor::Time::NegativeInf(), cor::Time::PositiveInf());
        AccessPtr ac = mDatabase.CreateInternalAccess(mBranchName);

        IOOperationPtr op = ac.createIOOperation(tr, eIterateForwards);
        if (!op)
            return; // should be impossible

        op->getImp().Write(column, RecordVector());
        op->Commit();

    } catch (cor::Exception& err)
    {
        err.setWhat("BranchImp::deleteColumn() -- %s", err.what());
        throw err;
    }
}

void BranchImp::getColumnTable(ColumnTable &columnTable)
{
    DEBUG_LOCAL("BranchImp::getColumnTable %s\n", GetLiteral().c_str());
    cor::ObjectLocker ol(mHeadMutex, "getColumnTable");
    columnTable = mColumnTable;
}

ColumnPtr BranchImp::openColumn(const MetaKey &columnName) {
    DEBUG_LOCAL("BranchImp::openColumn %s\n", columnName.GetLiteral().c_str());
    cor::ObjectLocker ol(mHeadMutex, "openColumn");

    if (mColumnTable.find(columnName) == mColumnTable.end()) {
        ColumnId newColumn = ColumnId::random();
        mColumnTable[columnName] = std::make_shared<Column>(newColumn, this);
        mColumnTable.persist(columnAliasGlob());
    }
    return mColumnTable[columnName];
}

std::string BranchImp::columnAliasGlob() const {
    return GetDatabaseImp().GetFileNamer().GetRoot() + "/branches/" + mBranchName + "_columns.*.json";
}

void
BranchImp::GetJournals(JournalMap& journals)
{
    cor::ObjectLocker ol(mJournalMutex, "DB " + mDatabase.GetLiteral() + " GetJournals");

    journals.clear();
    journals = mJournals;
}

Journal
BranchImp::GetJournal(const MetaKey& column)
{
    cor::ObjectLocker ol(mJournalMutex, "DB " + mDatabase.GetLiteral() + " GetJournal");

    Journal r;
    JournalMap::iterator i = mJournals.find(column);
    if (i != mJournals.end())
        r = i->second;
    return r;
}

AccessTable&
BranchImp::GetAccessTable()
{
    return mAccessTable;
}

bool
BranchImp::IsDeleted() const
{
    cor::ObjectLocker ol(mHeadMutex);
    return mDeleted;
}

void
BranchImp::Delete()
{
    cor::ObjectLocker ol(mHeadMutex);
    //printf("Branch %s marked for Delete\n", GetLiteral().c_str());
    mDeleted = true;
}

ColumnPtr BranchImp::getColumn(const MetaKey& columnName) {
    DEBUG_LOCAL("BranchImp::getColumn %s\n", columnName.GetLiteral().c_str());
    cor::ObjectLocker ol(mHeadMutex, "getColumn");

    if (mColumnTable.find(columnName) == mColumnTable.end()) {
        return ColumnPtr(); // no such column
    }
    return mColumnTable[columnName];

}
void
BranchImp::FlushJournals()
{
    DEBUG_LOCAL("[BranchImp::FlushJournals]%s\n", "");
    Context ctx("FlushJournals");
    JournalMap journals;
    GetJournals(journals);

    if (journals.empty()) // nothing to do
    {
        DEBUG_LOCAL("[BranchImp::FlushJournals] Journals are empty; done flushing.%s\n", "");
        return;
    }

    // find extents of new data to write
    cor::TimeRange writeExtents;
    DEBUG_LOCAL("[BranchImp::FlushJournals] Initial value of writeExtents: [%s].\n", writeExtents.Print().c_str());

    // The journals are not locked during the flushing, deliberately,
    // so that incoming data is not stalled. This means that the Journal
    // objects, though threadsafe, will be changing during the duration
    // of this call. This is fine, so long as the state of the Journal
    // is used from a single moment so that it is coherent.
    // To this point, the extents that are going to be written are
    // determined below, and the time range of each journal used for
    // calculating that extent is noted. When the Write occurs, this
    // time range is used instead of the current time range of the Journal
    // since it easily could have gotten new data in the meantime. That
    // is OK; the new data will be flushed next time around.

    // produce the extents of all columns, to make the data appear atomically
    DEBUG_LOCAL("[BranchImp::FlushJournals] Producing extents of all journals...%s\n", "");
    {
        JournalMap::const_iterator jmci = journals.begin();
        for (; jmci != journals.end(); jmci++)
        {
            cor::TimeRange tr = jmci->second->Extents();
            DEBUG_LOCAL(
                "[BranchImp::FlushJournals] Producing extents of journal [%s]: tr is [%s]...\n",
                jmci->first.GetLiteral().c_str(),
                tr.Print().c_str()
            );
            if (tr.Valid())
            {
                DEBUG_LOCAL("[BranchImp::FlushJournals] Producing extents of journal [%s]: tr             valid.\n", jmci->first.GetLiteral().c_str());
                if (!writeExtents.Valid()) {
                    DEBUG_LOCAL("[BranchImp::FlushJournals] Producing extents of journal [%s]: writeExtents invalid.\n", jmci->first.GetLiteral().c_str());
                    DEBUG_LOCAL("[BranchImp::FlushJournals] Producing extents of journal [%s]: writeExtents becoming tr [%s].\n", jmci->first.GetLiteral().c_str(), tr.Print().c_str());
                    writeExtents = tr;
                }
                else {
                    DEBUG_LOCAL("[BranchImp::FlushJournals] Producing extents of journal [%s]: writeExtents invalid.\n", jmci->first.GetLiteral().c_str());
                    writeExtents = writeExtents.SuperUnion(tr);
                }
            } else {
                DEBUG_LOCAL("[BranchImp::FlushJournals] Producing extents of journal [%s]: tr           invalid.\n", jmci->first.GetLiteral().c_str());
            }
            DEBUG_LOCAL("[BranchImp::FlushJournals] Producing extents of journal [%s]: Done.\n", jmci->first.GetLiteral().c_str());
        }
    }
    DEBUG_LOCAL("[BranchImp::FlushJournals] Producing extents of all journals: Done.%s\n", "");

    if (writeExtents.Valid())
    {
        JournalMap::iterator jmi = journals.begin();
        for (; jmi != journals.end(); jmi++)
        {
            Journal journal = jmi->second;

            cor::TimeRange tr = journal->Extents();
            DEBUG_LOCAL("[BranchImp::FlushJournals] Flushing journal [%s]: [%s]...\n", jmi->first.GetLiteral().c_str(), tr.Print().c_str());

            // nothing to write
            if (!tr.Valid())
            {
                DEBUG_LOCAL("[BranchImp::FlushJournals] Extents empty; nothing to write.%s\n", "");
                continue;
            }

            AccessPtr ac = mDatabase.CreateAccess(mBranchName, tr, eWrite);
            ac->open();

            DEBUG_LOCAL("[BranchImp::FlushJournals] [%s] flushing [%ld] to [%ld].\n",
                        jmi->first.GetLiteral().c_str(),
                        tr.First().SecondPortion(),
                        tr.Final().SecondPortion());
            RecordVector records;
            bool exclusiveBeginning = tr.First() == tr.Final() ? false : true;
            journal->Read(tr, records, exclusiveBeginning);
            DEBUG_LOCAL("[BranchImp::FlushJournals] [%s] has [%ld] records to flush.\n",
                        jmi->first.GetLiteral().c_str(), records.size());
            DEBUG_LOCAL(
                "[BranchImp::FlushJournals] Journal [%s] w/ Extents [%s].\n",
                jmi->first.GetLiteral().c_str(),
                journal->Extents().Print().c_str()
            );
            if (!records.empty())
            {
                DEBUG_LOCAL("[BranchImp::FlushJournals] Read [%ld] records, [%ld] to [%ld] from journal.\n",
                            records.size(),
                            records.front().GetTime().SecondPortion(),
                            records.back().GetTime().SecondPortion());
            }
            // sanity
            if (records.empty())
            {
                throw cor::Exception("Non-empty write timerange %s for journal at %s but no data to write",
                                     tr.Print().c_str(),  jmi->first.GetLiteral().c_str());
            }

            IOOperationPtr op = ac.createIOOperation(tr, eIterateForwards);
            if (!op)
                return; // branch no longer exists!

            op->Write(jmi->first, records);
            op->Commit();

            DEBUG_LOCAL("[BranchImp::FlushJournals] [%s] wrote [%ld] records ending at [%ld], flushing up to [%ld].\n",
                        jmi->first.GetLiteral().c_str(),
                        records.size(),
                        records.back().GetTime().SecondPortion(),
                        tr.Final().SecondPortion());

            journal->Clear(tr.Final());
        }
    }
    else
    {
        DEBUG_LOCAL("[BranchImp::FlushJournals] All journals are empty.%s\n", "");
    }
}

void
BranchImp::LoadJournals()
{
    DEBUG_LOCAL("BranchImp::LoadJournals()%s\n","");

    // create Journals for each Address
    MetaDataTable head = GetHead();

    std::vector<MetaKey> columns;
    head->RootGetColumns(MetaKey(), columns);
    for (size_t i = 0; i < columns.size(); i++)
    {
        const MetaKey k = columns[i];
        Journal newJournal = Journal(new JournalImp(this, k));

        try
        {
            newJournal->Load();

            cor::ObjectLocker ol(mJournalMutex, "DB " + mDatabase.GetLiteral() + " LoadJournals");
            mJournals[k] = newJournal;
        }
        catch (const cor::Exception& err)
        {
            printf("Error loading journal %s: %s\n", k.GetLiteral().c_str(), err.what());
        }
    }
}


void
BranchImp::Initialize(const Version& headVersion)
{
    DEBUG_LOCAL("BranchImp::Initialize() %s at %s\n", GetLiteral().c_str(), headVersion.GetLiteral().c_str());

    {
        cor::ObjectLocker ol(mHeadMutex, "DB " + mDatabase.GetLiteral() + " Initialize");
        mHeadVersion = headVersion;
    }

    try {
        mColumnTable.load(columnAliasGlob());
        LoadJournals();
    }
    catch (cor::Exception& err)
    {
        err.setWhat("BranchImp::Initialize() -- %s", err.what());
        throw err;
    }

    DEBUG_LOCAL("BranchImp::Initialize() -- %s complete\n", GetLiteral().c_str());
}

MetaDataTable
BranchImp::GetHead()
{
    cor::ObjectLocker ol(mHeadMutex, "DB " + mDatabase.GetLiteral() + " GetHead");

    TableAddress ta(MetaKey(), TimePath(), mHeadVersion);
    return Cache::Get().Find(mDatabase, ta);
}

size_t
BranchImp::TotalSize()
{
    DEBUG_LOCAL("BranchImp::TotalSize -- %s\n", GetLiteral().c_str());

    // head
    size_t count = GetHead()->TotalSize(mDatabase);

    return count;
}

void
BranchImp::CountMissing(AsyncStatus& stats)
{
    DEBUG_LOCAL("BranchImp::CountMissing -- %s\n", GetLiteral().c_str());



    // check head
    MetaDataTable head = GetHead();
    head->RootCountMissing(mDatabase, stats);
}

TagImpPtr
BranchImp::TagHead(const std::string& tagName, bool temporary)
{
    DEBUG_LOCAL("BranchImp::TagHead -- %s, tag %s\n", GetLiteral().c_str(), tagName.c_str());

    // can't let head change during this operation
    cor::ObjectLocker headLock(mHeadMutex);

    Version tagVersion = GetHead()->GetTableAddress().GetVersion();

    // DEFENSIVE; do not allow tag of empty branch
    if (tagVersion.Invalid())
    {
        printf("Branch::CreateTag (%s) -- branch is empty\n", tagName.c_str());
        return TagImpPtr();
    }

    TagImpPtr r = std::shared_ptr<TagImp>(new TagImp(&mDatabase,
                                                   tagName,
                                                   tagVersion,
                                                   GetHead(),
                                                   temporary ? eTemporary : ePublic
                                                   ));

    // this registers the tag with the database and prevents garbage collection of
    // its data; this is done while holding mHeadMutex, so the head will not change
    // and data can not be garbage collected until the end of this function, so it
    // is data safe
    mDatabase.AddTag(r);

    return r;
}

}