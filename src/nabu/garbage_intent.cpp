//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#include <fcntl.h>
#include <sys/stat.h>

#include <fstream>

#include <json/json.h>

#include <mcor/mfile.h>

#include "crash_point.h"
#include "database_imp.h"
#include "filenamer.h"
#include "garbage_intent.h"

namespace nabu {

GarbageIntent::GarbageIntent(Garbage &garbage, const std::string &fileName) :
    mGarbage(garbage),
    mFileName(fileName),
    mMutex("GarbageIntent"),
    mWritten(false),
    mOutstanding(0),
    mAbandoned(false) {
}


// Normally the operation has finished and the collector has dealt with
// everything queued, and the file is removed. An operation that ended
// without saying how (an exception, say) has its records queued instead
// -- new and old alike, as recover() does -- under a successor that
// takes over the file. A collector destroyed with entries of this still
// queued leaves the file for the next startup.
GarbageIntent::~GarbageIntent() {
    try {
        releaseClaims();
    } catch (const std::exception &err) {
        printf("GarbageIntent -- %s\n", err.what());
    }

    if (!mWritten || mAbandoned || (mOutstanding != 0))
        return;

    if (!mNew.empty() || !mOld.empty()) {
        try {
            GarbageIntentPtr successor = std::make_shared<GarbageIntent>(mGarbage, mFileName);
            successor->mWritten = true;
            std::set<Garbage::Entry> all = mNew;
            all.insert(mOld.begin(), mOld.end());
            successor->hand(all);
        } catch (const std::exception &err) {
            printf("GarbageIntent -- '%s' is left for the next startup: %s\n", mFileName.c_str(), err.what());
        }
        return;
    }

    try {
        cor::filesystem::remove(mFileName);
        crashPoint();
    } catch (const std::exception &err) {
        printf("GarbageIntent -- could not remove '%s': %s\n", mFileName.c_str(), err.what());
    }
}


// An invalid version names no file (it stands for a node that did not
// exist before), so it is not recorded. The file's name is claimed too
// (see Garbage::claim()), until the commit that uses it is published.
void GarbageIntent::recordNew(const Garbage::Entry &entry) {
    if (!entry.mNodeAddress.getVersion().valid())
        return;
    const std::string fileName = mGarbage.mDataBase.getFileNamer().nameOf(entry.mNodeAddress, entry.mType);
    cor::ObjectLocker ol(mMutex, "recordNew");
    if (mNew.find(entry) == mNew.end()) {
        write({entry});
        mNew.insert(entry);
    }
    if (mClaimed.insert(fileName).second)
        mGarbage.claim(fileName);
}


void GarbageIntent::recordOld(const Garbage::Entry &entry) {
    recordOld(std::set<Garbage::Entry>{entry});
}


void GarbageIntent::recordOld(const std::set<Garbage::Entry> &entries) {
    cor::ObjectLocker ol(mMutex, "recordOld");
    std::vector<Garbage::Entry> toWrite;
    for (const Garbage::Entry &entry : entries) {
        if (entry.mNodeAddress.getVersion().valid() && (mOld.find(entry) == mOld.end()))
            toWrite.push_back(entry);
    }
    if (toWrite.empty())
        return;
    write(toWrite);
    mOld.insert(toWrite.begin(), toWrite.end());
}


// The new files stay recorded: until finish(), an abort of a later part
// of the operation (another column, say) queues them all, and the
// collector finds these ones in use.
//
// The claims on new metadata are released: all of it is written within
// the commit, which is now published. The claims on new data files are
// not, since an IOOperation writes the data of a column it has yet to
// commit alongside that of the one it commits now; the commit releases
// the claims on its own (see published()).
void GarbageIntent::committed() {
    std::set<Garbage::Entry> old;
    {
        cor::ObjectLocker ol(mMutex, "committed");
        old.swap(mOld);
        for (const Garbage::Entry &entry : mNew) {
            if (entry.mType != FileType::eData)
                releaseClaim(entry);
        }
    }
    hand(old);
}


void GarbageIntent::published(const Garbage::Entry &entry) {
    cor::ObjectLocker ol(mMutex, "published");
    releaseClaim(entry);
}


// Old files recorded for a commit that never happened are still in use.
// No new file will be, so its claim is released before it is queued:
// otherwise the collector would find it claimed, and pass over it.
void GarbageIntent::aborted() {
    std::set<Garbage::Entry> created;
    {
        cor::ObjectLocker ol(mMutex, "aborted");
        releaseClaims();
        created.swap(mNew);
        mOld.clear();
    }
    hand(created);
}


void GarbageIntent::queueNew(const Garbage::Entry &entry) {
    {
        cor::ObjectLocker ol(mMutex, "queueNew");
        if (mNew.erase(entry) == 0)
            return;
        releaseClaim(entry);
    }
    hand({entry});
}


void GarbageIntent::finish() {
    cor::ObjectLocker ol(mMutex, "finish");
    releaseClaims();
    mNew.clear();
}


// mMutex is held (or, in the destructor, nothing else can use this)
void GarbageIntent::releaseClaims() {
    for (const std::string &fileName : mClaimed)
        mGarbage.release(fileName);
    mClaimed.clear();
}


// mMutex is held
void GarbageIntent::releaseClaim(const Garbage::Entry &entry) {
    const std::string fileName = mGarbage.mDataBase.getFileNamer().nameOf(entry.mNodeAddress, entry.mType);
    if (mClaimed.erase(fileName) != 0)
        mGarbage.release(fileName);
}


// Each record is appended before the change it covers, one line per
// entry, in a single write: if the process dies during the write, the
// change was never made, and load() ignores the partial line. (Not
// fsync'd: this covers the process dying, not the machine.)
void GarbageIntent::write(const std::vector<Garbage::Entry> &entries) {
    std::string text;
    Json::FastWriter writer;
    for (const Garbage::Entry &entry : entries) {
        Json::Value v;
        v["t"] = fileTypeToString(entry.mType);
        entry.mNodeAddress.getTimePath().toJson(v["p"]);
        entry.mNodeAddress.getVersion().toJson(v["v"]);
        v["c"] = entry.mNodeAddress.getColumn().getLiteral();
        v["l"] = (Json::UInt64) entry.mNodeAddress.getLayer();
        v["k"] = (int) entry.mNodeAddress.getKind();
        text += writer.write(v);
    }

    if (!mWritten)
        cor::filesystem::makePath(mFileName);
    cor::File file(mFileName, O_WRONLY | O_CREAT | O_APPEND, S_IRUSR | S_IWUSR | S_IRGRP | S_IROTH);
    file.writeAll(text.data(), text.size());
    file.close();
    mWritten = true;
    crashPoint();
}


void GarbageIntent::load(const std::string &fileName, std::vector<Garbage::Entry> &entries) {
    std::ifstream ifs(fileName);
    std::string line;
    Json::Reader reader;
    while (std::getline(ifs, line)) {
        Json::Value v;
        if (line.empty() || !reader.parse(line, v) || !v.isObject() || !v.isMember("v"))
            break; // the partly written last line of a process that died

        ChunkRow path;
        path.fromJson(v["p"]);
        Version version;
        version.fromJson(v["v"]);
        NodeAddress ta(path, version);
        ta.setColumn(ColumnName(v["c"].asString()));
        ta.setLayer((size_t) v["l"].asUInt64());
        ta.setKind((AddressKind) v["k"].asInt());
        entries.emplace_back(ta, stringToFileType(v["t"].asString()));
    }
}


void GarbageIntent::hand(const std::set<Garbage::Entry> &entries) {
    if (entries.empty())
        return;
    GarbageIntentPtr self = shared_from_this();
    {
        cor::ObjectLocker ol(mMutex, "hand");
        mOutstanding += entries.size();
    }
    for (const Garbage::Entry &entry : entries)
        mGarbage.insert(entry, self);
}


void GarbageIntent::processed(bool failed) {
    cor::ObjectLocker ol(mMutex, "processed");
    mOutstanding--;
    if (failed)
        mAbandoned = true;
}


} //  end namespace
