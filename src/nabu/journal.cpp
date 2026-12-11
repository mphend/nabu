//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <string.h>

#include <openssl/evp.h>

#include <mcor/binary.h>
#include <nabu/record.h>

#include "label_state.h"
#include "data_file.h"
#include "database_imp.h"
#include "filenamer.h"
#include "journal.h"
#include "leak_detector.h"
#include "profiler.h"
#include "version.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

const uint32_t normalVersion = 1;
const uint32_t copiedVersion = 2;

namespace nabu {
const unsigned char magic[] = {0x4d, 0x49, 0x4e, 0x41};


JournalImp::JournalImp(LabelState *label, const ColumnName &column) : mColumnAddress(column),
                                                                   mLabel(label),
                                                                   mMutex("JournalImp") {
    LeakDetector::get().increment("JournalImp");
}


// again, this constructor only used for utility of parsing a file
JournalImp::JournalImp(const std::string &fileName) : mLabel(NULL),
                                                      mMutex("JournalImp") {
    LeakDetector::get().increment("JournalImp");
    parseFile(fileName);
}


JournalImp::~JournalImp() {
    LeakDetector::get().decrement("JournalImp");
}


void JournalImp::read(const cor::BigNumberRange &timeRange, RecordVector &records, bool exclusiveBeginning) {
    cor::ObjectLocker ol(mMutex);

    DEBUG_LOCAL("[JournalImp::read] Printing all records...%s\n", "");
    if (DEBUG) {
        RecordMap::const_iterator rr = mRecords.cbegin();
        for (; rr != mRecords.cend(); rr++) {
            DEBUG_LOCAL("[JournalImp::read] Record [%s]: [%s]\n", rr->first.print().c_str(),
                        rr->second.toString().c_str());
        }
    }
    DEBUG_LOCAL("[JournalImp::read] Printing all records: Done.%s\n", "");

    // DEFENSIVE
    if (!timeRange.valid())
        throw cor::Exception("JournalImp::read() -- 'Invalid' time range passed");

    records.clear();

    RecordMap::const_iterator i = mRecords.lower_bound(timeRange.first());
    if (i == mRecords.end())
        return;
    if (exclusiveBeginning)
        i++;

    RecordMap::const_iterator end = mRecords.upper_bound(timeRange.final());

    // can't tell how many records exist between iterators, so add them
    // individually
    for (; i != end; i++)
        records.push_back(i->second);
}


bool JournalImp::read(const BigNumber &time, Record &records) {
    cor::ObjectLocker ol(mMutex);

    RecordMap::const_iterator i = mRecords.find(time);
    if (i == mRecords.end())
        return false;
    records = i->second;
    return true;
}


void JournalImp::append(RecordVector &records) {
    DEBUG_LOCAL("JournalImp::append() -- appending %zu records to %s\n", records.size(),
                mColumnAddress.getLiteral().c_str());
    cor::ObjectLocker ol(mMutex);

    Version version;
    version.asNumber(normalVersion);
    std::string fileName = mLabel->getDatabaseImp().getFileNamer().nameOf(
        mColumnAddress, ChunkRow(), version, FileType::eJournal);

    // create the file, if necessary
    if (!cor::filesystem::exists(fileName)) {
        DEBUG_LOCAL("JournalImp::Append() -- creating new file '%s'\n", fileName.c_str());
        cor::filesystem::makePath(fileName);
        cor::File file(fileName, O_CREAT | O_RDWR, S_IRWXU | S_IRWXG | S_IROTH);
        writeHeader(file);
    }

    size_t skipped = 0;
    {
        cor::File file(fileName, O_WRONLY | O_APPEND);

        BigNumber last = getLastTime();
        for (size_t i = 0; i < records.size(); i++) {
            // DEFENSIVE -- ignore any records newer than the last one held already
            if (last.valid() && (records[i].getTime() <= last)) {
                skipped++;
                continue;
            }
            mRecords[records[i].getTime()] = records[i];
            writeRecord(file, records[i]);
        }

        DEBUG_LOCAL("JournalImp::append() -- wrote %zu records, skipped %zu\n", records.size() - skipped, skipped);
        file.sync();
    }

    if (skipped != 0) {
        printf("JournalImp::append() -- Warning, skipped %zu stale records writing to %s\n",
               skipped, mColumnAddress.getLiteral().c_str());
    }
}


cor::BigNumberRange JournalImp::extents() const {
    cor::ObjectLocker ol(mMutex);
    if (mRecords.empty())
        return cor::BigNumberRange(); // invalid

    RecordMap::const_iterator back = mRecords.end();
    back--;
    return cor::BigNumberRange(mRecords.begin()->first, back->first);
}


/* File format
 *
 * MAGIC                         <4 bytes> 0x4D494E41 ("MINA")
 * VERSION                       <2 bytes> 0x00000001
 *
 * (version 1)
 * <Record 1>
 * <Record 2>
 * ...
 *
 * Record Format (version 1)
 * UTC SECONDS + NANOSECONDS    <4 bytes + 4 bytes>
 * RECORD SIZE                  <4 bytes>
 * DATA
 * MD5 of record                <16 bytes>
 *
 */

void JournalImp::load() {
    getProfiler().count("JournalImp::load");

    std::string glob = mLabel->getDatabaseImp().getFileNamer().journalGlob(mLabel->getLiteral(), mColumnAddress);

    std::vector<std::string> fileNames;
    cor::filesystem::findFilenames(glob, fileNames);

    if (fileNames.empty()) {
        DEBUG_LOCAL("No files found for journal '%s'", mColumnAddress.getLiteral().c_str());
        return;
    }

    for (size_t j = 0; j < fileNames.size(); j++) {
        parseFile(fileNames[j]);
    }

    DEBUG_LOCAL("JournalImp::load() -- read %zu records for %s from %zu files\n",
                mRecords.size(), mColumnAddress.getLiteral().c_str(), fileNames.size());
}


void JournalImp::parseFile(const std::string &filename) {
    cor::File file(filename, O_RDONLY);

    size_t i = 0;

    try {
        unsigned char buffer[20];
        size_t n = file.read((char *) buffer, 4);

        if ((n != 4) || (strncmp((char *) buffer, (char *) magic, sizeof(magic)) != 0))
            throw cor::Exception("Invalid MAGIC");

        n = file.read((char *) buffer, 2);
        if ((n != 2))
            throw cor::Exception("EOF encountered reading VERSION");
        unsigned int version = cor::unpack16(buffer);
        if (version != 1)
            throw cor::Exception("Unsupported data file version %d", version);

        while (true) {
            // compute md5
            EVP_MD_CTX* ctx = EVP_MD_CTX_new();
            EVP_DigestInit_ex(ctx, EVP_md5(), nullptr);

            // read timestamp
            const size_t timeStampSize = 16; // two 64-bit values, sec and asec
            n = file.read((char *) buffer, timeStampSize);

            // if journal is complete and written cleanly, this is the expected
            // EOF
            if (n == 0) {
                break;
            }

            if (n != timeStampSize)
                throw cor::Exception("EOF encountered reading timestamp in record %d", i);

            int64_t sec = cor::unpack64(buffer);
            int64_t asec = cor::unpack64(buffer + 8);
            EVP_DigestUpdate(ctx, buffer, timeStampSize);

            n = file.read((char *) buffer, 4);
            if (n != 4)
                throw cor::Exception("EOF encountered reading size for record %d", i);
            size_t recordSize = cor::unpack32(buffer);
            EVP_DigestUpdate(ctx, buffer, 4);

            Record record;
            // XXX need to support TRR type as well here
            record.setTime(BigNumber(sec, asec));
            record.mData.reset(new std::vector<unsigned char>);
            record.mData->resize(recordSize);

            n = file.read((char *) record.mData->data(), recordSize);
            if (n != recordSize)
                throw cor::Exception("EOF encountered reading data for record %d", i);
            EVP_DigestUpdate(ctx, record.mData->data(), recordSize);

            n = file.read((char *) buffer, 16);
            if (n != 16)
                throw cor::Exception("EOF encountered reading checksum");

            unsigned char md[EVP_MAX_MD_SIZE] = {};
            unsigned int md5Len = 0;
            EVP_DigestFinal_ex(ctx, md, &md5Len);
            EVP_MD_CTX_free(ctx);
            for (size_t i = 0; i < EVP_MAX_MD_SIZE; i++) {
                if (md[i] != buffer[i]) {
                    printf("Checksum error in record %zu, skipping\n", i);
                }
            }

            mRecords[record.getTime()] = record;
        }
    } catch (const cor::Exception &err) {
        printf("Incomplete or corrupted journal file '%s': %s\n", filename.c_str(), err.what());
        printf("%zu records recovered\n", i);
    }
}


// clear all records up to and including final, rendering a new
// journal file
void JournalImp::clear(const BigNumber &final) {
    cor::ObjectLocker ol(mMutex);

    // remove the records from the collection
    {
        RecordMap::iterator fi = mRecords.upper_bound(final);
        if (fi == mRecords.end()) {
            DEBUG_LOCAL("JournalImp::clear() -- no records to clear from %s", mColumnAddress.getLiteral().c_str());
        }
        mRecords.erase(mRecords.begin(), fi);
    }

    getProfiler().count("JournalImp::clear");

    // render a new journal file of the remaining records
    ChunkRow tpIgnored;
    Version version;
    version.asNumber(copiedVersion);
    std::string fileName =
            mLabel->getDatabaseImp().getFileNamer().nameOf(mColumnAddress,
                                                            tpIgnored,
                                                            version,
                                                            FileType::eJournal);

    cor::filesystem::makePath(fileName);
    cor::File file(fileName, O_WRONLY | O_CREAT, S_IRWXU | S_IRWXG | S_IROTH);

    writeHeader(file);

    RecordMap::const_iterator i = mRecords.begin();
    for (size_t n = 0; i != mRecords.end(); i++, n++) {
        const Record &r = i->second;
        try {
            writeRecord(file, r);
        } catch (const cor::Exception &err) {
            // append record number and re-throw
            throw cor::Exception("%s : journal record %ld in %s",
                                 err.what(),
                                 n,
                                 fileName.c_str());
        }
    }

    DEBUG_LOCAL("DataFile::Write of %zu records to %s complete\n", mRecords.size(), fileName.c_str());

    version.asNumber(normalVersion);
    std::string standardName =
            mLabel->getDatabaseImp().getFileNamer().nameOf(mColumnAddress,
                                                            tpIgnored,
                                                            version,
                                                            FileType::eJournal);
    // remove the old journal file
    cor::filesystem::remove(standardName);

    // rename the new journal file to the permanent name
    file.rename(standardName);
}


void JournalImp::writeHeader(cor::File &file) {
    size_t n = file.write((char *) magic, 4);
    if (n != 4)
        throw cor::Exception("EOF writing magic");

    unsigned char buffer[20];
    cor::pack16(buffer, 1);
    n = file.write((char *) buffer, 2);
    if ((n != 2))
        throw cor::Exception("EOF writing VERSION");
}


void JournalImp::writeRecord(cor::File &file, Record r) {
    EVP_MD_CTX* ctx = EVP_MD_CTX_new();
    EVP_DigestInit_ex(ctx, EVP_md5(), nullptr);

    unsigned char buffer[20];
    cor::pack64(buffer, r.getTime().integerPart());
    cor::pack64(buffer + 8, r.getTime().fractionalPart());
    size_t n = file.write((char *) buffer, 8);
    if (n != 8)
        throw cor::Exception("EOF writing timestamp in record");
    EVP_DigestUpdate(ctx, buffer, 8);

    cor::pack32(buffer, r.mData->size());
    n = file.write((char *) buffer, 4);
    if (n != 4)
        throw cor::Exception("EOF writing size for record");
    EVP_DigestUpdate(ctx, buffer, 4);

    n = file.write((char *) r.mData->data(), r.mData->size());
    if (n != r.mData->size())
        throw cor::Exception("EOF writing data for record");
    EVP_DigestUpdate(ctx, r.mData->data(), r.mData->size());

    unsigned char md[EVP_MAX_MD_SIZE] = {};
    unsigned int md5Len = 0;
    EVP_DigestFinal_ex(ctx, md, &md5Len);
    EVP_MD_CTX_free(ctx);
    n = file.write((char *) md, EVP_MAX_MD_SIZE);
    if (n != EVP_MAX_MD_SIZE)
        throw cor::Exception("EOF writing checksum");
}
}
