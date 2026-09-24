//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <string.h>
#include <stdio.h>

#include <openssl/evp.h>

#include <mcor/binary.h>
#include <mcor/strutil.h>
#include <json/json.h>
#include <json/writer.h>
#include <zlib.h>

#include "exception.h"
#include "context.h"
#include "data_file.h"
#include "leak_detector.h"
#include "profiler.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

#define JSON_SIZE_LIMIT 100000
#define RECORD_SIZE_LIMIT 100000000

#define CHUNK 26214

namespace nabu {
const uint16_t currentVersion = 4;


std::string
CompressionString(CompressionType c) {
    if (c == eZlibCompression)
        return "zlib compressed";
    else
        return "uncompressed";
}


DataFile::DataFile(const std::string &name) : mName(name),
                                              mFormatVersion(0),
                                              mCount(0),
                                              mCompressionType(eZlibCompression),
                                              mUncompressedSize(0) {
    LeakDetector::get().increment("DataFile");
}


DataFile::~DataFile() {
    LeakDetector::get().decrement("DataFile");
}


const unsigned char magic[] = {0xed, 0xae, 0xfd, 0xaf};

/* File format
 *
 * MAGIC                         <4 bytes> 0xaeedaffd
 * VERSION                       <2 bytes> 0x00000003
 *
 * (version <= 3)
 *    earliest record : UTC SECONDS + NANOSECONDS    <4 bytes + 4 bytes>
 *    latest record   : UTC SECONDS + NANOSECONDS    <4 bytes + 4 bytes>
 * (version > 3)
 *    earliest record : UTC SECONDS + FEMPTOSECONDS  <8 bytes + 8 bytes>
 *    latest record   : UTC SECONDS + NANOSECONDS    <8 bytes + 8 bytes>
 *
 * NUMBER OF RECORDS IN FILE     <4 bytes>
 *
 * (version >= 3)
 *     compression type : <2 bytes>
 *                        0 -- none
 *                        1 -- zlib
 *     compressed bytes : <4 bytes>
 *        number of record bytes compressed (uncompressed size of records)
 *
 * (version >= 2)
 *     MD5 of header (everything after VERSION up to here)
 *
 * RECORD x NUMBER OF RECORDS IN FILE, possibly compressed
 *
 * MD5 OF ALL UNCOMPRESSED RECORD BYTES (itself not compressed)    <16 bytes>
 *
 * Record Format
 * (version <= 3)
 *    UTC SECONDS + NANOSECONDS     <4 bytes + 4 bytes>
 *    UTC SECONDS + NANOSECONDS     <4 bytes + 4 bytes>
 *    (TRR records only) ENDING UTC SECONDS + NANOSECONDS     <4 bytes + 4 bytes>
 *    (Region records only) demarcation type <4 bytes>
 *    (Searchable records only) JSON size <4 bytes>
 *
 * (version > 3)
 *    UTC SECONDS + ATTOSECONDS   <8 bytes + 8 bytes>
 *    ENDING UTC SECONDS + ATTOSECONDS   <8 bytes + 8 bytes>
 *    demarcation type <4 bytes>
 *    JSON size <4 bytes>
 *    DATA SIZE                   <4 bytes>
 *    JSON
 *    DATA
 *
 */

void DataFile::readHeaderOnly() {
    EVP_MD_CTX* ctx = EVP_MD_CTX_new();
    EVP_DigestInit_ex(ctx, EVP_md5(), nullptr);

    cor::File file(mName, O_RDONLY);
    readHeaderOnly(file, ctx);
    EVP_MD_CTX_free(ctx);
}


void DataFile::readHeaderOnly(cor::File &file, void *ctxPtr) {
    getProfiler().count("DataFile::ReadHeaderOnly");

    EVP_MD_CTX* ctx = (EVP_MD_CTX*) ctxPtr;

    unsigned char buffer[100];
    size_t n = file.read((char *) buffer, 4);
    if ((n != 4) || (strncmp((char *) buffer, (char *) magic, sizeof(magic)) != 0))
        throw cor::Exception("Invalid MAGIC");

    n = file.read((char *) buffer, 2);
    if ((n != 2))
        throw cor::Exception("EOF encountered reading VERSION");
    unsigned int version = cor::unpack16(buffer);
    if (version > currentVersion)
        throw cor::Exception("Unsupported data file version %d", version);

    mFormatVersion = version;
    //printf("Version = %d\n", mVersion);

    // versions 2 and greater have the first and final time in the header
    // for fast extent fetching
    if (mFormatVersion >= 2) {
        // versions 4 and higher use 64-bit time instead of 32-bit
        if (mFormatVersion > 3) {
            n = file.read((char *) buffer, 32);
            if (n != 32)
                throw cor::Exception("EOF encountered reading time range");

            int64_t sec = cor::unpack64(buffer);
            int64_t fsec = cor::unpack64(buffer + 8);
            mTimeRange.first() = cor::Time(sec, fsec);
            sec = cor::unpack64(buffer + 16);
            fsec = cor::unpack64(buffer + 24);
            mTimeRange.final() = cor::Time(sec, fsec);

            //printf("mTimeRange = %s\n", mTimeRange.print().c_str());

            EVP_DigestUpdate(ctx, buffer, 32);
        } else {
            n = file.read((char *) buffer, 16);
            if (n != 16)
                throw cor::Exception("EOF encountered reading time range");

            uint32_t sec = cor::unpack32(buffer);
            uint32_t nsec = cor::unpack32(buffer + 4);
            mTimeRange.first() = cor::Time(sec, nsec);
            sec = cor::unpack32(buffer + 8);
            nsec = cor::unpack32(buffer + 12);
            mTimeRange.final() = cor::Time(sec, nsec);

            EVP_DigestUpdate(ctx, buffer, 16);
        }
    }

    n = file.read((char *) buffer, 4);
    if (n != 4)
        throw cor::Exception("EOF encountered reading NUM RECORDS");
    size_t numRecords = cor::unpack32(buffer);
    //printf("numRecords = %ld\n", numRecords);
    EVP_DigestUpdate(ctx, buffer, 4);

    // versions 3 and higher have compression information
    if (mFormatVersion >= 3) {
        n = file.read((char *) buffer, 6);
        if (n != 6)
            throw cor::Exception("EOF encountered reading compression information");
        mCompressionType = (CompressionType) cor::unpack16(buffer);
        mUncompressedSize = cor::unpack32(buffer + 2);
        //printf("compression = %d, uncompressed size = %ld\n", (int)mCompressionType, mUncompressedSize);
        EVP_DigestUpdate(ctx, buffer, 6);
    } else {
        mCompressionType = eNoCompression;
    }

    // versions 2 and greater have a checksum for the 'header', which is
    // everything past version and up to here
    if (mFormatVersion >= 2) {
        n = file.read((char *) buffer, EVP_MAX_MD_SIZE);
        if (n != EVP_MAX_MD_SIZE)
            throw cor::Exception("EOF encountered reading header checksum");

        unsigned char md[EVP_MAX_MD_SIZE];
        unsigned int md5Len = 0;
        // snapshot via a duplicate context, so 'ctx' itself keeps
        // accumulating for the caller, exactly as the write side does for
        // its own header checksum
        EVP_MD_CTX *headerCtx = EVP_MD_CTX_new();
        EVP_MD_CTX_copy_ex(headerCtx, ctx);
        EVP_DigestFinal_ex(headerCtx, md, &md5Len);
        EVP_MD_CTX_free(headerCtx);

        // the checksum field on disk is a fixed EVP_MAX_MD_SIZE-byte width
        // (so the file format doesn't depend on which digest algorithm was
        // used), but only the first md5Len bytes are an actual digest; the
        // rest is unspecified padding on both sides and must not be compared
        for (size_t i = 0; i < md5Len; i++) {
            if (md[i] != buffer[i])
                throw cor::Exception("Header checksum error");
        }
    }

    mCount = numRecords;

    DEBUG_LOCAL("DataFile::ReadHeader from %s complete\n", mName.c_str());
    DEBUG_LOCAL("version           : %d\n", mFormatVersion);
    DEBUG_LOCAL("compression       : %s\n", CompressionString(mCompressionType).c_str());
    DEBUG_LOCAL("time range        : %s\n", mTimeRange.print().c_str());
    DEBUG_LOCAL("count             : %zu\n", mCount);
    DEBUG_LOCAL("uncompressed size : %zu\n", mUncompressedSize);
}


bool DataFile::checkIntegrity(std::string &problem) {
    try {
        // compute md5
        EVP_MD_CTX* ctx = EVP_MD_CTX_new();
        EVP_DigestInit_ex(ctx, EVP_md5(), nullptr);

        cor::File file(mName, O_RDONLY);
        readHeaderOnly(file, ctx);

        size_t currentOffset = file.where();
        int count = file.size() - EVP_MAX_MD_SIZE - currentOffset;

        if (mCompressionType == eNoCompression) {
            char buffer[1000];
            while (count > 0) {
                size_t grab = count < sizeof(buffer) ? count : sizeof(buffer);
                size_t n = file.read(buffer, grab);
                if (n != grab)
                    throw cor::Exception("Unexpected EOF checking integrity of %s", mName.c_str());
                EVP_DigestUpdate(ctx, buffer, n);
                count -= n;
            }

            // now read MD5
            size_t n = file.read(buffer, EVP_MAX_MD_SIZE);
            if (n != EVP_MAX_MD_SIZE)
                throw cor::Exception("Unexpected EOF checking integrity of %s at MD5", mName.c_str());

            unsigned char md[EVP_MAX_MD_SIZE];
            unsigned int md5Len = 0;
            EVP_DigestFinal_ex(ctx, md, &md5Len);
            EVP_MD_CTX_free(ctx);

            for (size_t i = 0; i < md5Len; i++) {
                if (md[i] != (unsigned char) buffer[i]) {
                    //printf("    Read CS %s", cor::hexDump(buffer, EVP_MAX_MD_SIZE).c_str());
                    //printf("Computed CS %s", cor::hexDump(md, EVP_MAX_MD_SIZE).c_str());
                    throw cor::Exception("Checksum error");
                }
            }

            return true;
        } else // compressed
        {
            z_stream strm;
            // allocate inflate state
            strm.zalloc = Z_NULL;
            strm.zfree = Z_NULL;
            strm.opaque = Z_NULL;
            strm.avail_in = 0;
            strm.next_in = Z_NULL;
            int ret = inflateInit(&strm);
            if (ret != Z_OK)
                throw cor::Exception("Error initializing decompression");

            try {
                unsigned char in[CHUNK];
                unsigned char out[CHUNK];

                unsigned char buffer[100];


                // decompress until deflate stream ends or end of file
                do {
                    size_t n = file.read((char *) in, CHUNK);
                    if (n == 0)
                        break;
                    //printf("Read: %ld available\n", n);
                    strm.next_in = in;
                    strm.avail_in = n;

                    // run inflate() on input until output buffer not full
                    do {
                        strm.avail_out = CHUNK;
                        strm.next_out = out;
                        ret = inflate(&strm, Z_NO_FLUSH);
                        unsigned char *parsePtr = out;

                        switch (ret) {
                            case Z_NEED_DICT:
                                throw cor::Exception("Need dictionary for decompression");
                            case Z_STREAM_END:
                                //printf("End of inflate stream detected\n");
                                break;
                            case Z_DATA_ERROR:
                                throw cor::Exception("Data error during decompression");
                            case Z_MEM_ERROR:
                                throw cor::Exception("Memory error during decompression");
                        }
                        size_t have = CHUNK - strm.avail_out;

                        if (have != 0)
                            EVP_DigestUpdate(ctx, out, have);
                    } while (strm.avail_out == 0); // output buffer not full

                    // done when inflate() says it's done
                } while (ret != Z_STREAM_END);

                // the final 16 bytes in the file, the MD5, might be partially or
                // completely in the inflate buffer; grab whatever remains there as
                // MD5, and read any remainder directly from the file
                //printf("%ld bytes remain, copying them to CRC\n", strm.avail_in);
                memcpy(buffer, strm.next_in, strm.avail_in);
                //printf("%s\n", cor::hexDump(buffer, strm.avail_in).c_str());
                size_t n = file.read((char *) buffer + strm.avail_in, EVP_MAX_MD_SIZE - strm.avail_in);
                //printf("Read %ld CRC bytes\n", n);

                if (n + strm.avail_in != EVP_MAX_MD_SIZE)
                    throw cor::Exception("EOF encountered reading CRC");

                unsigned char md[EVP_MAX_MD_SIZE];
                unsigned int md5Len = 0;
                EVP_DigestFinal_ex(ctx, md, &md5Len);
                EVP_MD_CTX_free(ctx);

                // only the first md5Len bytes of the fixed-width on-disk
                // field are an actual digest; the rest is unspecified padding
                for (size_t i = 0; i < md5Len; i++) {
                    if (md[i] != buffer[i]) {
                        throw cor::Exception("Checksum error: \n  stored %s\ncomputed %s",
                                             cor::hexDump(buffer, md5Len).c_str(),
                                             cor::hexDump(md, md5Len).c_str());
                    }
                }

                inflateEnd(&strm);

                return true;
            } catch (...) {
                inflateEnd(&strm);
                throw;
            }
        }
    } catch (const cor::Exception &err) {
        problem = err.what();
    }

    return false;
}


// compute the size of the per-record header based on column info
size_t RecordHeaderSize(int version) {
    // version 4 and higher; 44 bytes
    return 20 + // 16 bytes for time, and 4 bytes for size
           4 + // 4 bytes for JSON size
           16 + // 16 bytes for ending timestamp
           4; // 4 bytes for demarcation type (obsolete, but kept)
}


void DataFile::read(RecordVector &records, IterationDirection direction) {
    getProfiler().count("DataFile::Read");

    // compute md5
    EVP_MD_CTX* ctx = EVP_MD_CTX_new();
    EVP_DigestInit_ex(ctx, EVP_md5(), nullptr);

    cor::File file(mName, O_RDONLY);
    readHeaderOnly(file, ctx);

    // increase the size of records to hold the data in this file
    records.resize(records.size() + mCount);

    try {
        if (mCompressionType == eNoCompression) {
            readUncompressedRecords(file, ctx, records, direction);
        } else // compressed
        {
            readCompressedRecords(file, ctx, records, direction);
        }
    } catch (cor::Exception &err) {
        err.setWhat("DataFile::Read() -- %s : %s", name().c_str(), err.what());
        throw err;
    } catch (const std::exception &err) {
        cor::Exception out;
        out.setWhat("DataFile::Read() -- %s : %s", name().c_str(), err.what());
        throw out;
    }

    DEBUG_LOCAL("DataFile::Read of %zu records from %s complete\n", records.size(), mName.c_str());
}


void DataFile::readCompressedRecords(cor::File &file,
                                EVP_MD_CTX* ctx,
                                nabu::RecordVector &records,
                                IterationDirection direction) {
    DEBUG_LOCAL("DataFile::ReadCompressed() -- Reading %zu records\n", mCount);

    if (mCount == 0)
        return;

    z_stream strm;
    // allocate inflate state
    strm.zalloc = Z_NULL;
    strm.zfree = Z_NULL;
    strm.opaque = Z_NULL;
    strm.avail_in = 0;
    strm.next_in = Z_NULL;
    int ret = inflateInit(&strm);
    if (ret != Z_OK)
        throw cor::Exception("Error initializing uncompression");

    unsigned char in[CHUNK];
    unsigned char out[CHUNK];

    unsigned char buffer[100];
    size_t nRead = 0; // number of records read from this file

    try {
        const size_t recordHeaderSize = RecordHeaderSize(mFormatVersion);

        // first data is intended for the header of the first record
        size_t headerRemainder = recordHeaderSize;
        size_t dataRemainder = 0;
        size_t jsonRemainder = 0;
        // NOTE: this is set during header parsing
        size_t jsonSize = 0;

        char jsonBuffer[CHUNK];


        Record record;
        unsigned char headerBuffer[recordHeaderSize];

        // decompress until deflate stream ends or end of file
        do {
            size_t n = file.read((char *) in, CHUNK);
            if (n == 0)
                break;
            //printf("Read: %ld available\n", n);
            strm.next_in = in;
            strm.avail_in = n;

            // run inflate() on input until output buffer not full
            do {
                strm.avail_out = CHUNK;
                strm.next_out = out;
                ret = inflate(&strm, Z_NO_FLUSH);
                unsigned char *parsePtr = out;


                switch (ret) {
                    case Z_NEED_DICT:
                        throw cor::Exception("Need dictionary for decompression");
                    case Z_STREAM_END:
                        //printf("End of inflate stream detected: where = %ld\n", file.Where());
                        //printf("current records = %ld\n", nRead);
                        break;
                    case Z_DATA_ERROR:
                        throw cor::Exception("Data error during decompression");
                    case Z_MEM_ERROR:
                        throw cor::Exception("Memory error during decompression");
                }
                size_t have = CHUNK - strm.avail_out;
                //printf("Read: have = %ld\n", have);

                while (have != 0) {
                    // searchable JSON
                    if (jsonRemainder != 0) {
                        //printf("Parsing JSON (remainder = %ld)\n", jsonRemainder);
                        size_t cnt = have > jsonRemainder ? jsonRemainder : have;
                        //printf("cnt = %ld\n", cnt);
                        memcpy(jsonBuffer + (jsonSize - jsonRemainder), parsePtr, cnt);
                        jsonRemainder -= cnt;
                        have -= cnt;
                        parsePtr += cnt;

                        if (jsonRemainder == 0) {
                            EVP_DigestUpdate(ctx, jsonBuffer, jsonSize);

                            Json::Reader reader;
                            if (!reader.parse(jsonBuffer, jsonBuffer + jsonSize, record.mDataObject))
                                throw cor::Exception("Error parsing JSON in record %ld: %s\n",
                                                     nRead,
                                                     reader.getFormattedErrorMessages().c_str());

                            // prepare for reading data
                            dataRemainder = record.mData->size();

                            // handle the case of a record with json, but no data
                            if (dataRemainder == 0) {
                                // commit this record and arm for the next header if not done
                                if (direction == eIterateForwards)
                                    records[nRead++] = record;
                                else
                                    records[records.size() - nRead++ - 1] = record;
                                if (nRead < mCount) {
                                    headerRemainder = recordHeaderSize;
                                }
                            }
                        }
                    }

                    // data
                    if (dataRemainder != 0) {
                        //printf("Parsing data (remainder = %ld)\n", dataRemainder);
                        size_t cnt = have > dataRemainder ? dataRemainder : have;
                        //printf("cnt = %ld\n", cnt);
                        memcpy(record.mData->data() + (record.mData->size() - dataRemainder), parsePtr, cnt);
                        dataRemainder -= cnt;
                        have -= cnt;
                        parsePtr += cnt;

                        // if this completes the data record, commit it and possibly prepare
                        // for the next header
                        if (dataRemainder == 0) {
                            EVP_DigestUpdate(ctx, record.mData->data(), record.mData->size());

                            /*if (columnInfo.mSearchable)
                            {
                                Json::Reader reader;
                                if (!reader.parse((const char*)record.mData->data(),
                                                  (const char*)record.mData->data() + jsonSize,
                                                  record.mDataObject))
                                {
                                    throw cor::Exception("Error parsing searchable JSON in record %ld: %s",
                                        reader.getFormattedErrorMessages().c_str(),
                                        nRead);
                                }
                            }*/
                            if (direction == eIterateForwards)
                                records[nRead++] = record;
                            else
                                records[records.size() - nRead++ - 1] = record;

                            if (nRead < mCount) {
                                headerRemainder = recordHeaderSize;
                            } else if (have != 0) {
                                // there are no more records left, but there
                                // is data to consume; something is wrong
                                throw cor::Exception("Corrupted or mis-typed data file");
                            }
                        }
                    }

                    // header
                    if (headerRemainder != 0) {
                        //printf("Parsing header (remainder = %ld)\n", headerRemainder);
                        size_t cnt = have > headerRemainder ? headerRemainder : have;
                        //printf("cnt = %ld\n", cnt);
                        memcpy(headerBuffer + recordHeaderSize - headerRemainder, parsePtr, cnt);
                        headerRemainder -= cnt;
                        have -= cnt;
                        parsePtr += cnt;

                        // if that is a complete header, parse it and prepare for the
                        // data that follows
                        if (headerRemainder == 0) {
                            const unsigned char *headerPtr = headerBuffer;
                            // parse the header and set up the Record
                            if (mFormatVersion <= 3) {
                                throw cor::Exception("Obsolete data format encountered");
                            } else {
                                // order of argument evaluation within a single
                                // call expression is unspecified, so each
                                // pointer-advancing unpack64() needs its own
                                // statement -- combining two calls as
                                // constructor arguments risked reading these
                                // 4 fields out of the order they were written
                                uint64_t bt1Int = cor::unpack64(&headerPtr);
                                uint64_t bt1Frac = cor::unpack64(&headerPtr);
                                uint64_t bt2Int = cor::unpack64(&headerPtr);
                                uint64_t bt2Frac = cor::unpack64(&headerPtr);
                                BigNumber bt1(bt1Int, bt1Frac);
                                BigNumber bt2(bt2Int, bt2Frac);

                                record.setTimeRange(cor::TimeRange(bt1, bt2));
                            }

                            if (mFormatVersion > 3) {
                                cor::unpack32(&headerPtr);
                                // This was previously demarcation. Keeping it here for consistency with write code  documentation.
                                //printf("Read demarcation %d\n", record.mDemarcation);
                            }

                            /*if ((mVersion > 3) || columnInfo.mSearchable)
                            {
                                jsonSize = cor::unpack32(&headerPtr);
                                //printf("Read jsonSize %ld\n", jsonSize);
                            }*/
                            jsonSize = cor::unpack32(&headerPtr);

                            size_t recordSize = cor::unpack32(&headerPtr);
                            EVP_DigestUpdate(ctx, headerBuffer, recordHeaderSize);

                            // SANITY
                            //printf("jsonSize = %ld, limit = %u\n", jsonSize, JSON_SIZE_LIMIT);
                            if (jsonSize > JSON_SIZE_LIMIT) {
                                std::string what;
                                if (!checkIntegrity(what))
                                    throw cor::Exception("Corrupted file %s: %s", name().c_str(), what.c_str());
                                throw cor::Exception("File %s is uncorrupted but has too large JSON size (%ld): "
                                                     "this may be from an incompatible version of the Nabu database",
                                                     name().c_str(), jsonSize);
                            }
                            //printf("recordSize = %ld, limit = %u\n", recordSize, RECORD_SIZE_LIMIT);
                            if (recordSize > RECORD_SIZE_LIMIT) {
                                std::string what;
                                if (!checkIntegrity(what))
                                    throw cor::Exception("Corrupted file %s: %s", name().c_str(), what.c_str());
                                throw cor::Exception("File %s is uncorrupted but has too large record count (%ld): "
                                                     "this may be from an incompatible version of the Nabu database",
                                                     name().c_str(), recordSize);
                            }

                            record.mData.reset(new std::vector<unsigned char>);
                            record.mData->resize(recordSize);
                            /*printf("header: time = %s, jsonSize = %ld, recordSize = %ld\n",
                                   record.getTime().print().c_str(),
                                   jsonSize,
                                   recordSize);*/

                            // if there is searchable JSON, parse that next; else move
                            // on to data
                            if (jsonSize != 0)
                                jsonRemainder = jsonSize;
                            else
                                dataRemainder = recordSize;

                            // handle the case of a record with no json or data
                            if ((jsonRemainder == 0) && (dataRemainder == 0)) {
                                // commit this record and arm for the next header if not done
                                if (direction == eIterateForwards)
                                    records[nRead++] = record;
                                else
                                    records[records.size() - nRead++ - 1] = record;

                                if (nRead < mCount) {
                                    headerRemainder = recordHeaderSize;
                                } else if (have != 0) {
                                    // there are no more records left, but there
                                    // is data to consume; something is wrong
                                    throw cor::Exception("Corrupted or mis-typed data file");
                                }
                            }
                        }
                    }
                } // end while have != 0
            } while (strm.avail_out == 0); // output buffer not full

            // done when inflate() says it's done
        } while (ret != Z_STREAM_END);


        // DEFENSIVE
        if (nRead != mCount)
            throw cor::Exception("Did not decompress the expected number of records; got %ld, expected %ld",
                                 nRead,
                                 mCount);

        // the final N bytes in the file, the hash, might be partially or
        // completely in the inflate buffer; grab whatever remains there as
        // hash, and read any remainder directly from the file

        memcpy(buffer, strm.next_in, strm.avail_in);
        // EVP_MAX_MD_SIZE bytes are used on-disk to store the hash, despite
        // the MD5 algorithm not using all of them. The rest are pad.
        size_t n = file.read((char *) buffer + strm.avail_in, EVP_MAX_MD_SIZE - strm.avail_in);

        if (n + strm.avail_in != EVP_MAX_MD_SIZE) {
            printf("where = %zu\n", file.where());
            throw cor::Exception("EOF encountered reading CRC: read = %ld, remainder = %ld, total expected = %ld",
                                 n,
                                 strm.avail_in,
                                 EVP_MAX_MD_SIZE);
        }

        unsigned char md[EVP_MAX_MD_SIZE];
        unsigned int md5Len = 0;
        EVP_DigestFinal_ex(ctx, md, &md5Len);
        EVP_MD_CTX_free(ctx);
        // only the first md5Len bytes of the fixed-width on-disk field are
        // an actual digest; the rest is unspecified padding
        for (size_t i = 0; i < md5Len; i++) {
            if (md[i] != buffer[i]) {
                throw cor::Exception("Checksum error: \n  stored %s\ncomputed %s",
                                     cor::hexDump(buffer, EVP_MAX_MD_SIZE).c_str(),
                                     cor::hexDump(md, EVP_MAX_MD_SIZE).c_str());
            }
        }
    } catch (...) {
        inflateEnd(&strm);
        throw;
    }

    inflateEnd(&strm);
}


void DataFile::readUncompressedRecords(cor::File &file,
                                  EVP_MD_CTX* ctx,
                                  nabu::RecordVector &records,
                                  IterationDirection direction) {
    unsigned char buffer[100];

    DEBUG_LOCAL("DataFile::readUncompressed() -- Reading %zu records\n", mCount);
    //printf("version = %d\n", mVersion);
    for (size_t i = 0; i < mCount; i++) {
        Record record;

        // time of record (ePIT) or beginning of record (eTRR)
        cor::Time begin;
        if (mFormatVersion <= 3) {
            size_t n = file.read((char *) buffer, 8);
            if (n != 8)
                throw cor::Exception("EOF encountered reading timestamp in record %d", i);

            struct timespec ts;
            ts.tv_sec = cor::unpack32(buffer);
            ts.tv_nsec = cor::unpack32(buffer + 4);
            begin = ts;
            EVP_DigestUpdate(ctx, buffer, 8);
        } else {
            size_t n = file.read((char *) buffer, 16);
            if (n != 16)
                throw cor::Exception("EOF encountered reading timestamp in record %d", i);

            BigNumber bt(cor::unpack64(buffer), cor::unpack64(buffer + 8));
            EVP_DigestUpdate(ctx, buffer, 16);
            begin = cor::Time(bt);
        }
        //printf("begin = %s\n", begin.print().c_str());

        // ending timestamp
        if (mFormatVersion <= 3)
            throw cor::Exception("Obsolete data file format");

        //if ((mVersion > 3) || columnInfo.mRecordType == eTRR)
        {
            cor::Time end;
            if (mFormatVersion <= 3) {
                throw cor::Exception("Obsolete data file format");
                /*
                size_t n = file.Read((char*)buffer, 8);
                if (n != 8)
                    throw cor::Exception("EOF encountered reading timestamp in record %d", i);

                struct timespec endTs;
                endTs.tv_sec = cor::unpack32(buffer);
                endTs.tv_nsec = cor::unpack32(buffer + 4);
                end = endTs;
                EVP_DigestUpdate(ctx, buffer, 8);*/
            } else {
                size_t n = file.read((char *) buffer, 16);
                if (n != 16)
                    throw cor::Exception("EOF encountered reading timestamp in record %d", i);

                BigNumber bt(cor::unpack64(buffer),cor::unpack64(buffer + 8));
                end = bt;
                EVP_DigestUpdate(ctx, buffer, 16);
                //printf("end = %s\n", end.print().c_str());
            }

            record.setTimeRange(cor::TimeRange(begin, end));
        }
        //else
        // {
        //    record.SetTime(begin);
        // }
        DEBUG_LOCAL("DataFile::readUncompressed() -- record %zu: %s\n", i, record.mTimeRange.print().c_str());

        //if (mVersion > 3)
        {
            size_t n = file.read((char *) buffer, 4);
            if (n != 4)
                throw cor::Exception("EOF encountered reading demarcation type for record %d", i);
            // this used to be 'demarcation' for Regions, no longer supported
            EVP_DigestUpdate(ctx, buffer, 4);
        }

        // searchable JSON
        size_t jsonSize = 0;
        //if ((mVersion > 3) || columnInfo.mSearchable)
        {
            // size of JSON
            size_t n = file.read((char *) buffer, 4);
            if (n != 4)
                throw cor::Exception("EOF encountered reading JSON size for record %ld", i);
            jsonSize = cor::unpack32(buffer);
            EVP_DigestUpdate(ctx, buffer, 4);
        }
        DEBUG_LOCAL("DataFile::readUncompressed() -- record %zu: jsonSize %zu\n", i, jsonSize);

        // size of record
        size_t n = file.read((char *) buffer, 4);
        if (n != 4)
            throw cor::Exception("EOF encountered reading size for record %ld", i);
        size_t recordSize = cor::unpack32(buffer);
        EVP_DigestUpdate(ctx, buffer, 4);
        DEBUG_LOCAL("DataFile::readUncompressed() -- record %zu: recordSize %zu\n", i, recordSize);

        // SANITY
        if (jsonSize > JSON_SIZE_LIMIT) {
            std::string what;
            if (!checkIntegrity(what))
                throw cor::Exception("Corrupted file %s: %s", name().c_str(), what.c_str());
            throw cor::Exception("File %s is uncorrupted but has too large JSON size (%ld): "
                                 "this may be from an incompatible version of the Nabu database",
                                 name().c_str(), jsonSize);
        }
        if (recordSize > RECORD_SIZE_LIMIT) {
            std::string what;
            if (!checkIntegrity(what))
                throw cor::Exception("Corrupted file %s: %s", name().c_str(), what.c_str());
            throw cor::Exception("File %s is uncorrupted but has too large record count (%ld): "
                                 "this may be from an incompatible version of the Nabu database",
                                 name().c_str(), recordSize);
        }

        // JSON payload
        if (jsonSize != 0) {
            char jsonBuffer[jsonSize];
            n = file.read(jsonBuffer, jsonSize);
            if (n != jsonSize)
                throw cor::Exception("EOF encountered reading JSON record %ld", i);

            // parse JSON
            Json::Reader reader;
            if (!reader.parse(std::string(jsonBuffer, jsonSize), record.mDataObject))
                throw cor::Exception("Bad JSON in searchable record %ld: %s", i,
                                     reader.getFormattedErrorMessages().c_str());

            EVP_DigestUpdate(ctx, jsonBuffer, jsonSize);
        }

        record.mData.reset(new std::vector<unsigned char>);
        record.mData->resize(recordSize);

        n = file.read((char *) record.mData->data(), recordSize);
        if (n != recordSize)
            throw cor::Exception("EOF encountered reading data (size %ld) for record %d", recordSize, i);
        EVP_DigestUpdate(ctx, record.mData->data(), recordSize);

        if (direction == eIterateForwards)
            records[i] = record;
        else
            records[records.size() - i - 1] = record;
    }

    DEBUG_LOCAL("DataFile::readUncompressed() -- Reading checksum%s\n", "");
    size_t n = file.read((char *) buffer, EVP_MAX_MD_SIZE);
    if (n != EVP_MAX_MD_SIZE)
        throw cor::Exception("EOF encountered reading checksum");

    unsigned char md[EVP_MAX_MD_SIZE];
    unsigned int md5Len = 0;
        EVP_DigestFinal_ex(ctx, md, &md5Len);
        EVP_MD_CTX_free(ctx);
    // only the first md5Len bytes of the fixed-width on-disk field are an
    // actual digest; the rest is unspecified padding
    for (size_t i = 0; i < md5Len; i++) {
        if (md[i] != buffer[i])
            throw cor::Exception("Checksum error");
    }
}


size_t CompressStreamToFile(cor::File &file, z_stream &strm, unsigned char *out, bool finish) {
    DEBUG_LOCAL("Compressing %d bytes to file %s\n", strm.avail_in, file.getName().c_str());
    size_t wrote = 0;
    do {
        strm.avail_out = CHUNK;
        strm.next_out = out;
        int ret = deflate(&strm, finish ? Z_FINISH : Z_NO_FLUSH);
        // DEFENSIVE; should only happen if stream state is clobbered by someone
        if (ret == Z_STREAM_ERROR)
            throw cor::Exception("Error compressing data file: %d\n", ret);

        size_t have = CHUNK - strm.avail_out;
        wrote += have;
        //printf("Write: have = %ld\n", have);
        file.writeAll((char *) out, have);
    } while (strm.avail_out == 0);

    //printf("   Wrote %ld compressed bytes\n", wrote);

    return wrote;
}


Version DataFile::write(const RecordVector &records,
                IterationDirection direction,
                CompressionType compress
) {
    DEBUG_LOCAL("DataFile::Write %s %zu records, %s\n",
                mName.c_str(),
                records.size(),
                CompressionString(compress).c_str());

    // this is version of the file format, not the metadata version
    mFormatVersion = currentVersion;

    nabu::Version r;

    cor::TimeRange tr;
    if (!records.empty()) {
        tr = cor::TimeRange(records.front().mTimeRange.first(), records.back().mTimeRange.final());
    }
    Context ("DataFile::Write %d records, time range %s", records.size(), tr.print().c_str());

    try {
        mCompressionType = compress;

        getProfiler().count("DataFile::Write");
        cor::filesystem::makePath(mName);
        cor::File file(mName, O_WRONLY | O_CREAT | O_TRUNC, S_IRWXU | S_IRWXG | S_IROTH);

        size_t n = file.write((char *) magic, 4);
        if (n != 4)
            throw cor::Exception("EOF writing magic");

        unsigned char buffer[100];
        cor::pack16(buffer, currentVersion);
        n = file.write((char *) buffer, 2);
        if ((n != 2))
            throw cor::Exception("EOF writing VERSION");

        // compute md5
        EVP_MD_CTX* ctx = EVP_MD_CTX_new();
        EVP_DigestInit_ex(ctx, EVP_md5(), nullptr);

        // time ranges in file
        cor::TimeRange tr;
        if (records.empty()) // DEFENSIVE
        {
            printf("!!!! Writing data file with no data in it\n\n");

            // make first > final, which is Invalid
            tr.first() = cor::Time(1);
            tr.final() = cor::Time(0);
        } else {
            tr = cor::TimeRange(records.front().mTimeRange.first(), records.back().mTimeRange.final());
        }

        cor::pack64(buffer, tr.first().secondPortion());
        cor::pack64(buffer + 8, tr.first().attoSecondPortion());
        cor::pack64(buffer + 16, tr.final().secondPortion());
        cor::pack64(buffer + 24, tr.final().attoSecondPortion());
        EVP_DigestUpdate(ctx, buffer, 32);
        n = file.write((char *) buffer, 32);
        if (n != 32)
            throw cor::Exception("EOF writing header timerange");

        cor::pack32(buffer, records.size());
        n = file.write((char *) buffer, 4);
        if (n != 4)
            throw cor::Exception("EOF writing NUM RECORDS");
        EVP_DigestUpdate(ctx, buffer, 4);

        const size_t recordHeaderSize = RecordHeaderSize(mFormatVersion);

        // compression info
        cor::pack16(buffer, mCompressionType);
        // total compressed size is:
        //   total data size
        //   recordHeaderSize per record
        mUncompressedSize = records.totalSize() + (recordHeaderSize * records.size());
        cor::pack32(buffer + 2, mUncompressedSize);
        n = file.write((char *) buffer, 6);
        if (n != 6)
            throw cor::Exception("EOF writing compression info");
        EVP_DigestUpdate(ctx, buffer, 6);

        // md5 up to this point (the header); snapshotted via a duplicate
        // context so that 'ctx' itself keeps accumulating through the
        // records that follow, for the whole-file digest finalized below
        {
            // write EVP_MAX_MD_SIZE bytes as the hash, despite some being pad
            // since MD5 is being used.
            unsigned char md[EVP_MAX_MD_SIZE];
            memset(md, 0, EVP_MAX_MD_SIZE);
            unsigned int md5Len = 0;
            EVP_MD_CTX *headerCtx = EVP_MD_CTX_new();
            EVP_MD_CTX_copy_ex(headerCtx, ctx);
            EVP_DigestFinal_ex(headerCtx, md, &md5Len);
            EVP_MD_CTX_free(headerCtx);
            n = file.write((char *) md, EVP_MAX_MD_SIZE);
            //printf("header MD5: %s\n", cor::hexDump(md, EVP_MAX_MD_SIZE).c_str());
            if (n != EVP_MAX_MD_SIZE)
                throw cor::Exception("EOF writing header checksum");
        }

        size_t compressedSize = 0;

        if (mCompressionType == eZlibCompression) {
            writeCompressedRecords(file, ctx, records, direction);
        } else {
            writeUncompressedRecords(file, ctx, records, direction);
        }

        unsigned char md[EVP_MAX_MD_SIZE];
        unsigned int md5Len = 0;
        EVP_DigestFinal_ex(ctx, md, &md5Len);
        EVP_MD_CTX_free(ctx);
        n = file.write((char *) md, EVP_MAX_MD_SIZE);
        //printf("File MD5: %s\n", cor::hexDump(md, EVP_MAX_MD_SIZE).c_str());
        if (n != EVP_MAX_MD_SIZE)
            throw cor::Exception("EOF writing file checksum");

        r.fromHash(&md);
    } catch (cor::Exception &err) {
        err.setWhat("DataFile::Write() -- %s : %s", name().c_str(), err.what());
        throw err;
    } catch (const std::exception &err) {
        cor::Exception out;
        out.setWhat("DataFile::Write() -- %s : %s", name().c_str(), err.what());
        throw out;
    }

    DEBUG_LOCAL("DataFile::Write of %zu records to %s complete\n", records.size(), mName.c_str());
    return r;
}


void DataFile::writeCompressedRecords(cor::File &file,
                                 EVP_MD_CTX* ctx,
                                 const nabu::RecordVector &records,
                                 IterationDirection direction) {
    z_stream strm;
    unsigned char in[CHUNK];
    unsigned char out[CHUNK];

    unsigned char buffer[100];

    size_t compressedSize = 0;

    const size_t recordHeaderSize = RecordHeaderSize(mFormatVersion);

    try {
        // allocate deflate state
        strm.zalloc = Z_NULL;
        strm.zfree = Z_NULL;
        strm.opaque = Z_NULL;
        int r = deflateInit(&strm, Z_DEFAULT_COMPRESSION);
        if (r != Z_OK) {
            throw cor::Exception("Error initializing compression: %d\n", r);
        }

        cor::Time t(cor::Time::eInvalid); // detect non-increasing time entries

        for (size_t i = 0; i < records.size(); i++) {
            const Record &r = direction == eIterateForwards ? records[i] : records[records.size() - 1 - i];

            // DEFENSIVE -- detect backwards slip in time
            if (t.valid() && (r.mTimeRange.first() <= BigNumber(t))) {
                throw FatalException(cor::Url(), // no specific database
                                     "non-increasing time %s detected after %s",
                                     r.printTime().c_str(),
                                     t.print().c_str());
            }
            t = r.mTimeRange.final();


            strm.avail_in = recordHeaderSize;
            strm.next_in = buffer;

            unsigned char *bufPtr = buffer;

            cor::pack64(&bufPtr, r.mTimeRange.first().integerPart());
            cor::pack64(&bufPtr, r.mTimeRange.first().fractionalPart());
            cor::pack64(&bufPtr, r.mTimeRange.final().integerPart());
            cor::pack64(&bufPtr, r.mTimeRange.final().fractionalPart());
            cor::pack32(&bufPtr, 0xdeadbeef); // previously 'demarcation'

            std::string js;
            {
                //printf("Writing searchable\n");
                Json::FastWriter writer;
                js = writer.write(r.mDataObject);

                // JSON size
                cor::pack32(&bufPtr, js.size());
            }

            //printf("Writing data size: %d\n", r.mData->size());
            cor::pack32(&bufPtr, r.mData->size());

            // write the compressed header
            compressedSize += CompressStreamToFile(file, strm, out, false);
            EVP_DigestUpdate(ctx, buffer, recordHeaderSize);

            // write the JSON
            {
                strm.avail_in = js.size();
                strm.next_in = (unsigned char *) js.data();
                compressedSize += CompressStreamToFile(file, strm, out, false);
                EVP_DigestUpdate(ctx, js.data(), js.size());
            }

            // DEFENSIVE
            if (strm.avail_in != 0)
                throw cor::Exception("1: Not all input used at end of writing compressed data stream");

            strm.next_in = r.mData->data();
            strm.avail_in = r.mData->size();
            EVP_DigestUpdate(ctx, r.mData->data(), r.mData->size());

            // run deflate() on input until output buffer not full, finish
            // compression if all of source has been read in
            compressedSize += CompressStreamToFile(file, strm, out, i == (records.size() - 1));

            // DEFENSIVE
            if (strm.avail_in != 0)
                throw cor::Exception("2: Not all input used at end of writing compressed data stream");
        } // end for all records

        //printf("Finished compression: %ld -> %ld\n", mUncompressedSize, compressedSize);
    } catch (...) {
        deflateEnd(&strm);
        throw;
    }

    deflateEnd(&strm);
}


void DataFile::writeUncompressedRecords(cor::File &file,
                                   EVP_MD_CTX* ctx,
                                   const nabu::RecordVector &records,
                                   IterationDirection direction) {
    unsigned char buffer[100];

    for (size_t i = 0; i < records.size(); i++) {
        const Record &r = direction == eIterateForwards ? records[i] : records[records.size() - 1 - i];

        cor::pack64(buffer, r.mTimeRange.first().integerPart());
        cor::pack64(buffer + 8, r.mTimeRange.first().fractionalPart());
        cor::pack64(buffer + 16, r.mTimeRange.final().integerPart());
        cor::pack64(buffer + 24, r.mTimeRange.final().fractionalPart());
        size_t n = file.write((char *) buffer, 32);
        EVP_DigestUpdate(ctx, buffer, 32);
        if (n != 32)
            throw cor::Exception("EOF writing ending timestamp in record %ld", i);
        cor::pack32(buffer, 0xdeadbeef); // previously 'demarcation'
        n = file.write((char *) buffer, 4);
        if (n != 4)
            throw cor::Exception("EOF writing demarcation type in record %ld", i);
        EVP_DigestUpdate(ctx, buffer, 4);


        std::string js;
        {
            Json::FastWriter writer;
            js = writer.write(r.mDataObject);

            // JSON size
            cor::pack32(buffer, js.size());
            size_t n = file.write((char *) buffer, 4);
            if (n != 4)
                throw cor::Exception("EOF writing searchable JSON size for record %ld", i);
            EVP_DigestUpdate(ctx, buffer, 4);
        }

        cor::pack32(buffer, r.mData->size());
        n = file.write((char *) buffer, 4);
        if (n != 4)
            throw cor::Exception("EOF writing size for record %ld", i);
        EVP_DigestUpdate(ctx, buffer, 4);

        {
            // JSON
            file.writeAll(js.data(), js.size());
            EVP_DigestUpdate(ctx, js.data(), js.size());
        }

        n = file.write((char *) r.mData->data(), r.mData->size());
        if (n != records[i].mData->size())
            throw cor::Exception("EOF writing data for record %ld", i);
        EVP_DigestUpdate(ctx, r.mData->data(), r.mData->size());
    }
}


bool DataFile::exists() const {
    return cor::filesystem::exists(mName);
}


void DataFile::rename(const std::string &newName) {
    // XXX check atomic safety of this
    cor::filesystem::rename(mName, newName);
    mName = newName;
}
}
