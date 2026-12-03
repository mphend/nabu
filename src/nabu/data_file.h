//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <openssl/evp.h>

#include <mcor/mfile.h>
#include <mcor/timerange.h>

#include "chunk_path.h"
#include "column_name.h"
#include "interface_types.h"
#include "node_address.h"
#include "record.h"
#include "version.h"

namespace nabu
{

std::string CompressionString(CompressionType c);

/** class DataFile : the file that holds data records
 *
 *  A note about 'direction'. This flag on the Read and Write methods controls the order
 *  of data in the RecordVector only. The data in the file is always in 'forward'
 *  order, i.e., index 0 has the earliest time and each subsequent record is increasing
 *  time. If the 'backwards' flag is set, then the data will be delivered in the RecordVector
 *  in the opposite of this order during Read. During a Write, the data will be expected to
 *  be in this same opposite order. Thus data files can be used in either order, but in
 *  general, if an operation reads data in reverse order, it needs to write the data in
 *  reverse order, or expect a runtime exception to be encountered due to out-of-order
 *  data.
 *
 */

class DataFile
{
public:
    DataFile(const std::string& fileName);
    ~DataFile();

    void readHeaderOnly();
    bool checkIntegrity(std::string& problem);
    void read(RecordVector& records, IterationDirection direction);
    // 'address' identifies the column and chunk path this file belongs to
    // (its version is irrelevant -- that is this call's own return value)
    // and is written into the header, both as a diagnostic (a self-
    // description an orphaned file can be identified by) and folded into
    // the returned content hash, since FileNamer no longer segregates
    // files by column (see NodeAddress::getColumn()'s comment)
    Version write(const RecordVector& records, IterationDirection direction, const NodeAddress& address,
                  CompressionType compress = eZlibCompression);

    // the column/chunk path this file was written for, recovered from its
    // own header -- diagnostic only (e.g. identifying an orphaned file)
    const ColumnName& getColumn() const { return mColumn; }
    const ChunkRow& getChunkPath() const { return mChunkPath; }

    // does this file exist
    bool exists() const;

    // return version of this file format
    uint16_t formatVersion() const { return mFormatVersion; }
    // return time range of records held
    const cor::TimeRange& getTimeRange() const { return mTimeRange; }
    // return number of records held
    size_t size() const { return mCount; }
    // return compression type
    CompressionType getCompressionType() const { return mCompressionType; }
    std::string getCompressionString() const { return CompressionString(mCompressionType); }
    // return uncompressed size
    size_t getUncompressedSize() const { return mUncompressedSize; }

    const std::string& name() const { return mName; }

    // rename the file
    void rename(const std::string& newName);

protected:
    std::string mName;

    // read the header, and only the header, for speed
    // md5 context passed as void* to hide the type in this header file
    void readHeaderOnly(cor::File& file, void* md5Ctx);

    void readCompressedRecords(cor::File& file,
                        EVP_MD_CTX* ctx,
                        RecordVector& records,
                        IterationDirection direction);
    void readUncompressedRecords(cor::File& file,
                          EVP_MD_CTX* ctx,
                          RecordVector& records,
                          IterationDirection direction);

    void writeCompressedRecords(cor::File& file,
                         EVP_MD_CTX* ctx,
                         const RecordVector& records,
                         IterationDirection direction);
    void writeUncompressedRecords(cor::File& file,
                           EVP_MD_CTX* ctx,
                           const RecordVector& records,
                           IterationDirection direction);

    // ==== information from header

    // version of this file
    uint16_t mFormatVersion;
    // time range of Records held in this file
    cor::TimeRange mTimeRange;
    // number of records held in this file
    size_t mCount;

    CompressionType mCompressionType;
    // number of bytes compressed (the uncompressed size)
    size_t mUncompressedSize; // XXX valid, but not actually used

    // diagnostic only -- see getColumn()/getChunkPath()
    ColumnName mColumn;
    ChunkRow mChunkPath;
};


}
