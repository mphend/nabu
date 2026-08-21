//
//  simple.cpp :
//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT

#include <interweb/request.h>
#include <json/reader.h>
#include <mcor/json_time.h>
#include <json/writer.h>
#include <json/value.h>
#include <mcor/binary.h>
#include <string.h>

#include "access.h"
#include "iop.h"
#include "simple.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {
namespace client {
void simpleExtents(const cor::Url &databaseUrl,
                   const std::string &database,
                   const std::string &branch,
                   std::map<MetaKey, cor::TimeRange> &extents) {
    DEBUG_LOCAL("SimpleExtents %s:%s:%s\n", databaseUrl.getLiteral().c_str(),
                database.c_str(),
                branch.c_str());
    try {
        http::ParameterMap p;

        const size_t timeoutSeconds = 60;
        http::Request rq;
        http::RequestPtr response = rq.Get(databaseUrl +
                                           "/database/" + database +
                                           "/branch/" + branch +
                                           "/extents", p, timeoutSeconds);
        response->AssertNonErrorCode();

        http::JsonPtr jp = response->GetJsonPtr();
        for (auto ii = jp->begin(); ii != jp->end(); ++ii) {
            MetaKey column = ii.key().asString();
            extents[column] = Json::timeRangeFromJson(*ii);
        }
    } catch (const std::exception &err) {
        throw cor::Exception("SimpleExtents() -- %s", err.what());
    }
}


void simpleRead(const cor::Url &databaseUrl,
                const std::string &database,
                const std::string &branch,
                MetaKey &column,
                const cor::TimeRange &timeRange,
                RecordVector &recordVector) {
    DEBUG_LOCAL("SimpleRead %s:%s:%s:%s\n", databaseUrl.getLiteral().c_str(),
                database.c_str(),
                branch.c_str(),
                column.GetLiteral().c_str());

    try {
        http::ParameterMap p;
        p.SetJson("whence", Json::timeRangeToJson(timeRange));

        const size_t timeoutSeconds = 60;
        http::Request rq;
        http::RequestPtr response = rq.Get(databaseUrl +
                                           "/database/" + database +
                                           "/branch/" + branch +
                                           "/read/" + column.GetLiteral(':'),
                                           p, timeoutSeconds);
        response->AssertNonErrorCode();

        const unsigned char *d = (unsigned char *) response->GetBinaryPtr()->data();
        size_t dSize = response->GetBinaryPtr()->size();
        if (dSize < 4)
            throw cor::Exception("Bad response: size of payload is too small (%ld)", dSize);
        size_t n = cor::unpack32(&d);

        recordVector.resize(n);
        dSize -= 4;

        // 16 bytes for start
        // 16 bytes for final
        // 4 bytes for JSON size
        // 4 bytes for data payload size
        const size_t headerSize = 40;
        for (size_t i = 0; i < n; i++) {
            if (dSize < headerSize)
                throw cor::Exception(
                    "Bad response: parse error reading record header at record %ld (remaining size %ld)", n, dSize);
            uint64_t seconds = cor::unpack64(&d);
            uint64_t attoseconds = cor::unpack64(&d);
            recordVector[i].mTimeRange.first() = cor::Time(seconds, attoseconds);
            seconds = cor::unpack64(&d);
            attoseconds = cor::unpack64(&d);
            recordVector[i].mTimeRange.final() = cor::Time(seconds, attoseconds);

            uint32_t jsonSize = cor::unpack32(&d);
            uint32_t recordSize = cor::unpack32(&d);

            dSize -= headerSize;

            if (dSize < jsonSize) {
                throw cor::Exception(
                    "Bad response: parse error reading JSON data at record %ld (size = %ld, remaining size %ld)",
                    i, jsonSize, dSize);
            }

            if (jsonSize != 0) {
                Json::Reader reader;
                if (!reader.parse((char *) d, (char *) d + jsonSize, recordVector[i].mDataObject)) {
                    throw cor::Exception("Error in searchable JSON in record %ld: %s\n",
                                         i,
                                         reader.getFormattedErrorMessages().c_str());
                }
                d += jsonSize;
            }

            if (dSize < recordSize)
                throw cor::Exception(
                    "Bad response: parse error reading record data at record %ld (size = %ld, remaining size %ld)",
                    i, recordSize, dSize);

            recordVector[i].mData->resize(recordSize);
            std::vector<unsigned char> &v = *(recordVector[i].mData);
            for (size_t j = 0; j < recordSize; j++)
                v[j] = d[j];
            d += recordSize;
            dSize -= recordSize;
        }
    } catch (const std::exception &err) {
        throw cor::Exception("SimpleRead -- %s", err.what());
    }
}


void simpleReadLatest(const cor::Url &databaseUrl,
                      const std::string &database,
                      const std::string &branch,
                      MetaKey &column,
                      RecordVector &recordVector) {
    DEBUG_LOCAL("SimpleReadLatest %s:%s:%s:%s\n", databaseUrl.getLiteral().c_str(),
                database.c_str(),
                branch.c_str(),
                column.GetLiteral().c_str());

    try {
        http::ParameterMap p;

        const size_t timeoutSeconds = 60;
        http::Request rq;
        http::RequestPtr response = rq.Get(databaseUrl +
                                           "/database/" + database +
                                           "/branch/" + branch +
                                           "/read_latest/" + column.GetLiteral(':'),
                                           p, timeoutSeconds);
        response->AssertNonErrorCode();

        const unsigned char *d = (unsigned char *) response->GetBinaryPtr()->data();
        size_t dSize = response->GetBinaryPtr()->size();
        if (dSize < 4)
            throw cor::Exception("Bad response: size of payload is too small (%ld)", dSize);
        size_t n = cor::unpack32(&d);

        recordVector.resize(n);
        dSize -= 4;

        // 16 bytes for start
        // 16 bytes for final
        // 4 bytes for JSON size
        // 4 bytes for data payload size
        const size_t headerSize = 40;
        for (size_t i = 0; i < n; i++) {
            if (dSize < headerSize)
                throw cor::Exception(
                    "Bad response: parse error reading record header at record %ld (remaining size %ld)", n, dSize);
            uint64_t seconds = cor::unpack64(&d);
            uint64_t attoseconds = cor::unpack64(&d);
            recordVector[i].mTimeRange.first() = cor::Time(seconds, attoseconds);
            seconds = cor::unpack64(&d);
            attoseconds = cor::unpack64(&d);
            recordVector[i].mTimeRange.final() = cor::Time(seconds, attoseconds);

            uint32_t jsonSize = cor::unpack32(&d);
            uint32_t recordSize = cor::unpack32(&d);

            dSize -= headerSize;

            if (dSize < jsonSize) {
                throw cor::Exception(
                    "Bad response: parse error reading JSON data at record %ld (size = %ld, remaining size %ld)",
                    i, jsonSize, dSize);
            }

            if (jsonSize != 0) {
                Json::Reader reader;
                if (!reader.parse((char *) d, (char *) d + jsonSize, recordVector[i].mDataObject)) {
                    throw cor::Exception("Error in searchable JSON in record %ld: %s\n",
                                         i,
                                         reader.getFormattedErrorMessages().c_str());
                }
                d += jsonSize;
            }

            if (dSize < recordSize)
                throw cor::Exception(
                    "Bad response: parse error reading record data at record %ld (size = %ld, remaining size %ld)",
                    i, recordSize, dSize);

            recordVector[i].mData->resize(recordSize);
            std::vector<unsigned char> &v = *(recordVector[i].mData);
            for (size_t j = 0; j < recordSize; j++)
                v[j] = d[j];
            d += recordSize;
            dSize -= recordSize;
        }
    } catch (const std::exception &err) {
        throw cor::Exception("SimpleReadLatest() -- %s", err.what());
    }
}
} // end namespaces
}
