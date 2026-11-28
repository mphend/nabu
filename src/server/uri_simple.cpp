//
//  uri_simple.cpp :
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#include <cstring>

#include <mcor/binary.h>
#include <mcor/json_time.h>
#include <mfcgi/exception.h>
#include <mfcgi/header.h>

#include <nabu/label_imp.h>

#include "uri_simple.h"

#define JSON_SIZE_LIMIT 1e5
#define RECORD_SIZE_LIMIT 100e6


void SimpleAPIExtents::process(Request &request,
                          const KeyedFieldMap &keyedFields,
                          const ParameterMap &parameters) {
    std::string branchName;

    try {
        branchName = keyedFields.at("branch_name");
    } catch (const cor::Exception &) {
        throw Exception(400, "missing branch name");
    }

    auto [isNew, branch] = getDatabase(keyedFields)->getBranch(branchName);
    ColumnTable columns(nullptr);
    branch->getColumns(columns);
    Json::Value reply;
    for (auto ii = columns.begin(); ii != columns.end(); ++ii) {
        cor::TimeRange tr = branch->extents(ii->first, Label::eWriteable);

        Json::Value v;
        Json::timeRangeToJson(tr, v);
        reply[ii->first.getLiteral()] = v;
    }

    Header responseHeader;
    request.reply(200, responseHeader, reply);
}


void SimpleAPIRead::process(Request &request,
                       const KeyedFieldMap &keyedFields,
                       const ParameterMap &parameters) {
    std::string columnString;
    std::string branchName;
    try {
        columnString = keyedFields.at("column");
        branchName = keyedFields.at("branch_name");
    } catch (const cor::Exception &) {
        throw Exception(404, "missing parameters");
    }
    ColumnName column(columnString, ':');

    cor::TimeRange whence = parameters.getTimeRange("whence");

    AccessPtr access = getDatabase(keyedFields)->createAccess(branchName, whence, eRead);

    if (!access) {
        throw Exception(404, "no such branch '%s'", branchName.c_str());
    }

    const int timeoutSeconds = 15;
    if (!access->open(timeoutSeconds)) {
        // access could not open in time; client must try again
        Header responseHeader;
        request.reply(202, responseHeader);
        return;
    }

    IOOperationPtr iop = access.createIOOperation(whence);

    RecordVector records;
    bool b = iop->readSeek(column, whence.first());
    if (b) {
        iop->read(column, records, 0, whence.final());
    }

    // ---- Data

    size_t totalSize = 0;
    const size_t recordHeaderSize =
            (4 * 8) + // start and stop timestamps
            (2 * 4); // json size and data size
    std::vector<std::string> jsonSerialized(records.size());
    for (size_t i = 0; i < records.size(); i++) {
        Record r = records[i];

        if (!r.mDataObject.isNull()) {
            Json::FastWriter writer;
            jsonSerialized[i] = writer.write(r.mDataObject);
        }

        totalSize += recordHeaderSize + jsonSerialized[i].size() + r.mData->size();
    }
    totalSize += sizeof(uint32_t); // 4 bytes for the number of records, below
    std::vector<char> dataReturned;
    dataReturned.resize(totalSize);

    // number of records
    cor::pack32(reinterpret_cast<unsigned char *>(dataReturned.data()), records.size());

    // the data
    unsigned char *d = (unsigned char *) dataReturned.data() + sizeof(uint32_t);
    for (size_t i = 0; i < records.size(); i++) {
        Record r = records[i];
        const cor::Time &tfirst = r.mTimeRange.first();
        cor::pack64(&d, tfirst.secondPortion());
        cor::pack64(&d, tfirst.attoSecondPortion());
        const cor::Time &tfinal = r.mTimeRange.final();
        cor::pack64(&d, tfinal.secondPortion());
        cor::pack64(&d, tfinal.attoSecondPortion());

        cor::pack32(&d, jsonSerialized[i].size());
        cor::pack32(&d, r.mData->size());

        memcpy(d, jsonSerialized[i].data(), jsonSerialized[i].size());
        d += jsonSerialized[i].size();
        memcpy(d, r.mData->data(), r.mData->size());
        d += r.mData->size();
    }

    Header responseHeader;
    request.reply(200, responseHeader, dataReturned);
}


void SimpleAPIReadLatest::process(Request &request,
                             const KeyedFieldMap &keyedFields,
                             const ParameterMap &parameters) {
    std::string branchName;
    ColumnName column;
    try {
        branchName = keyedFields.at("branch_name");
        column.parse(keyedFields.at("column"), ':');
    } catch (const cor::Exception &) {
        throw Exception(404, "missing parameters");
    }
    cor::Time delaySec = parameters.getInteger("delay");
    if (delaySec < cor::Time::zero()) {
        throw Exception(404, "delay must be greater than zero");
    }

    DatabasePtr database = getDatabase(keyedFields);
    auto [isNew, branch] = database->getBranch(branchName);

    cor::TimeRange tr = branch->extents(column, Label::eReadable);

    // last data record and one second prior
    cor::TimeRange whence = cor::TimeRange(tr.final() - delaySec - cor::Time::oneSecond(), tr.final() - delaySec);
    AccessPtr access = database->createAccess(branchName, whence, eRead);

    if (!access) {
        throw Exception(404, "no such branch '%s'", branchName.c_str());
    }

    const int timeoutSeconds = 15;
    if (!access->open(timeoutSeconds)) {
        // access could not open in time; client must try again
        Header responseHeader;
        request.reply(202, responseHeader);
        return;
    }

    IOOperationPtr iop = access.createIOOperation(whence);

    RecordVector records;
    bool b = iop->readSeek(column, whence.final());
    if (b) {
        iop->read(column, records, 1);
    }

    // ---- Data

    size_t totalSize = 0;
    const size_t recordHeaderSize =
            (4 * 8) + // start and stop timestamps
            (2 * 4); // json size and data size
    std::vector<std::string> jsonSerialized(records.size());
    for (size_t i = 0; i < records.size(); i++) {
        Record r = records[i];

        if (!r.mDataObject.isNull()) {
            Json::FastWriter writer;
            jsonSerialized[i] = writer.write(r.mDataObject);
        }

        totalSize += recordHeaderSize + jsonSerialized[i].size() + r.mData->size();
    }
    totalSize += sizeof(uint32_t); // 4 bytes for the number of records, below
    std::vector<char> dataReturned;
    dataReturned.resize(totalSize);

    // number of records
    cor::pack32(reinterpret_cast<unsigned char *>(dataReturned.data()), records.size());

    // the data
    unsigned char *d = (unsigned char *) dataReturned.data() + sizeof(uint32_t);
    for (size_t i = 0; i < records.size(); i++) {
        Record r = records[i];
        const cor::Time &tfirst = r.mTimeRange.first();
        cor::pack64(&d, tfirst.secondPortion());
        cor::pack64(&d, tfirst.attoSecondPortion());
        const cor::Time &tfinal = r.mTimeRange.final();
        cor::pack64(&d, tfinal.secondPortion());
        cor::pack64(&d, tfinal.attoSecondPortion());

        cor::pack32(&d, jsonSerialized[i].size());
        cor::pack32(&d, r.mData->size());

        memcpy(d, jsonSerialized[i].data(), jsonSerialized[i].size());
        d += jsonSerialized[i].size();
        memcpy(d, r.mData->data(), r.mData->size());
        d += r.mData->size();
    }


    Header responseHeader;
    request.reply(200, responseHeader, dataReturned);
}
