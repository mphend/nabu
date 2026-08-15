//
//  uri_simple.cpp :
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#include <cstring>

#include <mcor/binary.h>
#include <mfcgi/exception.h>
#include <mcor/strutil.h>
#include <mcor/json_time.h>

#include <nabu/branch_imp.h>

#include "uri_simple.h"


#define JSON_SIZE_LIMIT 1e5
#define RECORD_SIZE_LIMIT 100e6




void
SimpleAPIExtents::Process(Request& request,
             const KeyedFieldMap& keyedFields,
             const ParameterMap& parameters)
{
    std::string branchName;

    try {
        branchName = keyedFields.at("branch_name");
    } catch (const cor::Exception&)
    {
        throw Exception(400, "missing branch name");
    }

    auto [isNew, branch] = GetDatabase(keyedFields)->getBranch(branchName);
    std::set<MetaKey> columns;
    branch->getColumns(columns);
    Json::Value reply;
    for (auto ii = columns.begin(); ii != columns.end(); ++ii) {
        cor::TimeRange tr = branch->Extents(*ii, Branch::eWriteable);

        Json::Value v;
        Json::TimeRangeToJson(tr, v);
        reply[ii->GetLiteral()] = v;
    }

    Header responseHeader;
    request.Reply(200, responseHeader, reply);
}


void
SimpleAPIRead::Process(Request& request,
                             const KeyedFieldMap& keyedFields,
                             const ParameterMap& parameters)
{
    std::string columnString;
    std::string branchName;
    try {
        columnString = keyedFields.at("column");
        branchName = keyedFields.at("branch_name");
    } catch (const cor::Exception&)
    {
        throw Exception(404, "missing parameters");
    }
    MetaKey column(columnString, ':');

    cor::TimeRange whence = parameters.GetTimeRange("whence");

    AccessPtr access = GetDatabase(keyedFields)->CreateAccess(branchName, whence, eRead);

    if (!access) {
        throw Exception(404, "no such branch '%s'", branchName.c_str());
    }

    const int timeoutSeconds = 15;
    if (!access->Open(timeoutSeconds)) {
        // access could not open in time; client must try again
        Header responseHeader;
        request.Reply(202, responseHeader);
        return;
    }

    IOOperationPtr iop = access.CreateIOOperation(whence);

    RecordVector records;
    bool b = iop->ReadSeek(column, whence.First());
    if (b) {
        iop->Read(column, records, 0, whence.Final());
    }

    // ---- Data

    size_t totalSize = 0;
    const size_t recordHeaderSize =
            (4 * 8) + // start and stop timestamps
            (2 * 4);  // json size and data size
    std::vector<std::string> jsonSerialized(records.size());
    for (size_t i = 0; i < records.size(); i++)
    {
        Record r = records[i];

        if (!r.mDataObject.isNull())
        {
            Json::FastWriter writer;
            jsonSerialized[i] = writer.write(r.mDataObject);
        }

        totalSize += recordHeaderSize + jsonSerialized[i].size() + r.mData->size();
    }
    totalSize += sizeof (uint32_t); // 4 bytes for the number of records, below
    std::vector<char> dataReturned;
    dataReturned.resize(totalSize);

    // number of records
    cor::Pack32(reinterpret_cast<unsigned char *>(dataReturned.data()), records.size());

    // the data
    unsigned char* d = (unsigned char*)dataReturned.data() + sizeof(uint32_t);
    for (size_t i = 0; i < records.size(); i++)
    {
        Record r = records[i];
        const cor::Time& tfirst = r.mTimeRange.First();
        cor::Pack64(&d, tfirst.SecondPortion());
        cor::Pack64(&d, tfirst.AttoSecondPortion());
        const cor::Time& tfinal = r.mTimeRange.Final();
        cor::Pack64(&d, tfinal.SecondPortion());
        cor::Pack64(&d, tfinal.AttoSecondPortion());

        cor::Pack32(&d, jsonSerialized[i].size());
        cor::Pack32(&d, r.mData->size());

        memcpy(d, jsonSerialized[i].data(), jsonSerialized[i].size());
        d += jsonSerialized[i].size();
        memcpy(d, r.mData->data(), r.mData->size());
        d += r.mData->size();
    }

    Header responseHeader;
    request.Reply(200, responseHeader, dataReturned);
}

void
SimpleAPIReadLatest::Process(Request& request,
                        const KeyedFieldMap& keyedFields,
                        const ParameterMap& parameters)
{
    std::string branchName;
    MetaKey column;
    try {
        branchName = keyedFields.at("branch_name");
        column.Parse(keyedFields.at("column"), ':');
    } catch (const cor::Exception&)
    {
        throw Exception(404, "missing parameters");
    }
    int delaySec = parameters.GetInteger("delay");
    if (delaySec < 0) {
        throw Exception(404, "delay must be greater than zero");
    }

    DatabasePtr database = GetDatabase(keyedFields);
    auto [isNew, branch] = database->getBranch(branchName);

    cor::TimeRange tr = branch->Extents(column, Branch::eReadable);

    // last data record and one second prior
    cor::TimeRange whence = cor::TimeRange(tr.Final() - delaySec - cor::Time::OneSecond(), tr.Final() - delaySec);
    AccessPtr access = database->CreateAccess(branchName, whence, eRead);

    if (!access) {
        throw Exception(404, "no such branch '%s'", branchName.c_str());
    }

    const int timeoutSeconds = 15;
    if (!access->Open(timeoutSeconds)) {
        // access could not open in time; client must try again
        Header responseHeader;
        request.Reply(202, responseHeader);
        return;
    }

    IOOperationPtr iop = access.CreateIOOperation(whence);

    RecordVector records;
    bool b = iop->ReadSeek(column, whence.Final());
    if (b) {
        iop->Read(column, records, 1);
    }

    // ---- Data

    size_t totalSize = 0;
    const size_t recordHeaderSize =
            (4 * 8) + // start and stop timestamps
            (2 * 4);  // json size and data size
    std::vector<std::string> jsonSerialized(records.size());
    for (size_t i = 0; i < records.size(); i++)
    {
        Record r = records[i];

        if (!r.mDataObject.isNull())
        {
            Json::FastWriter writer;
            jsonSerialized[i] = writer.write(r.mDataObject);
        }

        totalSize += recordHeaderSize + jsonSerialized[i].size() + r.mData->size();
    }
    totalSize += sizeof (uint32_t); // 4 bytes for the number of records, below
    std::vector<char> dataReturned;
    dataReturned.resize(totalSize);

    // number of records
    cor::Pack32(reinterpret_cast<unsigned char *>(dataReturned.data()), records.size());

    // the data
    unsigned char* d = (unsigned char*)dataReturned.data() + sizeof(uint32_t);
    for (size_t i = 0; i < records.size(); i++)
    {
        Record r = records[i];
        const cor::Time& tfirst = r.mTimeRange.First();
        cor::Pack64(&d, tfirst.SecondPortion());
        cor::Pack64(&d, tfirst.AttoSecondPortion());
        const cor::Time& tfinal = r.mTimeRange.Final();
        cor::Pack64(&d, tfinal.SecondPortion());
        cor::Pack64(&d, tfinal.AttoSecondPortion());

        cor::Pack32(&d, jsonSerialized[i].size());
        cor::Pack32(&d, r.mData->size());

        memcpy(d, jsonSerialized[i].data(), jsonSerialized[i].size());
        d += jsonSerialized[i].size();
        memcpy(d, r.mData->data(), r.mData->size());
        d += r.mData->size();
    }


    Header responseHeader;
    request.Reply(200, responseHeader, dataReturned);
}

