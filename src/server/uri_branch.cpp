//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <mfcgi/exception.h>
#include <mfcgi/header.h>

#include <mcor/json_time.h>
#include <mcor/strutil.h>
#include <nabu/label.h>
#include <nabu/filenamer.h>

#include "uri_branch.h"

namespace nabu {


void BranchExtents::process(fcgi::Request &request,
                       const fcgi::KeyedFieldMap &keyedFields,
                       const fcgi::ParameterMap &parameters) {
    std::string branchName;
    try {
        branchName = keyedFields.at("branch_name");
    } catch (const cor::Exception &) {
        throw fcgi::Exception(400, "missing branch name");
    }

    std::string columnString;
    try {
        columnString = keyedFields.at("column");
    } catch (const cor::Exception &) {
        throw fcgi::Exception(400, "missing column name");
    }

    std::string type = parameters.getString("type", "read");
    bool write;
    if (cor::iEquals(type, "read"))
        write = false;
    else if (cor::iEquals(type, "write"))
        write = true;
    else
        throw fcgi::Exception(400, "invalid value for parameter 'type', '%s'", type.c_str());

    ColumnName column(columnString, ':');
    auto [isNew, branch] = getDatabase(keyedFields)->getBranch(branchName);
    cor::TimeRange tr = branch->extents(column, write ? Label::eWriteable : Label::eReadable);

    Json::Value v;
    Json::timeRangeToJson(tr, v);

    fcgi::Header responseHeader;
    request.reply(200, responseHeader, v);
}


void BranchAppend::process(fcgi::Request &request,
                      const fcgi::KeyedFieldMap &keyedFields,
                      const fcgi::ParameterMap &parameters) {
    std::string branchName;
    try {
        branchName = keyedFields.at("branch_name");
    } catch (const cor::Exception &) {
        throw fcgi::Exception(400, "missing branch name in URL");
    }

    std::string columnString;
    try {
        columnString = keyedFields.at("column");
    } catch (const cor::Exception &) {
        throw fcgi::Exception(400, "missing column name");
    }

    auto [isNew, branch] = getDatabase(keyedFields)->getBranch(branchName);
    if (!branch)
        throw fcgi::Exception(404, "no such branch '%s'", branchName.c_str());

    // read number of records sent
    uint32_t size;
    size = request.getReader().read32();
    RecordVector records;
    records.resize(size);

    for (size_t i = 0; i < size; i++) {
        int64_t sec = request.getReader().read64();
        int64_t asec = request.getReader().read64();
        uint32_t length = request.getReader().read32();

        Record r;
        r.setTime(cor::Time(sec, asec));
        r.mData.reset(new std::vector<unsigned char>);
        r.mData->resize(length);

        size_t n = request.getReader().read((char *) r.mData->data(), length);
        if (n != length)
            throw fcgi::Exception(400, "Unexpected EOF");
        records[i] = r;
    }

    ColumnName column(columnString, ':');
    size_t r = 0;
    branch->append(column, records);

    Json::Value v;
    v = (int) r;
    fcgi::Header responseHeader;

    request.reply(200, responseHeader, v);
}


void BranchMoveHead::process(fcgi::Request &request,
                        const fcgi::KeyedFieldMap &keyedFields,
                        const fcgi::ParameterMap &parameters) {
    std::string branchName;
    try {
        branchName = keyedFields.at("branch_name");
    } catch (const cor::Exception &) {
        throw fcgi::Exception(400, "missing branch name in URL");
    }

    nabu::Version version;
    version.parse(parameters.getString("version"));

    auto [isNew, branch] = getDatabase(keyedFields)->getBranch(branchName);
    if (!branch)
        throw fcgi::Exception(404, "no such branch '%s'", branchName.c_str());
    branch->moveHead(version);

    fcgi::Header responseHeader;
    request.reply(200, responseHeader);
}


void BranchPersist::process(fcgi::Request &request,
                       const fcgi::KeyedFieldMap &keyedFields,
                       const fcgi::ParameterMap &parameters) {
    std::string branchName;
    try {
        branchName = keyedFields.at("branch_name");
    } catch (const cor::Exception &) {
        throw fcgi::Exception(400, "missing branch name in URL");
    }

    auto [isNew, branch] = getDatabase(keyedFields)->getBranch(branchName);
    if (!branch)
        throw fcgi::Exception(404, "no such branch '%s'", branchName.c_str());
    branch->persist();

    fcgi::Header responseHeader;
    request.reply(200, responseHeader);
}


void BranchgetColumns::process(fcgi::Request &request,
                               const fcgi::KeyedFieldMap &keyedFields,
                               const fcgi::ParameterMap &parameters) {
    std::string branchName;
    try {
        branchName = keyedFields.at("branch_name");
    } catch (const cor::Exception &) {
        throw fcgi::Exception(400, "missing branch path");
    }

    auto [isNew, branch] = getDatabase(keyedFields)->getBranch(branchName);
    if (!branch)
        throw fcgi::Exception(404, "no such branch '%s'", branchName.c_str());

    nabu::ColumnMap columns;
    branch->getColumns(columns);

    Json::Value v;
    nabu::columnMapToJson(columns, v);

    fcgi::Header responseHeader;
    request.reply(200, responseHeader, v);
}


void BranchDeleteColumn::process(fcgi::Request &request,
                            const fcgi::KeyedFieldMap &keyedFields,
                            const fcgi::ParameterMap &parameters) {
    std::string columnString;
    try {
        columnString = keyedFields.at("column_name");
    } catch (const cor::Exception &) {
        throw fcgi::Exception(400, "missing column name");
    }

    std::string branchName;
    try {
        branchName = keyedFields.at("branch_name");
    } catch (const cor::Exception &) {
        throw fcgi::Exception(400, "missing branch path");
    }

    // a column delete needs the branch opened for write: it waits, per
    // 'timeout' (cor::RWLock::writeLock(int) convention), for every other
    // open of the branch to close
    int timeout = parameters.getInteger("timeout", 0);
    LabelPtr branch = getDatabase(keyedFields)->openLabel(branchName, eWrite, timeout);
    if (!branch || !branch->isBranch())
        throw fcgi::Exception(404, "no such branch '%s', or timed out opening it", branchName.c_str());

    nabu::ColumnName column(columnString, ':');
    branch->deleteColumn(column);

    fcgi::Header responseHeader;
    request.reply(200, responseHeader);
}


void BranchTotalSize::process(fcgi::Request &request,
                         const fcgi::KeyedFieldMap &keyedFields,
                         const fcgi::ParameterMap &parameters) {
    std::string branchName;
    try {
        branchName = keyedFields.at("branch_name");
    } catch (const cor::Exception &) {
        throw fcgi::Exception(400, "missing branch name");
    }

    size_t r = 0;
    {
        auto [isNew, branch] = getDatabase(keyedFields)->getBranch(branchName);
        if (!branch)
            throw fcgi::Exception(404, "no such branch '%s'", branchName.c_str());
        r = branch->totalSize();
    }

    fcgi::Header responseHeader;
    request.reply(200, responseHeader, (int) r);
}


} // end namespace
