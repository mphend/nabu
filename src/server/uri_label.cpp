//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <mfcgi/exception.h>
#include <mfcgi/header.h>
#include <mcor/json_time.h>

#include <nabu/label.h>

#include "uri_label.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {

namespace {

std::string requireField(const fcgi::KeyedFieldMap &keyedFields, const char *field) {
    try {
        return keyedFields.at(field);
    } catch (...) {
        throw fcgi::Exception(400, "missing %s", field);
    }
}

LabelAccessor getOpenLabel(LabelCache &labelCache, const std::string &handle) {
    try {
        // fetching from the cache itself refreshes the timeout
        return labelCache.get(handle);
    } catch (const cor::Exception &) {
        throw fcgi::Exception(404, "unknown or expired label handle");
    }
}

}


// The open is cached under its own handle, with mAccessCache as its
// child cache: closing or aging out the open removes every Access
// created from it (and, through those, their IOOperations), and only
// then -- once nothing references the LabelImp -- is its existence lock
// released. 'timeout' follows the cor::RWLock::writeLock(int)
// convention; the default (0) blocks until the label is available.
void DatabaseOpenLabel::process(fcgi::Request &request,
                                const fcgi::KeyedFieldMap &keyedFields,
                                const fcgi::ParameterMap &parameters) {
    std::string labelName = requireField(keyedFields, "label_name");
    AccessType mode = stringToAccessType(parameters.getString("mode", "read"));
    if ((mode != eRead) && (mode != eWrite))
        throw fcgi::Exception(400, "mode must be 'read' or 'write'");
    int timeout = parameters.getInteger("timeout", 0);

    LabelPtr label = getDatabase(keyedFields)->openLabel(labelName, mode, timeout);
    if (!label)
        throw fcgi::Exception(404, "no such label '%s', or timed out opening it", labelName.c_str());

    std::string handle = label->getHandle().string();
    mLabelCache.put(handle, label, "", nullptr, &mAccessCache);

    Json::Value v;
    v["handle"] = handle;
    v["type"] = labelTypeToString(label->getType());
    label->getVersion().toJson(v["version"]);

    fcgi::Header responseHeader;
    request.reply(200, responseHeader, v);
}


void LabelClose::process(fcgi::Request &request,
                         const fcgi::KeyedFieldMap &keyedFields,
                         const fcgi::ParameterMap &parameters) {
    std::string handle = requireField(keyedFields, "label_handle");
    try {
        mLabelCache.remove(handle);
    } catch (...) {
        throw fcgi::Exception(404, "unknown or expired label handle");
    }

    fcgi::Header responseHeader;
    request.reply(200, responseHeader);
}


void LabelTick::process(fcgi::Request &request,
                        const fcgi::KeyedFieldMap &keyedFields,
                        const fcgi::ParameterMap &parameters) {
    getOpenLabel(mLabelCache, requireField(keyedFields, "label_handle"));

    fcgi::Header responseHeader;
    request.reply(200, responseHeader);
}


void LabelRemove::process(fcgi::Request &request,
                          const fcgi::KeyedFieldMap &keyedFields,
                          const fcgi::ParameterMap &parameters) {
    LabelAccessor label = getOpenLabel(mLabelCache, requireField(keyedFields, "label_handle"));
    try {
        label->remove();
    } catch (const cor::Exception &err) {
        throw fcgi::Exception(409, "%s", err.what());
    }

    fcgi::Header responseHeader;
    request.reply(200, responseHeader);
}


void LabelDeleteColumn::process(fcgi::Request &request,
                                const fcgi::KeyedFieldMap &keyedFields,
                                const fcgi::ParameterMap &parameters) {
    LabelAccessor label = getOpenLabel(mLabelCache, requireField(keyedFields, "label_handle"));
    ColumnName column(requireField(keyedFields, "column_name"), ':');
    if (!label->isWriteOpen())
        throw fcgi::Exception(409, "label '%s' is not open for write", label->getLiteral().c_str());

    label->deleteColumn(column);

    fcgi::Header responseHeader;
    request.reply(200, responseHeader);
}


void LabelCreateAccess::process(fcgi::Request &request,
                                const fcgi::KeyedFieldMap &keyedFields,
                                const fcgi::ParameterMap &parameters) {
    std::string labelHandle = requireField(keyedFields, "label_handle");
    LabelAccessor label = getOpenLabel(mLabelCache, labelHandle);

    cor::TimeRange tr = parameters.getTimeRange("timerange");
    AccessType accessType = stringToAccessType(parameters.getString("type", "read"));

    AccessPtr newAccess;
    try {
        newAccess = label->createAccess(tr, accessType);
    } catch (const cor::Exception &err) {
        throw fcgi::Exception(400, "%s", err.what());
    }

    mAccessCache.put(newAccess->getHandle().string(), newAccess, labelHandle, &mLabelCache, &mIopCache);
    Json::Value newUuid = newAccess->getHandle().string();

    bool ready = newAccess->open(0);

    fcgi::Header responseHeader;
    request.reply(ready ? 200 : 202, responseHeader, newUuid);
}

}
