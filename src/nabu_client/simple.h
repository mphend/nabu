//
// simple.h :
//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT

#pragma once

#include <memory>

#include <nabu/data_file.h>
#include <nabu/metakey.h>

#include <mcor/url.h>


namespace nabu {

namespace client {

void SimpleExtents(const cor::Url& databaseUrl,
             const std::string& database,
             const std::string& branch,
             std::map<MetaKey, cor::TimeRange>& extents);

void SimpleRead(const cor::Url& databaseUrl,
             const std::string& database,
             const std::string& branch,
             MetaKey& column,
             const cor::TimeRange& timeRange,
             RecordVector& recordVector);

void SimpleReadLatest(const cor::Url& databaseUrl,
             const std::string& database,
             const std::string& branch,
             MetaKey& column,
             RecordVector& recordVector);


} // end namespaces
}


