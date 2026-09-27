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
#include <nabu/column_name.h>

#include <mcor/big_number_range.h>
#include <mcor/url.h>


namespace nabu {
namespace client {

void simpleExtents(const cor::Url& databaseUrl,
             const std::string& database,
             const std::string& branch,
             std::map<ColumnName, cor::BigNumberRange>& extents);

void simpleRead(const cor::Url& databaseUrl,
             const std::string& database,
             const std::string& branch,
             ColumnName& column,
             const cor::BigNumberRange& timeRange,
             RecordVector& recordVector);

void simpleReadLatest(const cor::Url& databaseUrl,
             const std::string& database,
             const std::string& branch,
             ColumnName& column,
             RecordVector& recordVector);


} // end namespaces
}


