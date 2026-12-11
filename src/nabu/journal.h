//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <map>
#include <memory>

#include <mcor/big_number_range.h>
#include <mcor/mmutex.h>
#include <mcor/timerange.h>

#include "record.h"
#include "column_name.h"

namespace nabu
{

class LabelState;
class DatabaseImp;


/** class Journal :
 *
 */

class JournalImp
{
public:
    JournalImp(LabelState* label, const ColumnName& column);

    // construct a journal just to parse a file; this object cannot
    // behave fully like a journal, for instance, be Clear()ed, etc.
    JournalImp(const std::string& fileName);

    ~JournalImp();

    // The first record to be returned will be the second after the beginning
    // of timeRange if exclusiveBeginning is true.  Some use-cases assume
    // exclusive beginning of timeRange, because it was already read.
    void read(const cor::BigNumberRange& timeRange, RecordVector& records, bool exclusiveBeginning = true);
    bool read(const BigNumber& time, Record& records);
    void append(RecordVector& records);

    cor::BigNumberRange extents() const;
    BigNumber getLastTime() const { return extents().final(); }

    // loads journal from disk, dealing with possibly interrupted
    // clear
    void load();

    // clear all records up to and including final, rendering a new
    // journal file
    void clear(const BigNumber& final);

protected:
    LabelState* mLabel;
    const ColumnName mColumnAddress;

    mutable cor::MMutex mMutex;
    typedef std::map<BigNumber, Record> RecordMap;
    RecordMap mRecords;

    void parseFile(const std::string& filename);
    void writeRecord(cor::File& file, Record record);
    void writeHeader(cor::File& file);

};

typedef std::shared_ptr<JournalImp> Journal;
typedef std::map<ColumnName, Journal> JournalMap;

}
