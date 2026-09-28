//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <memory>

#include <nabu/access.h>
#include <nabu/io_op.h>
#include <nabu/column_name.h>

#include <mcor/url.h>


namespace nabu {

namespace client {

class Access;

/** class IOPImp :
 *
 */
class IOOperation : public nabu::IOOperation
{
public:
    IOOperation(const cor::Url& url,
                nabu::Access* access,
                const cor::BigNumberRange& timeRange,
                IterationDirection direction,
                const muuid::uuid& handle);
    virtual ~IOOperation();

    std::string getHandle() const { return mHandle.string(); }


    // ==== Read operations

    // read up to count records
    void read(const ColumnName& column,
              RecordVector& records,
              size_t count,
              BigNumber until = BigNumber::maxPositive());

    // next record to read will be at or after whence
    bool readSeek(const ColumnName& column, const BigNumber& whence);

    //void Search(const ColumnName& column,
    //                  const std::string& predicate,
    //                  nabu::SearchResultVector& results);

    // ==== Write Operations
    void commit();
    void abort();

    // write records
    // NOTE: templateResolver is not yet wired through the wire protocol;
    // a brand new column created via this client always gets the remote
    // database's default AddressResolver
    void write(const ColumnName& column, const RecordVector& records,
              const AddressResolver* templateResolver = nullptr);

    const cor::BigNumberRange& getTimeRange() const { return mTimeRange; }

    void toJson(Json::Value& v) const;

    const cor::Url& getURL()const { return mUrl; }

    // deletes the proxy on the far end
    void close();

protected:
    const cor::Url mUrl;
    nabu::Access* mAccess;

    void commitImp(bool abort);

    // XXX make default and copy constructors hidden
    //IOPImp();
    //IOPImp(const IOPImp& other);
    //void operator=(const IOPImp& other);
};

typedef std::shared_ptr<IOOperation> IOOperationPtr;

} // end namespaces
}

