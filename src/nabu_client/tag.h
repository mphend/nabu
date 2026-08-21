//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <memory>

#include <nabu/tag.h>

namespace nabu {

namespace client {

class Access;
class IOOperation;

/** class Tag :
 */
class Tag : public nabu::Tag
{
public:
    Tag(nabu::Database& database,
        const std::string& tagName,
        const Version& tagVersion);
    virtual ~Tag();

    MetaDataTable getHead();
    void getColumns(ColumnTable& columns) override;
    void persist();
protected:
    nabu::Database& mDatabase;
};

typedef std::shared_ptr<Tag> TagPtr;

}

}
