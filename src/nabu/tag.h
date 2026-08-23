//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <memory>

#include "access_table.h"
#include "database.h"
#include "exception.h"
#include "metadata_table.h"
#include "version.h"

namespace nabu
{

class TagImp;

/** class Tag
 *
 */

class Tag
{
public:
    Tag(Database& database,
        const std::string& tagName,
        const Version& tagVersion);
    virtual ~Tag();

    Database& getDatabase() { return mDatabase; }
    const Database& getDatabase() const { return mDatabase; }

    const std::string& getLiteral() const { return mTagName; }
    Version getVersion() const { return mVersion; }
    void moveVersion(const Version& version) { mVersion = version; }

    void toJson(Json::Value& v);

    virtual MetaDataTable getHead() = 0;
    // return columns
    virtual void getColumns(ColumnTable& columns) = 0;
    virtual void persist() = 0;

    virtual TagImp& getImp()
    {
        throw nabu::FatalException(mDatabase.getLiteral(), "getImp() called on a non-concrete Tag instance");
    }

    virtual const TagImp& getImp() const
    {
        throw nabu::FatalException(mDatabase.getLiteral(), "getImp() called on a non-concrete Tag instance");
    }

protected:
    Database& mDatabase;
    const std::string mTagName;
    Version mVersion;
};


typedef std::shared_ptr<Tag> TagPtr;

}
