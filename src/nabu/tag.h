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
#include "journal.h"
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

    Database& GetDatabase() { return mDatabase; }
    const Database& GetDatabase() const { return mDatabase; }

    const std::string& GetLiteral() const { return mTagName; }
    Version GetVersion() const { return mVersion; }
    void MoveVersion(const Version& version) { mVersion = version; }

    void ToJson(Json::Value& v);

    virtual MetaDataTable GetHead() = 0;
    // return columns
    virtual void getColumns(ColumnTable& columns) = 0;
    virtual void Persist() = 0;

    virtual TagImp& GetImp()
    {
        throw nabu::FatalException(mDatabase.GetLiteral(), "GetImp() called on a non-concrete Tag instance");
    }

    virtual const TagImp& GetImp() const
    {
        throw nabu::FatalException(mDatabase.GetLiteral(), "GetImp() called on a non-concrete Tag instance");
    }

protected:
    Database& mDatabase;
    const std::string mTagName;
    Version mVersion;
};


typedef std::shared_ptr<Tag> TagPtr;

}
