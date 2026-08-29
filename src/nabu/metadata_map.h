//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <fstream>
#include <string>
#include <map>
#include <memory>

#include "filenamer.h"
#include "metadata.h"


namespace nabu
{


/** Metadata keyed by MetaKey, with file based persistence
 *
 */
class MetaDataMapImp : public std::map<MetaKey, MetaData>
{
public:
    MetaDataMapImp();
    MetaDataMapImp(MetaKey::Type type);
    virtual ~MetaDataMapImp();

    // used for persisting on local filesystem
    void persist(const std::string& filename) const;
    void persistDocument(std::string& document) const;
    void load(const std::string& filename) { loadImp(filename, false); }
    void loadDocument(const std::string& document);
    MetaKey::Type getType() const { return mType; }

    // compute the hash of the contents
    void hash(unsigned char (*hash)[EVP_MAX_MD_SIZE]) const;

    // serialization over network
    void toJson(Json::Value& json) const;
    void fromJson(const Json::Value& json);

    // used for metadata file repair; infers key type from file,
    // and ignores the MD5
    void loadPermissive(const std::string& filename)  { loadImp(filename, true); }

    std::string print() const;

protected:
    typedef std::map<MetaKey, MetaData> Base;

    void persistDocument(std::ostream& os) const;
    void loadDocument(std::istream& is, bool permissive);
    void loadImp(const std::string& filename, bool permissive);

    MetaKey::Type mType;
};

typedef std::shared_ptr<MetaDataMapImp> MetaDataMap;

} // end namespace
