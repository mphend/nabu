//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <fstream>
#include <sstream>

#include <mcor/mexception.h>
#include <mcor/mfile.h>

#include "json_config.h"

namespace cor {
JsonConfig::JsonConfig() {
}


JsonConfig::JsonConfig(const Json::Value &v) {
    merge(v);
}


void JsonConfig::merge(const std::string &file) {
    Json::Value v;

    try {
        Json::Reader r;
        std::ifstream ifs(file);
        if (!r.parse(ifs, v))
            throw cor::Exception("%s", r.getFormattedErrorMessages().c_str());

        merge(v);
    } catch (const std::exception &err) {
        throw cor::Exception("Error reading JSON file '%s': %s", file.c_str(), err.what());
    }
}


bool JsonConfig::mergeIfExists(const std::string &file) {
    if (cor::filesystem::exists(file)) {
        merge(file);
        return true;
    }
    return false;
}


void JsonConfig::merge(const Json::Value &v) {
    // add these to the structure, clobbering if necessary
    Json::Value::const_iterator vi = v.begin();
    for (; vi != v.end(); vi++)
        mImp[vi.key().asString()] = *vi;
}


std::string JsonConfig::print() {
    Json::StyledStreamWriter jsw;
    std::ostringstream oss;
    jsw.write(oss, mImp);

    return oss.str();
}


int JsonConfig::readInt(const std::string &key) const {
    return cor::readInt(key, mImp);
}


int readInt(const std::string &key, const Json::Value &at) {
    if (at[key].isNull())
        throw cor::Exception("Missing configuration key '%s'", key.c_str());
    const Json::Value &v = at[key];
    if (!v.isInt() && !v.isDouble()) // tolerate double, will truncate
        throw cor::Exception("Expected an integer value for '%s'", key.c_str());
    return v.asInt();
}


bool JsonConfig::readBool(const std::string &key) const {
    return cor::readBool(key, mImp);
}


bool readBool(const std::string &key, const Json::Value &at) {
    if (at[key].isNull())
        throw cor::Exception("Missing configuration key '%s'", key.c_str());
    const Json::Value &v = at[key];
    if (!v.isBool() && !v.isInt()) // allow "0" and "1" as well as "false" and "true"
        throw cor::Exception("Expected a boolean as value for '%s'", key.c_str());
    if (v.isBool())
        return v.asBool();
    return (v.asInt() != 0);
}


double JsonConfig::readDouble(const std::string &key) const {
    return cor::readDouble(key, mImp);
}


double readDouble(const std::string &key, const Json::Value &at) {
    if (at[key].isNull())
        throw cor::Exception("Missing configuration key '%s'", key.c_str());
    const Json::Value &v = at[key];
    if (!v.isDouble() && !v.isInt()) // JSON demands "4.0", not just "4", but tolerate this
        throw cor::Exception("Expected a double as value for '%s'", key.c_str());
    return v.asDouble();
}


std::string JsonConfig::readString(const std::string &key) const {
    return cor::readString(key, mImp);
}


std::string readString(const std::string &key, const Json::Value &at) {
    if (at[key].isNull())
        throw cor::Exception("Missing configuration key '%s'", key.c_str());
    const Json::Value &v = at[key];
    if (!v.isString())
        throw cor::Exception("Expected a string as value for '%s'", key.c_str());
    return v.asString();
}


cor::Time JsonConfig::readDate(const std::string &key) const {
    return cor::readDate(key, mImp);
}


bool JsonConfig::hasMember(const std::string &key) const {
    return mImp.isMember(key);
}


JsonConfig JsonConfig::subConfig(const std::string &key) const {
    if (hasMember(key)) {
        Json::Value &v = mImp[key];
        return JsonConfig(v);
    }
    throw cor::Exception("Missing subconfig at '%s'", key.c_str());
}


const Json::Value &JsonConfig::getJson(const std::string &key) const {
    if (mImp[key].isNull())
        throw cor::Exception("Missing configuration key '%s'", key.c_str());

    return mImp[key];
}


const Json::Value &JsonConfig::getJson() const {
    return mImp;
}


cor::Time readDate(const std::string &key, const Json::Value &at) {
    std::string s = readString(key, at);

    cor::Time t;
    try {
        t.fromString(s, "%Y-%m-%d %H:%M:%S");
    } catch (const cor::Exception &err) {
        throw cor::Exception("Option '%s' must be in format Y-m-d H:M:S", key.c_str());
    }
    return t;
}
} //  end namespace
