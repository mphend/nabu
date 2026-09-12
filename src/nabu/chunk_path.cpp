//
// chunk_path.cpp
//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <sstream>

#include <mcor/mexception.h>
#include <mcor/strutil.h>

#include "chunk_path.h"

namespace nabu {

void ChunkPath::toJson(Json::Value &v) const {
    if (empty()) {
        v = Json::Value(); // null
    } else {
        v = Json::Value(Json::arrayValue);
        for (size_t i = 0; i < size(); i++) {
            const std::vector<Chunk> &inner = (*this)[i];

            Json::Value group(Json::arrayValue);
            for (size_t j = 0; j < inner.size(); j++)
                group[(int) j] = inner[j];

            v[(int) i] = group;
        }
    }
}


void ChunkPath::fromJson(const Json::Value &v) {
    clear();
    if (v.isNull())
        return;

    if (!v.isArray())
        throw cor::Exception("ChunkPath::fromJson() -- JSON is not an array");

    resize(v.size());
    for (size_t i = 0; i < size(); i++) {
        const Json::Value &group = v[(int) i];
        if (!group.isArray())
            throw cor::Exception("ChunkPath::fromJson() -- JSON group is not an array");

        (*this)[i].resize(group.size());
        for (size_t j = 0; j < (*this)[i].size(); j++)
            (*this)[i][j] = group[(int) j].asUInt();
    }
}


std::string ChunkPath::getLiteral(char innerDelimiter, char outerDelimiter) const {
    std::string s;

    for (size_t i = 0; i < size(); i++) {
        const std::vector<Chunk> &inner = (*this)[i];

        for (size_t j = 0; j < inner.size(); j++) {
            std::ostringstream oss;
            oss << inner[j];
            s += oss.str();

            if (j != inner.size() - 1)
                s += innerDelimiter;
        }

        if (i != size() - 1)
            s += outerDelimiter;
    }

    return s;
}


void ChunkPath::parse(const std::string &s, char innerDelimiter, char outerDelimiter) {
    clear();
    if (s.empty())
        return;

    std::vector<std::string> groups;
    cor::split(s, std::string(1, outerDelimiter), groups);

    resize(groups.size());
    for (size_t i = 0; i < groups.size(); i++) {
        std::vector<std::string> tokens;
        cor::split(groups[i], std::string(1, innerDelimiter), tokens);

        (*this)[i].resize(tokens.size());
        for (size_t j = 0; j < tokens.size(); j++) {
            std::istringstream iss(tokens[j]);
            Chunk n;
            iss >> n;
            if (iss.fail())
                throw cor::Exception("ChunkPath::parse() -- '%s' not parsable into integers", s.c_str());
            (*this)[i][j] = n;
        }
    }
}

} // end namespace
