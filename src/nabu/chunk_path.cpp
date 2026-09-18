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

    // serialize from the highest index down to zero, in both dimensions
    for (size_t i = size(); i > 0; i--) {
        const std::vector<Chunk> &inner = (*this)[i - 1];

        for (size_t j = inner.size(); j > 0; j--) {
            std::ostringstream oss;
            oss << inner[j - 1];
            s += oss.str();

            if (j != 1)
                s += innerDelimiter;
        }

        if (i != 1)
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

    // groups[] and tokens[] were read in highest-to-lowest order, so they
    // are assigned back into this vector of vectors in reverse
    resize(groups.size());
    for (size_t i = 0; i < groups.size(); i++) {
        std::vector<std::string> tokens;
        cor::split(groups[i], std::string(1, innerDelimiter), tokens);

        size_t rowIndex = groups.size() - 1 - i;
        (*this)[rowIndex].resize(tokens.size());
        for (size_t j = 0; j < tokens.size(); j++) {
            std::istringstream iss(tokens[j]);
            Chunk n;
            iss >> n;
            if (iss.fail())
                throw cor::Exception("ChunkPath::parse() -- '%s' not parsable into integers", s.c_str());

            size_t chunkIndex = tokens.size() - 1 - j;
            (*this)[rowIndex][chunkIndex] = n;
        }
    }
}

// Rows 0 and 1 (the column-hash layers -- see AddressResolver::resolve())
// are given their own "column hash:" line, ahead of one line per radix
// layer; a layer's values are parenthesized and comma-separated across
// dimensions when there is more than one.

std::string ChunkPath::print() const {
    // rows 0 and 1 are always the column-hash layers (see
    // AddressResolver::resolve()); give them their own labeled line, ahead
    // of the per-radix lines below
    std::string hashPart;
    if (!empty()) {
        hashPart = "column hash:";
        for (size_t i = 0; i < 2 && i < size(); i++) {
            for (size_t j = 0; j < (*this)[i].size(); j++) {
                std::ostringstream oss;
                oss << (*this)[i][j];
                hashPart += " " + oss.str();
            }
        }
    }

    // rows 2 and up are one per dimension, all the same length (one Chunk
    // per pushed radix). Transpose them so each line holds one radix layer,
    // across every dimension, highest layer index first; with more than one
    // dimension, that layer's values are parenthesized and comma-separated.
    std::string dimensionPart;
    size_t dimensions = size() > 2 ? size() - 2 : 0;

    if (dimensions > 0) {
        size_t layerCount = (*this)[2].size();

        for (size_t k = layerCount; k > 0; k--) {
            if (dimensions > 1)
                dimensionPart += "(";

            for (size_t d = 0; d < dimensions; d++) {
                std::ostringstream oss;
                oss << (*this)[2 + d][k - 1];
                dimensionPart += oss.str();

                if (d != dimensions - 1)
                    dimensionPart += ", ";
            }

            if (dimensions > 1)
                dimensionPart += ")";

            if (k != 1)
                dimensionPart += '\n';
        }
    }

    if (hashPart.empty())
        return dimensionPart;
    if (dimensionPart.empty())
        return hashPart;
    return hashPart + "\n" + dimensionPart;
}

} // end namespace
