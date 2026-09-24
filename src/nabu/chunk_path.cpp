//
// chunk_path.cpp
//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <algorithm>
#include <sstream>

#include <mcor/big_number.h>
#include <mcor/mexception.h>
#include <mcor/strutil.h>

#include "chunk_path.h"

namespace nabu {

void ChunkRow::toJson(Json::Value &v) const {
    if (empty()) {
        v = Json::Value(); // null
    } else {
        for (size_t i = 0; i < size(); i++)
            v[(int) i] = (*this)[i];
    }
}


void ChunkRow::fromJson(const Json::Value &v) {
    if (v.isNull()) {
        clear();
    } else {
        if (!v.isArray())
            throw cor::Exception("ChunkRow::fromJson -- JSON is not an array");
        resize(v.size());
        for (size_t i = 0; i < size(); i++)
            (*this)[i] = v[(int) i].asUInt();
    }
}


std::string ChunkRow::getLiteral(char delimiter) const {
    if (empty())
        return "root";

    std::string s;
    for (int i = size() - 1; i >= 0; i--) {
        std::ostringstream oss;
        oss << (*this)[i];
        s += oss.str();

        if (i != 0)
            s += delimiter;
    }

    return s;
}


void ChunkRow::parse(const std::string &s, char delimiter) {
    clear();
    if (s.empty())
        return;

    std::vector<std::string> v;
    std::string ds;
    ds.push_back(delimiter);
    cor::split(s, ds, v);

    if ((v.size() == 1) && (v[0] == "root"))
        return;

    resize(v.size());
    for (size_t i = 0; i < size(); i++) {
        std::istringstream iss(v[i]);
        Chunk n;
        iss >> n;
        if (iss.fail())
            throw cor::Exception("ChunkRow::parse() -- '%s' not parsable into integers", s.c_str());
        (*this)[i] = n;
    }
    reverse();
}


ChunkRow ChunkRow::operator+(unsigned int x) const {
    ChunkRow r = *this;
    r.push_back(x);
    return r;
}


ChunkRow ChunkRow::rootDownTo(size_t layer) const {
    ChunkRow r(size() - layer);

    if (layer >= size())
        throw cor::Exception("ChunkRow::RootDownTo(%d) exceeds size %d\n", layer, size());
    std::copy(begin() + layer, end(), r.begin());

    return r;
}


ChunkRow ChunkRow::zeroOut(size_t layer) {
    if (layer > size())
        throw cor::Exception("ChunkRow::ZeroOut(%d) exceeds size %d\n", layer, size());

    ChunkRow r;
    size_t i = size() - 1;

    if (i >= layer) {
        while (true) {
            r.push_back((*this)[i]);
            if (i == layer)
                break;
            i--;
        }
    }

    for (size_t i = 0; i < layer; i++) {
        (*this)[i] = 0;
    }

    return r;
}


void ChunkRow::reverse() {
    std::reverse(begin(), end());
}


bool operator >(const ChunkRow &t1, const ChunkRow &t2) {
    if (t1.size() != t2.size())
        return t1.size() > t2.size();

    for (size_t i = 0; i < t1.size(); i++) {
        if (t1[i] > t2[i])
            return true;
        if (t1[i] < t2[i])
            return false;
    }
    return false; // equal
}


bool operator >=(const ChunkRow &t1, const ChunkRow &t2) {
    if (t1.size() != t2.size())
        return t1.size() > t2.size();

    for (size_t i = 0; i < t1.size(); i++) {
        if (t1[i] > t2[i])
            return true;
        if (t1[i] < t2[i])
            return false;
    }
    return true; // equal
}


bool operator <(const ChunkRow &t1, const ChunkRow &t2) {
    if (t1.size() != t2.size())
        return t1.size() > t2.size();

    for (size_t i = 0; i < t1.size(); i++) {
        if (t1[i] < t2[i])
            return true;
        if (t1[i] > t2[i])
            return false;
    }
    return false; // equal
}


bool operator <=(const ChunkRow &t1, const ChunkRow &t2) {
    if (t1.size() != t2.size())
        return t1.size() > t2.size();

    for (size_t i = 0; i < t1.size(); i++) {
        if (t1[i] < t2[i])
            return true;
        if (t1[i] > t2[i])
            return false;
    }
    return true; // equal
}


bool operator ==(const ChunkRow &t1, const ChunkRow &t2) {
    if (t1.size() != t2.size())
        return false;

    for (size_t i = 0; i < t1.size(); i++) {
        if (t1[i] != t2[i])
            return false;
    }
    return true; // equal
}


bool operator !=(const ChunkRow &t1, const ChunkRow &t2) {
    return !(t1 == t2);
}


ChunkRow operator+(const MetaKey &key, const ChunkRow &path) {
    // prepend chunks, ignore addresses
    if (!key.isChunk())
        return path;

    ChunkRow r(path.size() + 1);
    r[0] = key.getChunk();
    for (size_t i = 0; i < path.size(); i++)
        r[i + 1] = path[i];
    return r;
}


std::ostream &operator <<(std::ostream &os, const ChunkRow &p) {
    os << p.getLiteral();
    return os;
}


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

// Each row is one dimension, all the same length (one Chunk per pushed
// radix). Transposed so each line holds one radix layer, across every
// dimension, highest layer index first; a layer's values are parenthesized
// and comma-separated across dimensions when there is more than one.

std::string ChunkPath::print() const {
    std::string s;
    size_t dimensions = size();

    if (dimensions > 0) {
        size_t layerCount = (*this)[0].size();

        for (size_t k = layerCount; k > 0; k--) {
            if (dimensions > 1)
                s += "(";

            for (size_t d = 0; d < dimensions; d++) {
                std::ostringstream oss;
                oss << (*this)[d][k - 1];
                s += oss.str();

                if (d != dimensions - 1)
                    s += ", ";
            }

            if (dimensions > 1)
                s += ")";

            if (k != 1)
                s += '\n';
        }
    }

    return s;
}


std::string ChunkPath::printHex() const {
    std::string s;
    size_t dimensions = size();

    if (dimensions > 0) {
        size_t layerCount = (*this)[0].size();

        for (size_t k = layerCount; k > 0; k--) {
            if (dimensions > 1)
                s += "(";

            for (size_t d = 0; d < dimensions; d++) {
                s += BigNumber(0, (*this)[d][k - 1], false).printFractionalHex();

                if (d != dimensions - 1)
                    s += ", ";
            }

            if (dimensions > 1)
                s += ")";

            if (k != 1)
                s += '\n';
        }
    }

    return s;
}

} // end namespace
