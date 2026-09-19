//
// chunk_path.h
//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <string>
#include <vector>

#include <json/json.h>

#include "metakey.h"

namespace nabu
{


/** class ChunkPath : a path made of groups of Chunks
 *
 *  This is an address into N-dimensional space, where the number of
 *  rows is N. The length of each row is the number of radix levels used to hold
 *  the data.
 *
 */
class ChunkPath : public std::vector<std::vector<Chunk> >
{
public:
    ChunkPath() {}
    ChunkPath(size_t size) : std::vector<std::vector<Chunk> >(size) {}
    virtual ~ChunkPath() {}

    std::vector<Chunk> mRemainder;

    void toJson(Json::Value& v) const;
    void fromJson(const Json::Value& v);

    // Default row and column delimiter are suitable for encoding in a URL

    std::string getLiteral(char innerDelimiter = '_', char outerDelimiter = '-') const;
    void parse(const std::string& s, char innerDelimiter = '_', char outerDelimiter = '-');

    // human-readable stringification. Probably AI can read it too. No offense.
    std::string print() const;

    // same layout as print(), but each value is printed in hex via
    // BigNumber's printFractionalHex()
    std::string printHex() const;
};

} // end namespace
