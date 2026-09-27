//
// chunk_path.h
//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include <json/json.h>

namespace nabu
{

typedef uint32_t Chunk;


/** class ChunkRow : a single dimension's path of Chunks -- one row of a
 *  ChunkPath. This is the flat, single-sequence addressing path that
 *  MetaDataTable's tree-walking and file-naming machinery works with
 *  directly (that machinery only ever walks one path at a time; it is not
 *  aware of dimensionality).
 *
 *  begin() is leaf (layer 0)
 *  end() is root-1 (layer N)
 *
 */
class ChunkRow : public std::vector<Chunk>
{
public:
    ChunkRow() : mRemainder(0) {}
    ChunkRow(size_t size) : std::vector<Chunk>(size), mRemainder(0) {}
    virtual ~ChunkRow() {}

    bool valid() const { return !empty(); }
    operator bool() const { return valid(); }

    void toJson(Json::Value& v) const;
    void fromJson(const Json::Value& v);

    uint32_t mRemainder;

    std::string getLiteral(char delimiter = '_') const;
    void parse(const std::string& s, char delimiter = '_');

    ChunkRow operator+(unsigned int) const;

    // return path down from root to given layer
    // So, for path of <root>:3:2:1:0
    //   DownTo(2) => 3:2
    //   DownTo(1) => 2:3:1
    ChunkRow rootDownTo(size_t layer) const;

    // zero given layer and all past it
    // ex: 1 2 3
    //     ZeroOut(1)
    //     1 0 0
    //
    // returns the row up to that layer, e.g.,
    //     ZeroOut(0)
    //     1 2
    ChunkRow zeroOut(size_t layer);

    void reverse();
};

bool operator >(const ChunkRow& t1, const ChunkRow& t2);
bool operator >=(const ChunkRow& t1, const ChunkRow& t2);
bool operator <(const ChunkRow& t1, const ChunkRow& t2);
bool operator <=(const ChunkRow& t1, const ChunkRow& t2);
bool operator ==(const ChunkRow& t1, const ChunkRow& t2);
bool operator !=(const ChunkRow& t1, const ChunkRow& t2);


ChunkRow operator+(Chunk key, const ChunkRow& path);

std::ostream& operator <<(std::ostream& os, const ChunkRow& p);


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
