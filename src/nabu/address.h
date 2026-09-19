//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

// THIS IS NOT CURRENTLY USED
//
// This is part of multi-dimensional support. Ignore this file for now.
//
//
#pragma once

#include <cstdint>
#include <string>
#include <utility>
#include <vector>

#include <mcor/big_number.h>

#include "chunk_path.h"
#include "column.h"

namespace nabu
{


/** class Coordinate : a multi-dimensional number describing physical space
 *  (time, lat/lon, etc.)
 *
 */
struct Coordinate : public std::vector<BigNumber>
{
    Coordinate() {};
    Coordinate(const BigNumber& bt);
    Coordinate(const BigNumber& bt1, const BigNumber& bt2);
    Coordinate(size_t size);

    // return if all dimensions are zero
    bool isOrigin() const;

    std::string print() const;
    std::string printHex() const;
};


/** class PhysicalAddress : address in physical terms
 *
 */
struct PhysicalAddress
{
    PhysicalAddress();
    PhysicalAddress(const ColumnId& column, const Coordinate& coordinate);

    ColumnId mColumn;
    Coordinate mCoordinate;

    Coordinate mColumnHash;

    std::string print() const;
};



}
