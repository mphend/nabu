//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <cstdint>
#include <string>
#include <utility>
#include <vector>

#include <mcor/big_number.h>

#include "chunk_path.h"
#include "column_name.h"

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
    PhysicalAddress(const ColumnName& column, const Coordinate& coordinate);

    ColumnName mColumn;
    Coordinate mCoordinate;

    std::string print() const;
};



}
