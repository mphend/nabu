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

#include <string>
#include <vector>

#include <json/json.h>
#include <mcor/big_number.h>

#include "column_name.h"

namespace nabu
{

/* Layers:
 *
 * Layer 0 is the root, which is the first of two layers that hold the
 * column name hash
 *
 * Layer 2 is the first layer of the physical address.
 *
 */

/** class Coordinate : a multi-dimensional number
 *
 */
struct Coordinate : public std::vector<BigNumber>
{
    Coordinate() {};
    Coordinate(const BigNumber& bt);
    Coordinate(const BigNumber& bt1, const BigNumber& bt2);
    Coordinate(size_t size);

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

    Coordinate mColumnHash;

    std::string print() const;
};


/** class AddressResolver
 *
 */
class AddressResolver
{
public:
    AddressResolver();

    void pushRadix(const Coordinate& radix);

    // translate a physical address into a hierarchical address
    Coordinate resolve(size_t layer,
                       const PhysicalAddress& physicalAddress,
                       Coordinate& remainder);

    std::string print() const;

private:
    std::vector<Coordinate> mRadixes;
};

}
