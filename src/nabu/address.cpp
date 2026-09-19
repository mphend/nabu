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

#include <cinttypes>

#include <mcor/binary.h>
#include <mcor/mexception.h>
#include <mcor/strutil.h>

#include "address.h"


namespace nabu {
Coordinate::Coordinate(const BigNumber &n) : std::vector<BigNumber>(1, n) {
}


Coordinate::Coordinate(const BigNumber &n1, const BigNumber &n2) : std::vector<BigNumber>(2) {
    (*this)[0] = n1;
    (*this)[1] = n2;
}


Coordinate::Coordinate(size_t size) : std::vector<BigNumber>(size) {
}


bool Coordinate::isOrigin() const {
    for (auto it = begin(); it != end(); ++it) {
        if (!it->isZero())
            return false;
    }
    return true;
}


std::string
Coordinate::print() const {
    if (empty())
        return "";
    if (size() == 1)
        return front().printFractional();

    std::string s = "< ";
    for (size_t i = 0; i < size() - 1; i++)
        s += operator[](i).printFractional() + ", ";
    s += back().print() + " >";

    return s;
}


std::string Coordinate::printHex() const {
    if (empty())
        return "";
    if (size() == 1)
        return front().printFractionalHex();

    std::string s = "< ";
    for (size_t i = 0; i < size() - 1; i++)
        s += operator[](i).printFractionalHex() + ", ";
    s += back().print() + " >";

    return s;
}


PhysicalAddress::PhysicalAddress() {
}


PhysicalAddress::PhysicalAddress(const ColumnId &column, const Coordinate &coordinate) : mColumn(column),
    mCoordinate(coordinate) {
    cor::HashValue hash = column.hash();

    // Convert hash of column into a one-dimensional coordinate. There is no
    // physical interpretation of this, but the desire is to have two layers
    // of metadata for columns with evenly-distributed density. Thus the hash
    // of an already unique, but not necessarily uncorrelated (bit-wise), number.
    mColumnHash = Coordinate(1);
    mColumnHash[0].integerPart(cor::unpack64(hash.mValue));
    mColumnHash[0].fractionalPart(cor::unpack64(hash.mValue + 8));
}


std::string PhysicalAddress::print() const {
    std::string s = mColumn.string();
    s += " (" + mColumnHash.printHex() + ") ";
    s += mCoordinate.print();
    return s;
}


} // end namespace
