//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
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


PhysicalAddress::PhysicalAddress(const ColumnName &column, const Coordinate &coordinate) : mColumn(column),
    mCoordinate(coordinate) {
}


std::string PhysicalAddress::print() const {
    std::string s = mColumn.getLiteral();
    s += " " + mCoordinate.print();
    return s;
}


} // end namespace
