//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <algorithm>
#include <fstream>
#include <locale>

#include <mcor/mexception.h>

#include "options.h"


std::string ProgOptions::nabuDirectory() {
    return readString("NabuDirectory");
}


int ProgOptions::webPortNumber() const {
    return readInt("WebPortNumber");
}


std::string ProgOptions::prefix() const {
    return readString("Prefix");
}


std::string
ProgOptions::simplifiedPrefix() const {
    return readString("SimplifiedPrefix");
}


int ProgOptions::cacheSizeLimit() const {
    return readInt("CacheLimit");
}


int ProgOptions::IOAccessTimeoutSeconds() const {
    return readInt("IOAccessTimeoutSeconds");
}


int ProgOptions::selectBlockPeriodSeconds() const {
    return readInt("SelectBlockPeriodSeconds");
}


ProgOptions &Options() {
    static ProgOptions p;

    return p;
}
