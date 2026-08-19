//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <json/value.h>

#include "safe_file.h"

namespace Json
{

class SafeJsonFile : public cor::SafeFile
{
public:
    SafeJsonFile(const std::string& glob) :
            cor::SafeFile(glob)
    {}

    void parse(cor::File& file, size_t size);
    void render(cor::File& file);

    Json::Value mRoot;
};

}
