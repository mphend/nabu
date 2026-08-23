//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

namespace nabu
{

class Trace
{
public:
    static void printf(const char* format, ... );

    static void enable(bool b);
};

} // end namespace
