//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

namespace nabu
{

class Context
{
public:
    Context(const char* format, ...);
    ~Context();
};

// everything
void DumpContext();

// just this thread
void DumpThisContext();

} // end namespace
