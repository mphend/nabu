//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <string>

#include <mcor/mfile.h>

namespace cor
{


/** class StringFile : File interface of a std::string
 *
 */
class StringFile : public File
{
public:
    StringFile() : mReadIndex(0) {}
    StringFile(const std::string& s) : mImp(s), mReadIndex(0) {}
    void Open() {}

    size_t read(char* buffer, size_t count);
    size_t write(const char* buffer, size_t count);

    size_t size() { return mImp.size(); }
    void Delete() {}
    void seek(size_t offset, int whence) { throw cor::Exception("Seek unsupported on StringFile"); }
    size_t where() { return mReadIndex; }
    int select(double timeoutSeconds, Selection selection, double* timeLeftSeconds = NULL) { return 1; }

    const std::string& String() const { return mImp; }

private:
    size_t mReadIndex;
    std::string mImp;
};

}

