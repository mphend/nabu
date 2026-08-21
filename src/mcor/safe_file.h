//
//  safe_file.h
//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT

#pragma once

#include <stdint.h>

#include <mcor/mfile.h>

namespace cor {
/** class SafeFile, a class that uses two versioned, CRC validated files to allow
 *  interruption safe writing of what is logically a single file
 *
 */

class SafeFile {
public:
    // pathGlob must be of form:
    //    any/number/of/directories/something.any.number.of.dots.*.some_extension
    SafeFile(const std::string &pathGlob);

    virtual ~SafeFile();

    // returns whether a file was loaded or not
    bool load();

    void save();

    virtual void parse(cor::File &file, size_t size) = 0;

    virtual void render(cor::File &file) = 0;

private:
    const std::string mPathGlob;
    uint64_t mCurrentVersion;
    std::string mCurrentFileName;

    uint64_t extractVersion(const std::string &fileName);

    std::string produceVersion(uint64_t version);
};
}
