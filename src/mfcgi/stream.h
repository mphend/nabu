//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <json/value.h>
#include <string>

#include <fcgiapp.h>

#include <mcor/mfile.h>


namespace fcgi {

class Header;

/** class Stream : wraps fcgi Stream
 *
 */
class Stream : public cor::File
{
public:
    Stream(FCGX_Stream* stream);
    virtual ~Stream();

    // File interface
    virtual void open() {} // these objects cannot be opened
    virtual size_t read(char* buffer, size_t count);
    virtual size_t write(const char* buffer, size_t count);

    // string conveniences
    virtual void read(std::string& s);
    // JSON
    virtual void read(Json::Value& v);

    // binary conveniences
    virtual void write8(uint8_t v);
    virtual void write16(uint16_t v);
    virtual void write32(uint32_t v);
    virtual void write64(uint64_t v);

    virtual uint8_t read8();
    virtual uint16_t read16();
    virtual uint32_t read32();
    virtual uint64_t read64();

    // check stream error state, throws if set
    void assert();
    // return error state
    bool checkError();
    // return error description
    std::string getError();

    // flush the stream; probably not useful
    void flush();

protected:
    FCGX_Stream* mStream;

private:
    // prevent accidental copying
    Stream(const Stream& other);
    void operator=(const Stream& other);
};


}
