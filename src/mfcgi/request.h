//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <string>

#include <fcgiapp.h>

#include <mcor/istring_map.h>
#include <mcor/mthread.h>

#include "stream.h"

namespace fcgi {


/** class Environment : wrap of the stuff in the headers, but these
 *  are not the header directly; the key is specific to FCGI
 *
 */
class Environment : public cor::IStringMap
{
public:
    // overloaded to throw 400 error on miss
    int readInt(const std::string& key) const;
    std::string readString(const std::string& key) const;
};


/** class Request
 *
 */
class Request
{
public:
    Request(FCGX_Request* request);
    ~Request();

    Stream& getReader() { return mReader; }
    Stream& getWriter() { return mWriter; }
    Stream& getError() { return mError; }
    // these are shortcuts, meant to avoid manual and error-prone
    // invocation of request->getWriter().Write(*) stuff in the
    // correct order, remembering to set the status code, etc.
    // if type is NULL, sets content type to "application/json"
    void reply(int code, Header& header, const std::string& s, const char* contentType = NULL);
    void reply(int code, Header& header, const Json::Value& v);
    void reply(int code, Header& header);
    // if type is NULL, sets content type to "application/octet-stream"
    void reply(int code, Header& header, const std::vector<char>& data, const char* contentType = NULL);
    void reply(int code, Header& header, const std::vector<unsigned char>& data, const char* contentType = NULL);

    const Environment& getEnvironment();

    void commit();

    // throws if writing was not successful
    void assertWriterStream() { getWriter().assert(); }

protected:
    FCGX_Request* mRequest;
    Stream mReader;
    Stream mWriter;
    Stream mError;
    Environment mEnvironment;

    void parseEnvironment();
    bool mEnvironmentValid;
};


}
