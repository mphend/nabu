//
// request.h : yet another wrap of HTTP client request and response on top of CURL
//
// This is not a complete effort at wrapping the protocol.
//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <memory>
#include <string>
#include <vector>

#include <curl/curl.h>
#include <json/value.h>
#include <mcor/url.h>

#include "http_headers.h"
#include "http_parameters.h"

namespace http {

// Content type
typedef enum {
    eBinary,
    eText,
    eJson,

    eUnknown
} ContentType;

std::string getContentTypeString(ContentType type);

typedef std::vector<unsigned char> Binary;
typedef std::shared_ptr<Binary> BinaryPtr;
typedef std::shared_ptr<Json::Value> JsonPtr;
typedef std::shared_ptr<const Json::Value> JsonConstPtr;

class Request;
typedef std::shared_ptr<Request> RequestPtr;

const int defaultTimeoutSeconds = 30;

/** Class Request : an HTTP request or response
 *
 *  This class acts like a chimera, acting as any of several possible payloads
 *  types.
 *
 */
class Request
{
public:
    Request();
    virtual ~Request();

    ContentType getType() const;

    // explicitly set the type; generally, this is not necessary, but is
    // useful to allow a 'forced' conversion. For instance, if data is
    // received as binary but is to be interpreted as JSON, etc.
    void setType(ContentType type);

    // set content as JSON
    void setJson(const Json::Value& v);
    void setJson(JsonPtr v);

    // set content as text
    void setText(const std::string& s);

    // set content as binary
    void setBinary(const Binary& v);
    void setBinary(const std::string& s);
    void setBinary(BinaryPtr v);


    RequestPtr get(const cor::Url& url,
                   const ParameterMap& parameterMap,
                   int timeoutSec = defaultTimeoutSeconds);
    RequestPtr post(const cor::Url& url,
                    const ParameterMap& parameterMap,
                    int timeoutSec = defaultTimeoutSeconds);
    RequestPtr put(const cor::Url& url,
                   const ParameterMap& parameterMap,
                   int timeoutSec = defaultTimeoutSeconds);
    RequestPtr Delete(const cor::Url& url,
                      const ParameterMap& parameterMap,
                      int timeoutSec = defaultTimeoutSeconds);

    // returns if there is any data, in any form
    bool empty() const;

    // assert that payload is JSON or can be interpreted as JSON
    // and return it
    Json::Value getJson() const;
    void getJson(Json::Value& v) const;
    JsonPtr getJsonPtr();
    JsonConstPtr getJsonPtr() const;

    // assert that payload is text and return it
    std::string getText() const;
    void getText(std::string& s) const;

    // assert that payload is binary and return it
    Binary getBinary() const;
    void getBinary(Binary& v) const;
    // Do not use this to try to gain access to write the data; use
    // setBinary() instead
    //
    // e.g.,
    //    BinaryPtr newData(new http::Binary);
    //    ...
    //    (do stuff to fill in newData)
    //    ...
    //    request.setBinary(newData);
    BinaryPtr getBinaryPtr();

    // return the numeric code, ala 200, 404, etc.
    int code() const;
    // return the string following the code, ala "Bad Gateway"
    std::string codeString() const;

    // throws an exception if Code() is not expectedCode
    void assertReturnCode(int expectedCode) const;
    // throws an exception if Code() is not < 300
    void assertNonErrorCode() const;

    HeaderMap getHeaders() const;
    void getHeaders(HeaderMap& headerMap) const;
    // set the headers for outgoing request; this is normally not necessary
    void setHeaders(const HeaderMap& headerMap);

    // debug dump of this object
    std::string print() const;

protected:
    BinaryPtr mBinary;
    mutable JsonPtr   mJson;
    mutable bool  mJsonParsed; // tracks lazy parsing
    bool mAutomaticTyping;
    ContentType mType;
    HeaderMap mHeaders;

    static CURL* getHandle();
    void open(); // ensure handle is valid
    CURL* mHandle;

    // set the type of this by the 'Content-Type' header value
    // in contentType
    void setType(const std::string& contentType);

    // convert mBinary into Json::Value and throw if invalid JSON
    void parseJson() const;

    typedef enum {
        eGet,
        ePut,
        ePost,
        eDelete
    } Method;

    // returns a string describing the method
    static std::string methodString(Method m);

    // Issues the request
    RequestPtr transmit(const cor::Url& url,
                  Method method,
                  const ParameterMap& parameterMap,
                  long timeoutSec);
};

} // end namespace
