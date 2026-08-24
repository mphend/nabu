//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <string>

#include <curl/curl.h>
#include <mcor/istring_map.h>


namespace http {


/** Class HeaderMap : map of HTTP headers, plus return code
 *
 */
class HeaderMap : public cor::IStringMap
{
public:
    HeaderMap();
    ~HeaderMap();

    // parse the entire header string
    void parse(const std::string& s);

    // return the numeric code, ala 200, 404, etc.
    int code() const { return mCode; }

    // return the string following the code, ala "Bad Gateway"
    std::string codeString() const { return mCodeString; }

    // creates a curl_slist for the contained headers, which this
    // object owns. If there are no headers, returned curl_slist* will be NULL.
    const struct curl_slist* getCurlHeaders();

protected:
    int mCode;
    std::string mCodeString;

    curl_slist* mHeadersCurl;
};

// utility to dump the curl headers directly, in case you really want
// to see them
std::string dumpCurlHeaders(const struct curl_slist* headers);


} // end namespace
