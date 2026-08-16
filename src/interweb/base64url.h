//
//  base64url.h : encode and decode a string from base64 so that things
//  like JSON can be put into URLs
//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once


#include <string>

// source: https://gist.github.com/darelf/0f96e1d313e1d0da5051e1a6eff8d329

std::string base64url_encode(const std::string& s);
std::string base64url_decode(const std::string& s);
