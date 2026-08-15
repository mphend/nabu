//
//  base64url.h
//
//
//

#ifndef __interweb_base64url
#define __interweb_base64url

#include <string>

// source: https://gist.github.com/darelf/0f96e1d313e1d0da5051e1a6eff8d329

std::string base64url_encode(const std::string& s);
std::string base64url_decode(const std::string& s);

#endif