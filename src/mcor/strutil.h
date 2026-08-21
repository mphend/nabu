//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <string>
#include <vector>

namespace cor {

// Trim whitespace
std::string trim(const std::string &str,
                 const std::string &whitespace = " \t\n\r");

// Reduce whitespace
//   'asfd    foo' -> 'asdf foo'
//   '   asdf   foo' -> 'asdf foo'
//   'asdf    foo' -> 'asdf----foo' (with fill character '-')
std::string reduce(const std::string &str,
                   const std::string &fill = " ",
                   const std::string &whitespace = " \t\n\r");

// Split, ignoring adjacent delimiters like foo,,bar or foo//bar.
// If maxSplits is positive, splitting is stopped after that count
// has been reached.
void split(const std::string &str,
           const std::string &delimiter,
           std::vector<std::string> &results,
           size_t maxSplits = 0);

// Join
std::string join(const std::vector<std::string> &v, char delimiter);

// Random
std::string randomString(size_t length);

// case-insensitive compare
bool iEquals(const std::string &s1, const std::string &s2);

// case-insensitive detection of pattern in source
bool iContains(const std::string &source, const std::string &pattern);

// replace all instances of a substring; returns the count of patterns
// replaced
size_t replaceSubstring(std::string &s, const std::string &pattern, const std::string &substitution);

// remove interior iff string is bookended by the given characters
// ex: Bookended(fields[i], "<>", key))
bool bookended(const std::string &s, const std::string &bookends, std::string &interior);

// convert to all upper-case
std::string toUpper(const std::string &s);

// convert to all lower-case
std::string toLower(const std::string &s);

// convert to Camel Case (technically 'start case', see
// https://en.wikipedia.org/wiki/Letter_case) using a delimiter set,
// forcing first character after a delimiter to uppercase and all other
// characters to lowercase.
//
//    "This is a BadIdea Production (TM)"
//    "This Is A Badidea Production (tm)"
//
std::string toCamel(const std::string &s, const std::string delimiter = " \t\n\r");

// if all alpha
bool isAlpha(const std::string &s);

// if all alphanumeric plus any of 'valid'
bool isAlphaNumericPlus(const std::string &s, const std::string &valid);

// convert data to hex string (no '0x' prepended)
std::string toHex(const void *data, size_t length);

// create hexadecimal dump of data, ala 'hexdump'
std::string hexDump(const void *data, size_t length);

std::string hexDump(const std::vector<unsigned char> &data);

// pad right with character
// result will be at least of size length
std::string padRight(const std::string &s, char c, size_t length);

// pad left with character
// result will be at least of size length
std::string padLeft(const std::string &s, char c, size_t length);

// returns whether string matches a '*' or '?' designated glob pattern
// e.g.
//    "I cut and paste from stack exchange"
// compared with
//    "I cut and paste from * exchange"
// returns true
bool globMatch(const std::string &s, const std::string &pattern);

// Create K, M, G, T unit string from bytes
std::string humanReadableMemory(size_t bytes);

// Create a canonical phone number from any format to:
// (XXX) XXX-XXXX
std::string phoneNumber(const std::string &in);

// Plural units : uses singular unit or non-singular unit along with conversion of
// integer to construct a grammatically correct phrase, ala:
//    1 toaster
//    2 toasters
//    1 dish
//    0 dishes
//    1 syllabus
//    2 syllabi
std::string plural(size_t count, const std::string &unitSingular, const std::string &unitPlural);

// Construct phrase with commas correct for list, e.g.,
// A, B, and C
// A and B
// A
std::string oxfordList(const std::vector<std::string> &words);

// convert vector to string
void toString(const std::vector<unsigned char> &v, std::string &s);

void toString(const std::vector<char> &v, std::string &s);

// convert string to vector
void toVector(const std::string &s, std::vector<unsigned char> &v);

void toVector(const std::string &s, std::vector<char> &v);
}
