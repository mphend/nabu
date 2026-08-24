//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <errno.h>

#include <json/reader.h>
#include <json/writer.h>
#include <mcor/binary.h>
#include <mcor/mexception.h>

#include "exception.h"
#include "stream.h"

namespace fcgi {
Stream::Stream(FCGX_Stream *stream) : mStream(stream) {
}


Stream::~Stream() {
    // Do NOT call this; causes access of memory free'd by ~Request
    //FCGX_FClose(mStream);
}


size_t Stream::read(char *buffer, size_t count) {
    size_t n = FCGX_GetStr(buffer, count, mStream);
    if (n == -1)
        throw cor::Exception("Stream::Read() %s\n", getError().c_str());
    return n;
}


void Stream::read(std::string &s) {
    char buffer[201];
    while (1) {
        size_t n = read(buffer, 200);
        buffer[n] = 0; // null terminate
        s += buffer;
        if (n != 200)
            break;
    }
}


size_t Stream::write(const char *buffer, size_t count) {
    size_t n = FCGX_PutStr(buffer, count, mStream);
    if (n == -1)
        throw cor::Exception("Stream::Write() %s\n", getError().c_str());
    if (n != count)
        throw cor::Exception("Stream::Write() -- only %ld of %ld characters written %s", n, count, getError().c_str());
    return n;
}


void Stream::read(Json::Value &root) {
    Json::Reader reader;

    std::string document;
    read(document);
    if (!reader.parse(document, root)) {
        throw fcgi::Exception(400, "bad JSON document: %s", reader.getFormattedErrorMessages().c_str());
    }
}


void Stream::write8(uint8_t v) {
    write((char *) &v, 1);
}


void Stream::write16(uint16_t v) {
    unsigned char buffer[2];
    cor::pack16(buffer, v);
    write((char *) buffer, 2);
}


void Stream::write32(uint32_t v) {
    unsigned char buffer[4];
    cor::pack32(buffer, v);
    write((char *) buffer, 4);
}


void Stream::write64(uint64_t v) {
    unsigned char buffer[8];
    cor::pack64(buffer, v);
    write((char *) buffer, 8);
}


uint8_t Stream::read8() {
    uint8_t r;
    size_t n = read((char *) &r, 1);
    if (n == -1)
        throw cor::Exception("Stream::Read8 -- %s\n", getError().c_str());
    if (n != 1)
        throw Exception(400, "Unexpected EOF");
    return r;
}


uint16_t Stream::read16() {
    unsigned char buffer[2];
    size_t n = read((char *) buffer, 2);
    if (n == -1)
        throw cor::Exception("Stream::Read16 -- %s\n", getError().c_str());
    if (n != 2)
        throw Exception(400, "Unexpected EOF");
    return cor::unpack16(buffer);
}


uint32_t Stream::read32() {
    unsigned char buffer[4];
    size_t n = read((char *) buffer, 4);
    if (n == -1)
        throw cor::Exception("Stream::Read32 -- %s\n", getError().c_str());
    if (n != 4) {
        throw Exception(400, "Unexpected EOF");
    }
    return cor::unpack32(buffer);
}


uint64_t Stream::read64() {
    unsigned char buffer[8];
    size_t n = read((char *) buffer, 8);
    if (n == -1)
        throw cor::Exception("Stream::Read64 -- %s\n", getError().c_str());
    if (n != 8)
        throw Exception(400, "Unexpected EOF");
    return cor::unpack64(buffer);
}


void Stream::assert() {
    if (checkError()) {
        cor::Exception err = cor::Exception("Stream error: %s", getError().c_str());
        FCGX_ClearError(mStream);
        throw err;
    }
}


bool Stream::checkError() {
    return FCGX_GetError(mStream) != 0;
}


std::string Stream::getError() {
    int rc = FCGX_GetError(mStream);
    if (rc == 0)
        return "no error";
    if (rc > 0) {
        cor::ErrException err("");
        return err.what();
    }
    // rc < 0)
    if (rc == FCGX_UNSUPPORTED_VERSION)
        return "unsupported version";
    else if (rc == FCGX_PROTOCOL_ERROR)
        return "protocol error";
    else if (rc == FCGX_PARAMS_ERROR)
        return "parameter error";
    else if (rc == FCGX_CALL_SEQ_ERROR)
        return "call sequence error";
    else
        return "unknown FCGX error";
}


void Stream::flush() {
    FCGX_FFlush(mStream);
}

}
