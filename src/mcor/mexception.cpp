//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include "mexception.h"
#include <errno.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>

namespace cor {
    
Exception::Exception(const char* format, ... )
{
    va_list args;
    va_start(args, format);

    // compute the required length
    int len = vsnprintf(0, 0, format, args);

    // format the string
    char buffer[len+1];
    vsnprintf(buffer, sizeof(buffer), format, args);

    mWhat = buffer;
    va_end (args);
}

Exception::Exception(const Exception& other) throw()
{
    mWhat = other.mWhat;
}

Exception::~Exception() throw()
{
}

void
Exception::setWhat(const char* format, ... )
{
    va_list args;
    va_start(args, format);

    // compute the required length
    int len = vsnprintf(0, 0, format, args);

    // format the string
    char buffer[len+1];
    vsnprintf(buffer, sizeof(buffer), format, args);

    mWhat = buffer;
    va_end (args);
}
    
ErrException::ErrException(const char* format, ... ) : Exception(), mErrno(0)
{
    va_list args;
    va_start(args, format);

    // compute the required length
    int len = vsnprintf(0, 0, format, args);

    // format the string
    char buffer[len+1];
    vsnprintf(buffer, sizeof(buffer), format, args);

    mWhat = buffer;
    mWhat += " -- ";
    mWhat += strerror(errno);
    va_end (args);
}

ErrException::ErrException(int errCode, const char* format, ... ) : Exception(), mErrno(errCode)
{
    mErrno = errCode;
    va_list args;
    va_start(args, format);

    // compute the required length
    int len = vsnprintf(0, 0, format, args);

    // format the string
    char buffer[len+1];
    vsnprintf(buffer, sizeof(buffer), format, args);

    mWhat = buffer;
    mWhat += " -- ";
    mWhat += strerror(mErrno);
    va_end (args);
}

ErrException::~ErrException() throw()
{
}
    
    
}
