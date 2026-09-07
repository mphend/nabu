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

    // compute the required length (vsnprintf consumes 'args', so keep a copy
    // to format with -- reusing a spent va_list is undefined behaviour)
    va_list argsCopy;
    va_copy(argsCopy, args);
    int len = vsnprintf(0, 0, format, args);
    va_end(args);

    // format the string
    char buffer[len+1];
    vsnprintf(buffer, len+1, format, argsCopy);
    va_end(argsCopy);

    mWhat = buffer;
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

    // compute the required length (vsnprintf consumes 'args', so keep a copy
    // to format with -- reusing a spent va_list is undefined behaviour)
    va_list argsCopy;
    va_copy(argsCopy, args);
    int len = vsnprintf(0, 0, format, args);
    va_end(args);

    // format the string
    char buffer[len+1];
    vsnprintf(buffer, len+1, format, argsCopy);
    va_end(argsCopy);

    mWhat = buffer;
}
    
ErrException::ErrException(const char* format, ... ) : Exception(), mErrno(0)
{
    va_list args;
    va_start(args, format);

    // compute the required length (vsnprintf consumes 'args', so keep a copy
    // to format with -- reusing a spent va_list is undefined behaviour)
    va_list argsCopy;
    va_copy(argsCopy, args);
    int len = vsnprintf(0, 0, format, args);
    va_end(args);

    // format the string
    char buffer[len+1];
    vsnprintf(buffer, len+1, format, argsCopy);
    va_end(argsCopy);

    mWhat = buffer;
    mWhat += " -- ";
    mWhat += strerror(errno);
}

ErrException::ErrException(int errCode, const char* format, ... ) : Exception(), mErrno(errCode)
{
    mErrno = errCode;
    va_list args;
    va_start(args, format);

    // compute the required length (vsnprintf consumes 'args', so keep a copy
    // to format with -- reusing a spent va_list is undefined behaviour)
    va_list argsCopy;
    va_copy(argsCopy, args);
    int len = vsnprintf(0, 0, format, args);
    va_end(args);

    // format the string
    char buffer[len+1];
    vsnprintf(buffer, len+1, format, argsCopy);
    va_end(argsCopy);

    mWhat = buffer;
    mWhat += " -- ";
    mWhat += strerror(mErrno);
}

ErrException::~ErrException() throw()
{
}
    
    
}
