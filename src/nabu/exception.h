//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <mcor/mexception.h>
#include <mcor/url.h>

namespace nabu {
  
    
/** class FatalException
 *
 */
class FatalException : public cor::Exception
{
public:
    FatalException() {}
    FatalException(const cor::Url& databaseUrl, const char* format, ... );
    virtual ~FatalException() throw();

    const cor::Url mDatabaseUrl;
};
    
    
}
