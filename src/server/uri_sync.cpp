//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//


#include <mcor/url.h>
#include <mfcgi/exception.h>
#include <mfcgi/header.h>

#include <nabu_client/database.h>

#include "uri_sync.h"


namespace nabu {


void
SyncHandler::process(fcgi::Request& request,
                        const fcgi::KeyedFieldMap& keyedFields,
                        const fcgi::ParameterMap& parameters)
{
    std::string destination;

    destination = parameters.getString("destination");
    bool init = parameters.getBool("initialize", false);

    DatabaseImpPtr database = getDatabase(keyedFields);
    DatabasePtr remote;
    cor::Url url(destination);
    if (url.getProtocol() == cor::Url::eFile)
    {
        remote.reset(new DatabaseImp(url.getResource()));
    }
    else if ((url.getProtocol() == cor::Url::eHttp) ||
             (url.getProtocol() == cor::Url::eHttps))
    {
        remote.reset(new client::Database(destination));
    }
    else
        throw fcgi::Exception(400, "Unsupported remote protocol '%s'",
                              url.getProtocolLiteral().c_str());

    // XXX not sure if this should be supported; maybe only for
    // 'file' (local) type operation?
    /*
    if (init)
        remote->CreateNew(database->getTimeScheme());
    */
    if (init)
        throw fcgi::Exception(400, "init=true is not currently supported");

    nabu::CopyStats n = database->Sync(*remote);

    Json::Value v;
    v["copied"] = (int)n.mCopied;
    v["compared"] = (int)n.mCompared;

    fcgi::Header responseHeader;
    request.reply(200, responseHeader, v);
}


} // end namespace
