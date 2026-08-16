//
//  uri_tag.cpp
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT

#include <mfcgi/exception.h>
#include <mfcgi/header.h>

#include <nabu/tag.h>

#include "uri_tag.h"


namespace nabu {

void
TagGetHead::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    std::string tagName;
    try {
        tagName = keyedFields.at("tag_name");
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(400, "missing tag name");
    }

    nabu::TagPtr tag = GetDatabase(keyedFields)->GetTag(tagName);
    if (!tag)
        throw fcgi::Exception(404, "no such tag '%s'", tagName.c_str());

    nabu::MetaDataTable head = tag->GetHead();

    Json::Value v;
    head->ToJson(v);

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader, v);
}


void
TagPersist::Process(fcgi::Request& request,
                 const fcgi::KeyedFieldMap& keyedFields,
                 const fcgi::ParameterMap& parameters)
{
    std::string tagName;
    try {
        tagName = keyedFields.at("tag_name");
    } catch (const cor::Exception&)
    {
        throw fcgi::Exception(400, "missing tag name");
    }

    nabu::TagPtr tag = GetDatabase(keyedFields)->GetTag(tagName);
    if (!tag)
        throw fcgi::Exception(404, "no such tag '%s'", tagName.c_str());
    tag->Persist();

    fcgi::Header responseHeader;
    request.Reply(200, responseHeader);
}

} // end namespace
