//
//  uri_tag.cpp
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT

#include <mfcgi/exception.h>
#include <mfcgi/header.h>

#include <nabu/label.h>

#include "uri_tag.h"

namespace nabu {

void TagGetHead::process(fcgi::Request &request,
                    const fcgi::KeyedFieldMap &keyedFields,
                    const fcgi::ParameterMap &parameters) {
    std::string tagName;
    try {
        tagName = keyedFields.at("tag_name");
    } catch (const cor::Exception &) {
        throw fcgi::Exception(400, "missing tag name");
    }

    nabu::LabelPtr tag = getDatabase(keyedFields)->getTag(tagName);
    if (!tag)
        throw fcgi::Exception(404, "no such tag '%s'", tagName.c_str());

    nabu::MetaDataTable head = tag->getHead();

    Json::Value v;
    head->toJson(v);

    fcgi::Header responseHeader;
    request.reply(200, responseHeader, v);
}


void TagPersist::process(fcgi::Request &request,
                    const fcgi::KeyedFieldMap &keyedFields,
                    const fcgi::ParameterMap &parameters) {
    std::string tagName;
    try {
        tagName = keyedFields.at("tag_name");
    } catch (const cor::Exception &) {
        throw fcgi::Exception(400, "missing tag name");
    }

    nabu::LabelPtr tag = getDatabase(keyedFields)->getTag(tagName);
    if (!tag)
        throw fcgi::Exception(404, "no such tag '%s'", tagName.c_str());
    tag->persist();

    fcgi::Header responseHeader;
    request.reply(200, responseHeader);
}


} // end namespace
