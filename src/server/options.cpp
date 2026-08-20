//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <algorithm>
#include <fstream>
#include <locale>

#include <mcor/mexception.h>

#include "options.h"



std::string
ProgOptions::NabuDirectory()
{
    return readString("NabuDirectory");
}

int
ProgOptions::WebPortNumber() const
{
    return readInt("WebPortNumber");
}

std::string
ProgOptions::Prefix() const
{
    return readString("Prefix");
}

std::string
ProgOptions::SimplifiedPrefix() const
{
    return readString("SimplifiedPrefix");
}

int
ProgOptions::CacheSizeLimit() const
{
    return readInt("CacheLimit");
}

int
ProgOptions::IOAccessTimeoutSeconds() const
{
    return readInt("IOAccessTimeoutSeconds");
}

int
ProgOptions::SelectBlockPeriodSeconds() const
{
    return readInt("SelectBlockPeriodSeconds");
}

// log level
std::string
ProgOptions::LogLevel() const
{
    return readString("LogLevel");
}

bool
ProgOptions::LogEcho() const
{
    return readBool("LogEcho");
}

void
ProgOptions::SimulationColumns(std::set<nabu::MetaKey>& columns) const
{
    columns.clear();
    if (!hasMember("SimulationColumns"))
        return;

    const Json::Value& array = getJson("SimulationColumns");
    if (!array.isArray())
        throw cor::Exception("Expected an Array for 'SimulationColumns'");

    Json::ValueConstIterator i = array.begin();
    for (; i != array.end(); i++)
    {
        columns.insert(nabu::MetaKey((*i).asString()));
    }
}

int
ProgOptions::SimulationChunk() const
{
    return readInt("SimulationChunk");
}

int
ProgOptions::SimulationBackfillSeconds() const
{
    return readInt("SimulationBackfillSeconds");
}

ProgOptions& Options()
{
    static ProgOptions p;

    return p;
}
