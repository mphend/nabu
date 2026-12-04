//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
#include <algorithm>
#include <errno.h>
#include <ftw.h>

#include "database.h"
#include "label.h"
#include "leak_detector.h"

#define DEBUG 0
#define DEBUG_LOCAL(fmt, ...) \
            do { if (DEBUG) fprintf(stderr, fmt, __VA_ARGS__); } while (0)

namespace nabu {

std::string mainBranchName() {
    return "main";
}


Database::Database(const cor::Url &url) : mUrl(url) {
    LeakDetector::get().increment("Database");
}


Database::~Database() {
    LeakDetector::get().decrement("Database");
}


std::string Database::getLiteral() const {
    return getUrl().getLiteral();
}


bool Database::deleteTag(std::shared_ptr<Label> tag, int timeout) {
    return deleteTag(tag->getLiteral(), timeout);
}


CopyStats Database::trimTags(Database &source) {
    // contents can change after call and before Trim, but this does not matter
    std::set<std::string> tags;
    source.getTags(tags);

    return trimTags(tags);
}


bool Database::deleteBranch(std::shared_ptr<Label> branch, int timeout) {
    return deleteBranch(branch->getLiteral(), timeout);
}


CopyStats Database::trimBranches(Database &source) {
    // contents can change after call and before Trim, but this does not matter
    std::set<std::string> branches;
    source.getBranches(branches);

    return trimBranches(branches);
}


void Database::printLabels(std::ostream &os) {
    const size_t tabSpaces = 0;
    std::string sindent(tabSpaces, ' ');

    std::set<std::string> tags;
    std::set<std::string> branches;

    getTags(tags);
    getBranches(branches);

    if (!tags.empty())
        os << sindent << "tags:" << std::endl;
    {
        std::string sindent(tabSpaces + 4, ' ');
        std::set<std::string>::const_iterator i = tags.begin();
        for (; i != tags.end(); i++) {
            LabelPtr t = getTag(*i);
            if (t)
                os << sindent << t->getLiteral() << " = " << t->getVersion() << std::endl;
        }
    }

    if (!branches.empty())
        os << sindent << "branches:" << std::endl;
    {
        std::string sindent(tabSpaces + 4, ' ');
        std::set<std::string>::const_iterator i = branches.begin();
        for (; i != branches.end(); i++) {
            auto [isNew, b] = getBranch(*i);
            os << sindent << b->getLiteral() << std::endl;
        }
    }
}


void Database::copyFileTo(Database &destination,
                     const NodeAddress &tableAddress,
                     FileType fileType) const {
    DEBUG_LOCAL("Database::CopyFileTo : to %s from %s (%s)\n",
                destination.getUrl().getLiteral().c_str(),
                tableAddress.getLiteral().c_str(),
                fileTypeToString(fileType).c_str());
    std::vector<unsigned char> buffer;
    readFile(buffer, tableAddress, fileType);
    destination.writeFile(buffer, tableAddress, fileType);
}


void Database::copyFileFrom(const Database &source,
                       const NodeAddress &tableAddress,
                       FileType fileType) {
    DEBUG_LOCAL("Database::CopyFileFrom : from %s to %s (%s)\n",
                source.getUrl().getLiteral().c_str(),
                tableAddress.getLiteral().c_str(),
                fileTypeToString(fileType).c_str());
    std::vector<unsigned char> buffer;
    source.readFile(buffer, tableAddress, fileType);
    writeFile(buffer, tableAddress, fileType);
}


CopyStats Database::trimLabels(Database &source) {
    DEBUG_LOCAL("Database::TrimLabels : this = %s, source = %s\n",
                getDescriptiveLiteral().c_str(),
                source.getDescriptiveLiteral().c_str());
    return trimLabels(source);
}
} //  end namespace
