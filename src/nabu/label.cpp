//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include "label.h"

namespace nabu {

Label::Label(Database &database, const std::string &labelName, LabelType type, const Version &version) :
    mDatabase(database),
    mLabelName(labelName),
    mLabelType(type),
    mVersion(version) {
}


Label::~Label() {
}


bool Label::hasColumn(const ColumnName &column) {
    ColumnTable columns(nullptr);
    getColumns(columns);
    return columns.find(column) != columns.end();
}

}
