//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include "label.h"

namespace nabu {

Label::Label(Database &database,
             const std::string &labelName,
             LabelType type,
             AccessType mode,
             const muuid::uuid &handle) :
    mDatabase(database),
    mLabelName(labelName),
    mLabelType(type),
    mMode(mode),
    mHandle(handle) {
}


Label::~Label() {
}


bool Label::hasColumn(const ColumnName &column) {
    ColumnMap columns;
    getColumns(columns);
    return columns.find(column) != columns.end();
}

}
