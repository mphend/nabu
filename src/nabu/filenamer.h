//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <string>

#include "chunk_path.h"
#include "column.h"
#include "private_types.h"
#include "table_address.h"
#include "version.h"

namespace nabu
{


/** class FileNamer : codifies the names of files
 *
 *  A resolved column's directory component on disk is its ColumnId's UUID
 *  string, not its (branch-local, renamable) ColumnName -- so a column's
 *  data never has to move when it is renamed.
 */
class FileNamer
{
public:
    FileNamer(const std::string& root);
    virtual ~FileNamer();

    // produce name of given node; if path or version are not applicable for
    // the particular file type, they are ignored.
    std::string nameOf(const TableAddress& ga, FileType type, int fileVersion = 2) const;
    std::string nameOf(const ColumnId& column,
                       const ChunkRow& timePath,
                       const Version& version,
                       FileType type,
                       int fileVersion = 2) const;

    // return the name of a random datafile in the given column; returns empty
    // string if no such file exists
    // (this is used to deduce column information if the column file is missing)
    std::string findADataFile(const ColumnId& column) const;

    // inverse of nameOf; parse filename into column, path, version, and type
    bool parse(const std::string& fileName, TableAddress& ga, FileType& type) const;

    // return name of JSON file that describes all branches and tags in the database
    std::string branchDescriptor(const Version& version) const;

    // produce the glob of the journal file for the given branch and column
    std::string journalGlob(const std::string& branchPath, const ColumnId& column) const;

    // produce the glob for all root files on the given branch
    // should return "/opt/mag_nabu/root.BRANCH_A.*.met", etc.
    std::string getBranchGlob(const std::string& branchPath) const;

    // produce the glob for all the label description files
    // should return "/opt/mag_nabu/.nabu/labels.*.json", etc.
    std::string getLabelFileGlob() const;

    // produce the glob for all column description files
    // should return "/opt/mag_nabu/.nabu/columns.*.json", etc.
    std::string getColumnInfoFileGlob() const;

    // return name of JSON file that describes all columns in the database
    std::string columnDescriptor(const Version& version) const;

    // returns true if candidate is a valid tag or branch label, or false
    // if not and provides reason in 'problem'
    static bool validateLabelName(const std::string& candidate, std::string& problem);

    // create a unique tag name that complies with label restrictions
    static std::string uniqueLabelName();

    // return the extension of the given type
    static std::string extension(FileType t);

    // inverse of Extension; return Type based on string
    static FileType typeOf(const std::string& extension);

    // return the root directory
    std::string getRoot() const;

    // returns the version expressed in the filename at path, or throws if
    // the path does not contain such a version
    static Version extractVersion(const std::string& path);


private:

    std::string mRoot;
    size_t mRootDepth; // number of directories in mRoot

};

} // end namespace
