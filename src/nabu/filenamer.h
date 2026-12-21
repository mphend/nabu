//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <string>

#include "chunk_path.h"
#include "column_name.h"
#include "private_types.h"
#include "node_address.h"
#include "version.h"

namespace nabu
{


/** class FileNamer : codifies the names of files
 *
 *  Every data/metadata/directory file, for every column and every chain,
 *  shares one flat, content-addressed namespace directly under root --
 *  there is no per-column subdirectory, deliberately enabling
 *  cross-column/cross-label deduplication of byte-identical content (see
 *  NodeAddress::getColumn()'s comment for how a collision between
 *  different columns' otherwise-identical content is still prevented).
 *  A journal, which is not content-addressed and is explicitly out of
 *  scope for this, is the one exception: it still lives under its own
 *  per-column subdirectory, named by the column's own literal name (a
 *  column has no identity beyond its name -- see column.h -- so unlike
 *  the old ColumnId-named directory, there is no separate, rename-proof
 *  identity to prefer here).
 */
class FileNamer
{
public:
    FileNamer(const std::string& root);
    virtual ~FileNamer();

    // produce name of given node; if path or version are not applicable for
    // the particular file type, they are ignored.
    std::string nameOf(const NodeAddress& ga, FileType type, int fileVersion = 2) const;
    std::string nameOf(const ColumnName& column,
                       const ChunkRow& timePath,
                       const Version& version,
                       FileType type,
                       int fileVersion = 2) const;

    // inverse of nameOf; parse filename into column, path, version, and type
    bool parse(const std::string& fileName, NodeAddress& ga, FileType& type) const;

    // produce the glob of the journal file for the given branch and column
    std::string journalGlob(const std::string& branchPath, const ColumnName& column) const;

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

    // where garbage intents are kept (see GarbageIntent)
    std::string intentDirectory() const;
    // where files are written before being renamed into place; anything
    // in it at startup was left by a process that died
    std::string temporaryDirectory() const;
    // a new, unique name in temporaryDirectory()
    std::string temporaryName() const;

    // returns the version expressed in the filename at path, or throws if
    // the path does not contain such a version
    static Version extractVersion(const std::string& path);


private:

    std::string mRoot;
    size_t mRootDepth; // number of directories in mRoot

};

} // end namespace
