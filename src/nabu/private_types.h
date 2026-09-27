//
// private_types.h : types used in the interface to nabu, but in
//      a private way, like synchronization between database
//      instances
//
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <string>


namespace nabu
{

// types of files
// 'root' is not actually a type of file, but it is a type of garbage
// entry -- a root metadata node, as for when a tag is deleted
enum FileType { eGarbage, eData, eMetaData, eJournal, eRoot, eColumnMap };
std::string fileTypeToString(FileType type);
FileType stringToFileType(const std::string& s);


} // end namespace
