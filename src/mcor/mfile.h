//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#pragma once

#include <string>
#include <vector>

#include <fcntl.h>
#include <sys/ioctl.h>
#include <sys/uio.h>
#include <typeinfo>

#include "mexception.h"

namespace cor {

// wraps of filesystem operations that are not stateful (use a file descriptor)
namespace filesystem {

// return the home directory path, "/users/mike" or "/home/mike", etc.
std::string getHomeDirectory();

// returns if the file exists
bool exists(const std::string &file);

// returns if the file is a directory
bool isDirectory(const std::string &file);

// returns if the file is an ordinary file
bool isOridinaryFile(const std::string &file);

// create directories up to final '/', e.g.:
//  foo/bar/baz.txt  create foo and bar
//  foo/bar/baz.txt/ creates foo, bar, and baz.txt (directories)
// returns true if path exists or was created, false otherwise
// Note that if path is just a filename, this returns true
bool makePath(const std::string &path);

// parse a path with redundant slashes and '.' components into a
// clean pathname; throws if relative path '..' is encountered
std::string canonicalPath(const std::string &path, std::vector<std::string> &components);

// return that portion of 'path' that extends past 'commonRoot'
// if commonRoot is /usr/ubuntu or /usr/ubuntu/
//    returns bin/foo for /usr/ubuntu/bin/foo
//    returns bin/bar for /usr/unbutu/bin/bar/
//    return /opt/usr/ubuntu/bin for /opt/usr/ubuntu/bin
std::string relativePath(const std::string &commonRoot, const std::string &path);

// return directory potion of path; reentrant version of dirname (3)
//  foo/bar/baz.txt  returns foo/bar
//  foo/bar/baz.txt/ returns foo/bar/baz.txt
std::string dirName(const std::string &path);

// return current working directory
std::string CWD();

// do a glob (wildcard) search for files matching pattern, which should
// include the absolute path, ala:
// /home/mike/foo/*.txt
void findFilenames(const std::string &pattern, std::vector<std::string> &files);

// create a symlink at 'name' pointing to 'path'
void createSymlink(const std::string &name, const std::string &path);

// return if a broken symlink; does not check for existence or is-a-symlink-at-all
bool isBrokenSymlink(const std::string &path);

// get the target of a symlink
std::string followSymlink(const std::string &path);

// rename a file
void rename(const std::string &oldName, const std::string &newName);

// sync a named file to disk
void sync(const std::string &path);

// sync all pending filesystem changes to disk
void syncAll();

// delete the named ordinary file;
// returns true if a file was deleted, false if there was no such file
bool remove(const std::string &path);

}


/** class File : a thin wrap of the unix file.
 *
 *  Manages the data associated with opening a file, and does a lazy open.
 *
 */
class File {
public:
    // will close() on destruction
    File();

    // will not close() on destruction
    File(int fd);

    // will not close() on destruction
    File(const File &other);

    // will close() on destruction
    File(std::string name, int oflags, mode_t mode = S_IRWXU | S_IRWXG | S_IROTH);

    virtual ~File();

    // returns if this file is currently open
    virtual bool isOpen() const;

    // returns if this file actually exists
    virtual bool exists() const;

    // return directory potion of path;
    std::string dirName() const { return filesystem::dirName(getName()); }

    // open this file
    virtual void open();

    // open this file, adopting the given file descriptor
    virtual void open(int fd);

    // open this file with the given naame and flags
    virtual void open(const std::string& name, int oflags);

    // force this file closed (normally, the destructor does this)
    virtual void close();

    // reads up to count bytes into buffer, looping on EINTR, but otherwise
    // returning the number of bytes read
    virtual size_t read(char *buffer, size_t count);

    // writes up to count bytes of buffer, looping on EINTR, but otherwise
    // returning the number of bytes written
    virtual size_t write(const char *buffer, size_t count);

    // loops to read until count bytes are read or until timeoutSeconds elapses
    // in a single read call; returns number of bytes read
    // if timeoutSeconds is negative, this call will block
    virtual size_t readAll(char *buffer, size_t count, double timeoutSeconds);

    // loops to read up to 'count' characters from the entire (ordinary) file.
    // If count is zero, the entire file is read
    virtual void readAll(std::string &s, size_t count = 0);

    // loops to write the entire buffer
    virtual void writeAll(const char *buffer, size_t count);

    virtual void seek(size_t offset, int whence);

    // returns current offset
    virtual size_t where();

    // returns size of ordinary file
    virtual size_t size();

    // flush this file to disk
    virtual void sync();

    // returns number of ready file descriptors (zero on timeout)
    // if timeoutSeconds is negative, this call will block
    enum Selection { eSelectRead = 0x01, eSelectWrite = 0x02, eSelectExcept = 0x04 };

    // perform a select operation on the file
    virtual int select(double timeoutSeconds, Selection selection, double *timeLeftSeconds = NULL);

    // perform an io-control operation on the file
    template<typename T>
    int ioctl(unsigned long request, T argp);

    // return the file descriptor of this file
    virtual int getFd() const;

    // try to close, but ignore failures and set fd to zero
    virtual void forceClose() throw();

    // will throw if the File was not constructed with a name (mPath is empty), and Close()
    virtual void remove();

    // copy the ordinary file to destination
    void copyTo(const std::string &destination);

    // will throw if the File was not constructed with a name (mPath is empty), and Close()
    // renames file, and updates mPath member too
    void rename(const std::string &newName);

    const std::string &getName() const { return mPath; }

protected:
    std::string mPath;
    int mFlags;
    mode_t mMode;
    int mFd;
    bool mCloseFd;
};

// ==== template implementation
template<typename T>
int
File::ioctl(unsigned long request, T argp) {
    open();

    if (sizeof(T) > sizeof(void *))
        throw cor::Exception("%s: Can't pass arg of type '%s' of size %d through ioctl", mPath.c_str(), sizeof(T),
                             typeid(T).name());

    int rc = ::ioctl(mFd, request, argp);
    if (rc == -1)
        throw ErrException("File %s ::ioctl", mPath.c_str());

    return rc;
}
}
