//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <errno.h>
#include <fcntl.h>
#include <glob.h>
#include <stdio.h>
#include <linux/limits.h>
#include <sys/select.h>
#include <sys/stat.h>
#include <unistd.h>
#include <pwd.h>

#include "mfile.h"
#include "strutil.h"

namespace cor {
namespace filesystem {
std::string getHomeDirectory() {
    uid_t uid = getuid(); // get the current user's real UID
    struct passwd *pwd = getpwuid(uid);

    if (pwd == NULL)
        throw cor::ErrException("Error in getHomeDirectory()");

    // SANITY
    if (pwd->pw_dir == NULL)
        throw cor::Exception("GetHomeDirectory() -- empty directory name returned");

    return pwd->pw_dir;
}


bool exists(const std::string &file) {
    return (access(file.c_str(), F_OK) == 0);
}


bool isDirectory(const std::string &file) {
    struct stat path_stat;
    int rc = stat(file.c_str(), &path_stat);
    if (rc != 0) {
        if ((errno == ENOENT) || (errno == ENOTDIR))
            return false;
        throw cor::ErrException("IsDirectory '%s'", file.c_str());
    }
    return S_ISDIR(path_stat.st_mode);
}


bool isOrdinaryFile(const std::string &file) {
    struct stat path_stat;
    int rc = stat(file.c_str(), &path_stat);
    if (rc != 0) {
        if ((errno == ENOENT) || (errno == ENOTDIR))
            return false;
        throw cor::ErrException("IsFile '%s'", file.c_str());
    }
    return S_ISREG(path_stat.st_mode);
}


// source: https://stackoverflow.com/questions/675039/how-can-i-create-directory-tree-in-c-linux
bool isDirExist(const std::string &path) {
    struct stat info;
    if (stat(path.c_str(), &info) != 0) {
        return false;
    }
    return (info.st_mode & S_IFDIR) != 0;
}


bool
makePathDirectoriesOnly(const std::string &path) {
    mode_t mode = 0755;
    int ret = mkdir(path.c_str(), mode);

    if (ret == 0)
        return true;

    switch (errno) {
        case ENOENT:
            // parent didn't exist, try to create it
        {
            int pos = path.find_last_of('/');
            if (pos == std::string::npos)
                return false;
            if (!makePath(path.substr(0, pos)))
                return false;
        }
            // now, try to create again
            return 0 == mkdir(path.c_str(), mode);

        case EEXIST:
            // done!
            return isDirExist(path);

        default:
            return false;
    }
}


bool makePath(const std::string &path) {
    return makePathDirectoriesOnly(dirName(path));
}


std::string canonicalPath(const std::string &path, std::vector<std::string> &components) {
    std::vector<std::string> v;
    cor::split(path, "/", v);
    bool absolutePath = !path.empty() && (path[0] == '/');

    std::string r;

    for (size_t i = 0; i < v.size(); i++) {
        if (!v[i].empty()) {
            if (v[i] != ".") {
                components.push_back(v[i]);
                if (i != 0 || absolutePath)
                    r.append("/");
                r.append(v[i]);
            }
            if (v[i] == "..") {
                throw cor::Exception("Relative path in '%s'", path.c_str());
            }
        }
    }

    return r;
}


std::string relativePath(const std::string &commonRoot, const std::string &path) {
    std::vector<std::string> commonV;
    canonicalPath(commonRoot, commonV);

    std::vector<std::string> pathV;
    canonicalPath(path, pathV);

    if (pathV.size() < commonV.size())
        return path;

    size_t i = 0;
    for (; i < commonV.size(); i++) {
        if (pathV[i] != commonV[i])
            break;
    }

    std::string r;
    for (; i < pathV.size(); i++) {
        r += pathV[i];
        if (i != pathV.size() - 1)
            r += "/";
    }

    return r;
}


std::string dirName(const std::string &path) {
    if (path.empty())
        return ".";

    // trim everything past the final '/'
    std::string::size_type slash = path.find_last_of('/');
    if (slash == std::string::npos)
        return ".";

    std::string s = path.substr(0, slash);
    std::vector<std::string> v;
    return canonicalPath(s, v);
}


std::string CWD() {
    char cwd[PATH_MAX];
    if (getcwd(cwd, sizeof(cwd)) == NULL)
        throw cor::ErrException("File::CWD");
    return cwd;
}


void findFilenames(const std::string &pattern, std::vector<std::string> &files) {
    glob_t globbuf;

    int rc = glob(pattern.c_str(), 0, NULL, &globbuf);

    if (rc == 0) // found something
    {
        for (size_t i = 0; i < globbuf.gl_pathc; i++) {
            files.push_back(globbuf.gl_pathv[i]);
        }
        globfree(&globbuf);
    } else if (rc == GLOB_NOMATCH) {
    } else if (rc == GLOB_ABORTED) {
        throw cor::Exception("Could not read files for '%s'", pattern.c_str());
    } else if (rc == GLOB_NOSPACE) {
        throw cor::Exception("Out of memory reading files for '%s'", pattern.c_str());
    }
}


void
createSymlink(const std::string &name, const std::string &path) {
    // arg 1 is target, arg 2 is linkpath
    // "symlink() creates a symbolic link named linkpath which contains the string target" -- man page
    makePath(name);
    int rc = symlink(path.c_str(), name.c_str());
    if (rc != 0)
        throw cor::ErrException("Could not create symlink '%s' to '%s'", name.c_str(), path.c_str());
}


bool
isBrokenSymlink(const std::string &path) {
    struct stat st;
    if (stat(path.c_str(), &st) != 0) // failed
    {
        return (errno == ENOENT);
    }
    return false;
}


std::string
followSymlink(const std::string &path) {
    char buffer[PATH_MAX + 1];
    size_t n;
    // readlink does not null-terminate!
    if ((n = readlink(path.c_str(), buffer, PATH_MAX)) == -1)
        throw cor::ErrException("Could not read symlink target '%s'", path.c_str());
    buffer[n] = 0;
    return buffer;
}


void
rename(const std::string &oldName, const std::string &newName) {
    int rc = ::rename(oldName.c_str(), newName.c_str());
    if (rc != 0)
        throw cor::ErrException("Could not rename '%s' to '%s'", oldName.c_str(), newName.c_str());
}


void sync(const std::string &path) {
    File f(path, O_RDONLY);
    f.sync();
}


void syncAll() {
    ::sync();
}


bool remove(const std::string &path) {
    int rc = unlink(path.c_str());
    if (rc == -1) {
        if (errno == ENOENT)
            return false;
        throw ErrException("File %s ::Delete", path.c_str());
    }
    return true;
}
}


File::File() : mFd(0), mFlags(0), mCloseFd(true) {
}


File::File(int fd) : mFd(fd), mFlags(0), mCloseFd(false) {
}


File::File(const File &other) : mPath(other.mPath),
                                mFlags(other.mFlags),
                                mFd(other.mFd),
                                mMode(other.mMode),
                                mCloseFd(false) {
}


File::File(std::string path, int oflags, mode_t mode) : mPath(path),
                                                        mFlags(oflags), mMode(mode),
                                                        mFd(0),
                                                        mCloseFd(true) {
}


File::~File() {
    close();
}


bool File::isOpen() const {
    return mFd != 0;
}


bool File::exists() const {
    if (isOpen())
        return true;

    return (access(mPath.c_str(), F_OK) == 0);
}


void File::open() {
    if (isOpen())
        return;

    int fd;
    if (mMode != 0)
        fd = ::open(mPath.c_str(), mFlags, mMode);
    else
        fd = ::open(mPath.c_str(), mFlags);

    if (fd == -1) {
        throw ErrException("File %s ::Open", mPath.c_str());
    }
    mFd = fd;
}


void File::open(int fd) {
    close();
    mFd = fd;
}


void File::open(const std::string &path, int oflags) {
    close();

    mPath = path;
    mFlags = oflags;

    open();
}


void File::close() {
    if (!isOpen())
        return;

    if (!mCloseFd)
        return;

    int rc = ::close(mFd);
    if (rc == -1) {
        throw ErrException("File %s ::Close", mPath.c_str());
    }

    mFd = 0;
}


size_t File::read(char *buffer, size_t count) {
    open();
    ssize_t rc;

    while (true) {
        rc = ::read(mFd, buffer, count);
        if (rc == -1) {
            if (errno == EINTR)
                continue;
            throw ErrException("File %s ::Read", mPath.c_str());
        }
        break;
    }

    return rc;
}


size_t File::write(const char *buffer, size_t count) {
    open();
    ssize_t rc;

    while (true) {
        rc = ::write(mFd, buffer, count);
        if (rc == -1) {
            if (errno == EINTR) {
                printf("EINTR!\n");
                continue;
            }
            throw ErrException("File %s ::Write", mPath.c_str());
        }
        break;
    }

    return rc;
}


size_t File::readAll(char *buffer, size_t count, double timeoutSeconds) {
    open();

    char *p = buffer;
    size_t nRead = 0;
    while (nRead < count) {
        if (select(timeoutSeconds, eSelectRead) == 0) {
            return nRead;
        }
        size_t n = read(p, count - nRead);
        if (n == 0) // EOF
        {
            return nRead;
        }
        p += n;
        nRead += n;
    }
    return nRead; // unreachable?
}


void File::readAll(std::string &s, size_t count) {
    open();

    size_t sz = size();
    // if count was specified, use it unless it would be larger than the size of
    // the file
    if (count != 0) {
        if (count < sz)
            sz = count;
    }
    s.resize(sz);

    size_t nRead = 0;
    while (nRead < sz) {
        size_t n = read(&(s[0]) + nRead, sz - nRead);
        if (n == 0) // EOF
            return;
        nRead += n;
    }
}


void File::writeAll(const char *buffer, size_t count) {
    open();

    const char *p = buffer;
    size_t written = 0;
    while (written < count) {
        size_t n = write(p, count - written);
        p += n;
        written += n;
    }
}


void File::seek(size_t offset, int whence) {
    open();

    ssize_t rc = lseek(mFd, offset, whence);
    if (rc == -1)
        throw ErrException("File %s ::Seek", mPath.c_str());
}


size_t File::where() {
    open();

    ssize_t rc = lseek(mFd, 0, SEEK_CUR);
    if (rc == -1)
        throw ErrException("File %s ::Where", mPath.c_str());
    return rc;
}


size_t File::size() {
    open();

    off_t here = lseek(mFd, 0, SEEK_CUR);
    if (here == -1)
        throw ErrException("File %s ::Size", mPath.c_str());
    off_t end = lseek(mFd, 0, SEEK_END);
    if (end == -1)
        throw ErrException("File %s ::Size", mPath.c_str());
    off_t rc = lseek(mFd, here, SEEK_SET);
    if (rc == -1)
        throw ErrException("File %s ::Size", mPath.c_str());

    return end;
}


void File::sync() {
    open();

    int rc = fsync(mFd);
    if (rc == -1)
        throw ErrException("File %s ::Sync", mPath.c_str());
}


int File::select(double timeoutIn, Selection selection, double *timeLeft) {
    open();

    struct timeval timeout;
    if (timeoutIn >= 0) {
        timeout.tv_sec = (int) timeoutIn;
        timeout.tv_usec = (timeoutIn - timeout.tv_sec) * 1e6;
    }

    fd_set rfds;
    fd_set wfds;
    fd_set efds;
    FD_ZERO(&rfds);
    FD_ZERO(&wfds);
    FD_ZERO(&efds);
    FD_SET(mFd, &rfds);
    FD_SET(mFd, &wfds);
    FD_SET(mFd, &efds);
    fd_set *rptr = (selection & eSelectRead) ? &rfds : NULL;
    fd_set *wptr = (selection & eSelectWrite) ? &wfds : NULL;
    fd_set *eptr = (selection & eSelectExcept) ? &efds : NULL;

    // a NULL timeout pointer makes select() block
    struct timeval *toa = &timeout;
    if (timeoutIn < 0)
        toa = NULL;

    int rc = ::select(mFd + 1, rptr, wptr, eptr, toa);

    if (rc == -1)
        throw ErrException("File %s ::Select", mPath.c_str());

    if (timeLeft != NULL) {
        // timeout now contains the amount of time that remains
        *timeLeft = timeout.tv_usec / 1e6;
        *timeLeft += timeout.tv_sec;
    }
    return rc;
}


int
File::getFd() const {
    return mFd;
}


void
File::forceClose() throw() {
    try {
        close();
    } catch (...) {
    }
    mFd = 0;
}


void File::remove() {
    if (mPath.empty())
        throw cor::Exception("File::Delete() -- file has no name");

    close();
    filesystem::remove(mPath);
}


void File::copyTo(const std::string &destination) {
    // get the mode of this file to use on destination
    struct stat path_stat;
    int rc = stat(mPath.c_str(), &path_stat);
    if (rc != 0) {
        throw cor::ErrException("CopyTo source file '%s' :", mPath.c_str(), destination.c_str());
    }

    filesystem::makePath(destination);
    cor::File other(destination, O_CREAT | O_RDWR | O_TRUNC, path_stat.st_mode);

    const size_t bufSize = 10000;
    char buffer[bufSize];
    size_t n;

    do {
        n = read(buffer, bufSize);
        if (n == 0)
            break;
        size_t m = other.write(buffer, n);
        if (m != n)
            throw cor::ErrException("Could not write to '%s':", destination.c_str());
    } while (true);
}


void File::rename(const std::string &newName) {
    if (mPath.empty())
        throw cor::Exception("File::Rename() -- file has no name (new name is %s", newName.c_str());

    int rc = ::rename(mPath.c_str(), newName.c_str());
    if (rc == -1)
        throw ErrException("File %s ::Rename", mPath.c_str());
    mPath = newName;
}
}
