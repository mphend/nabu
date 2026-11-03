//
// data.cpp : standalone utility to peek at the contents of a single nabu
// data (".dat") file, using only DataFile -- the file-format parser --
// not the Database/Branch/Access machinery built on top of it.
//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//

#include <iostream>

#include <CLI/CLI.hpp>

#include <json/writer.h>
#include <mcor/strutil.h>

#include <nabu/data_file.h>
#include <nabu/record.h>

using namespace nabu;

namespace {

void printHeader(const DataFile &file) {
    std::cout << "format version : " << file.formatVersion() << std::endl;
    std::cout << "        records : " << file.size() << std::endl;
    std::cout << "     time range : " << file.getTimeRange().print() << std::endl;
    std::cout << "    compression : " << file.getCompressionString() << std::endl;
    std::cout << "       raw size : " << file.getUncompressedSize() << " bytes" << std::endl;
}

} // end anonymous namespace

int main(int argc, char *argv[]) {
    CLI::App app{"data -- peek at the contents of a single nabu data (.dat) file"};
    argv = app.ensure_utf8(argv);

    // CLI11 binds '-h' to its own built-in help by default; give that up
    // in favor of '-h/--header' below, keeping '--help' as the only
    // remaining spelling for help
    app.set_help_flag("--help", "print this help message and exit");

    std::string fileName;
    app.add_option("filename", fileName, "the .dat file to read")->required();

    bool headerOnly = false;
    app.add_flag("-h,--header", headerOnly, "read and summarize only the header, not the records");

    bool binary = false;
    app.add_flag("-b,--binary", binary,
                "dump each record's payload as hex (via cor::hexDump) instead of as a string");

    CLI11_PARSE(app, argc, argv);

    try {
        DataFile file(fileName);
        if (!file.exists()) {
            std::cerr << "'" << fileName << "' does not exist" << std::endl;
            return 1;
        }

        // reading the full file already reads (and populates) the header,
        // so only make the separate header-only call when the records
        // themselves are not going to be read at all
        RecordVector records;
        if (headerOnly)
            file.readHeaderOnly();
        else
            file.read(records, eIterateForwards);

        // the header is always shown, whether or not the records below are too
        printHeader(file);

        if (headerOnly)
            return 0;

        std::cout << std::endl;
        for (size_t i = 0; i < records.size(); i++) {
            const Record &r = records[i];
            std::cout << "record " << i << " : " << r.printTime() << std::endl;

            // a record's payload may live in the searchable-JSON field
            // (mDataObject) instead of, or alongside, the raw data bytes
            // (mData) -- e.g. the stress tests' own cross-run state record
            // (see persistCrossRunState()) is JSON-only, with an empty
            // mData. Same check RecordVector::print() already uses.
            if (!r.mDataObject.isNull()) {
                Json::StyledStreamWriter writer;
                writer.write(std::cout, r.mDataObject);
            }

            if (!r.mData->empty()) {
                if (binary)
                    std::cout << cor::hexDump(*r.mData);
                else
                    std::cout << r.toString() << std::endl;
            }
        }
    } catch (const cor::Exception &err) {
        std::cerr << "Error: " << err.what() << std::endl;
        return 1;
    }

    return 0;
}
