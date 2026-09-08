//
// Copyright notice:
// Free use is permitted under the guidelines and in accordance with the most current
// version of the MIT License.
// https://www.opensource.org/licenses/MIT
//
// Unit tests for cor::Url -- parsing of http/https and file URLs into
// protocol / host / port / resource, the well-formed and malformed cases,
// duplicate-slash collapsing, and the equality / concatenation operators.

#include <string>

#include <catch2/catch_test_macros.hpp>
#include <catch2/catch_tostring.hpp>

#include <mcor/url.h>
#include <mcor/mexception.h>

using cor::Url;

namespace Catch {
template <>
struct StringMaker<Url> {
    static std::string convert(const Url &u) { return u.getLiteral(); }
};
}


TEST_CASE("Url default construction is invalid", "[url]") {
    Url u;

    CHECK_FALSE(u.valid());
    CHECK(u.print() == "invalid");
    CHECK(u.getLiteral() == "invalid");

    CHECK_THROWS_AS(u.getProtocol(), cor::Exception);
    CHECK_THROWS_AS(u.getHost(), cor::Exception);
    CHECK_THROWS_AS(u.getPort(), cor::Exception);
    CHECK_THROWS_AS(u.getResource(), cor::Exception);
}


TEST_CASE("Url parses a well-formed http URL", "[url][http]") {
    Url u("http://example.com/path/to/resource");

    CHECK(u.valid());
    CHECK(u.getProtocol() == Url::eHttp);
    CHECK(u.getProtocolLiteral() == "http");
    CHECK(u.getHost() == "example.com");
    CHECK(u.getPort() == 80); // default when unspecified
    CHECK(u.getResource() == "path/to/resource");
    CHECK(u.getLiteral() == "http://example.com:80/path/to/resource");
    CHECK(u.getHostAndResource() == "http://example.com/path/to/resource");
}


TEST_CASE("Url parses http with an explicit port", "[url][http]") {
    Url u("http://example.com:8080/api/v1");

    CHECK(u.getPort() == 8080);
    CHECK(u.getHost() == "example.com");
    CHECK(u.getResource() == "api/v1");
    CHECK(u.getLiteral() == "http://example.com:8080/api/v1");
}


TEST_CASE("Url parses https", "[url][http]") {
    Url u("https://secure.example.org/x");

    CHECK(u.getProtocol() == Url::eHttps);
    CHECK(u.getProtocolLiteral() == "https");
    CHECK(u.getHost() == "secure.example.org");
}


TEST_CASE("Url accepts http host and resource variations", "[url][http]") {
    SECTION("dotted-quad host") {
        Url u("http://127.0.0.1/nabu/v1/columns");
        CHECK(u.getHost() == "127.0.0.1");
        CHECK(u.getResource() == "nabu/v1/columns");
    }
    SECTION("host may contain dots and dashes") {
        Url u("http://host.with-dash.example.com/r");
        CHECK(u.getHost() == "host.with-dash.example.com");
    }
    SECTION("a URL with no resource has an empty resource") {
        CHECK(Url("http://example.com").getResource().empty());
        CHECK(Url("http://example.com/").getResource().empty());
        CHECK(Url("http://example.com").getLiteral() == "http://example.com:80/");
    }
    SECTION("the scheme is lower-cased (case-insensitive), the host is left as-is") {
        Url u("HTTP://Example.Com/CasE");
        CHECK(u.getProtocol() == Url::eHttp);
        CHECK(u.getProtocolLiteral() == "http");
        CHECK(u.getHost() == "Example.Com");
        CHECK(u.getResource() == "CasE");
    }
    SECTION("an unrecognized but well-formed scheme parses as eUnknown") {
        Url u("ws://host/x");
        CHECK(u.valid());
        CHECK(u.getProtocol() == Url::eUnknown);
        CHECK(u.getProtocolLiteral() == "ws");
    }
}


TEST_CASE("Url parses file URLs", "[url][file]") {
    SECTION("relative file path -- no host, path is the resource") {
        Url u("file://relative/path/db");
        CHECK(u.valid());
        CHECK(u.getProtocol() == Url::eFile);
        CHECK(u.getProtocolLiteral() == "file");
        CHECK(u.getHost().empty());
        CHECK(u.getResource() == "relative/path/db");
    }
    SECTION("bare filename") {
        Url u("file://data.db");
        CHECK(u.getProtocol() == Url::eFile);
        CHECK(u.getResource() == "data.db");
    }
    SECTION("absolute file path keeps its leading slash") {
        Url u("file:///etc/hosts");
        CHECK(u.getProtocol() == Url::eFile);
        CHECK(u.getHost().empty());
        CHECK(u.getResource() == "/etc/hosts");
    }
    SECTION("file URLs carry no host or port") {
        Url u("file:///var/lib/nabu/db");
        CHECK(u.getHost().empty());
        CHECK(u.getPort() == 0);
    }
}


TEST_CASE("Url rejects malformed strings", "[url][invalid]") {
    SECTION("missing the // separator") {
        CHECK_THROWS_AS(Url("not-a-url"), cor::Exception);
        CHECK_THROWS_AS(Url("http:/only-one-slash/x"), cor::Exception);
        CHECK_THROWS_AS(Url("/etc/hosts"), cor::Exception);
    }
    SECTION("malformed scheme") {
        CHECK_THROWS_AS(Url("http//missing-colon/x"), cor::Exception); // no ':' before //
        CHECK_THROWS_AS(Url("1http://numeric-start/x"), cor::Exception);
        CHECK_THROWS_AS(Url("ht tp://space-in-scheme/x"), cor::Exception);
        CHECK_THROWS_AS(Url("ht+tp://punct-in-scheme/x"), cor::Exception);
        CHECK_THROWS_AS(Url("://empty-scheme/x"), cor::Exception);
        CHECK_THROWS_AS(Url("://empty-scheme:80/x"), cor::Exception);
    }
    SECTION("malformed http host") {
        CHECK_THROWS_AS(Url("http://exa mple.com/x"), cor::Exception);   // space
        CHECK_THROWS_AS(Url("http://exam_ple.com/x"), cor::Exception);   // underscore
        CHECK_THROWS_AS(Url("http://.leading-dot.com/x"), cor::Exception);
        CHECK_THROWS_AS(Url("http://trailing-dot./x"), cor::Exception);
        CHECK_THROWS_AS(Url("http://-leading-dash/x"), cor::Exception);
    }
    SECTION("bad port") {
        CHECK_THROWS_AS(Url("http://example.com:notaport/x"), cor::Exception);
        CHECK_THROWS_AS(Url("http://example.com:/x"), cor::Exception);              // empty
        CHECK_THROWS_AS(Url("http://example.com:99999999999999999999/x"), cor::Exception); // overflow
        CHECK_THROWS_AS(Url("http://example.com:80x/x"), cor::Exception);           // trailing garbage
        CHECK_THROWS_AS(Url("http://example.com:8080abc/x"), cor::Exception);
    }
}


TEST_CASE("Url collapses duplicate slashes in the path", "[url]") {
    SECTION("runs of slashes in an http path become single separators") {
        CHECK(Url("http://example.com//a///b//c").getResource() == "a/b/c");
        CHECK(Url("http://example.com////deep").getResource() == "deep");
        CHECK(Url("http://example.com//").getResource().empty());
    }
    SECTION("collapsing happens after the host:port, not before it") {
        Url u("http://example.com:8080//x//y");
        CHECK(u.getHost() == "example.com");
        CHECK(u.getPort() == 8080);
        CHECK(u.getResource() == "x/y");
    }
    SECTION("file paths collapse interior runs but keep a leading slash") {
        CHECK(Url("file://x//y///z").getResource() == "x/y/z");
        CHECK(Url("file:///a//b//c").getResource() == "/a/b/c");
    }
    SECTION("a path with duplicate slashes is equivalent to its collapsed form") {
        CHECK(Url("http://a.example.com/x//y///z") == Url("http://a.example.com/x/y/z"));
    }
    SECTION("the reconstituted http URL has no doubled slashes in the path") {
        std::string lit = Url("http://a.example.com//x//y").getLiteral();
        CHECK(lit == "http://a.example.com:80/x/y");
        CHECK(lit.find("//", std::string("http://").size()) == std::string::npos);
    }
}


TEST_CASE("Url equality and concatenation operators", "[url]") {
    Url a("http://host.example.com/base");

    SECTION("== / != compare protocol, host, port and resource") {
        CHECK(a == Url("http://host.example.com/base"));
        CHECK(a == Url("http://host.example.com:80/base")); // explicit default port
        CHECK(a != Url("https://host.example.com/base"));   // protocol differs
        CHECK(a != Url("http://host.example.com:81/base")); // port differs
        CHECK(a != Url("http://other.example.com/base"));   // host differs
        CHECK(a != Url("http://host.example.com/other"));   // resource differs
    }
    SECTION("operator+ appends to the resource without mutating the original") {
        Url b = a + "/more";
        CHECK(b.getResource() == "base/more");
        CHECK(a.getResource() == "base");
    }
    SECTION("operator+= appends to the resource in place") {
        Url c("http://host.example.com/base");
        c += "/leaf";
        CHECK(c.getResource() == "base/leaf");
    }
}


TEST_CASE("Url::protocolLiteral decodes the protocol enum", "[url]") {
    CHECK(Url::protocolLiteral(Url::eFile) == "file");
    CHECK(Url::protocolLiteral(Url::eHttp) == "http");
    CHECK(Url::protocolLiteral(Url::eHttps) == "https");
    CHECK(Url::protocolLiteral(Url::eFtp) == "ftp");
    CHECK(Url::protocolLiteral(Url::eS3) == "s3");
    CHECK(Url::protocolLiteral(Url::eUnknown) == "unknown");
}
