// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/cpu_features.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/jcc_variant.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/trace/index/plan/prefilter.h>
#include <dftracer/utils/trace/index/plan/prefilter_kernel.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <task_result.h>

#include <cstdlib>
#include <initializer_list>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::index;

using Clauses = dstd::Vector<dstd::Vector<dstd::String>>;

namespace {

plan::Prefilter of(dstd::StringView q) {
    return plan::Prefilter(
        dftu_utils_test::ok(dftracer::utils::duql::Query::from_string(q)));
}

void agree(const plan::Prefilter& p, std::initializer_list<const char*> lines,
           bool expect_any_true = true) {
    bool any_true = false;
    for (const char* l : lines) {
        CAPTURE(l);
        const bool a = p.may_match(l);
        CHECK(a == p.may_match_per_needle(l));
        any_true = any_true || a;
    }
    CHECK(any_true == expect_any_true);
}

}  // namespace

TEST_SUITE("Prefilter") {
    TEST_CASE("equality and in give value needles") {
        CHECK(of(R"(name == "read")").clauses() == Clauses{{"\"read\""}});
        CHECK(of("pid == 1234").clauses() == Clauses{{"1234"}});
        CHECK(of(R"(cat in ["POSIX", "STDIO"])").clauses() ==
              Clauses{{"\"POSIX\"", "\"STDIO\""}});
        CHECK(of(R"(args.io.op == "seek")").clauses() == Clauses{{"\"seek\""}});
    }

    TEST_CASE("and joins clauses, or distributes") {
        CHECK(of(R"(name == "read" and cat == "POSIX")").clauses() ==
              Clauses{{"\"read\""}, {"\"POSIX\""}});
        CHECK(of(R"(name == "read" or name == "write")").clauses() ==
              Clauses{{"\"read\"", "\"write\""}});
        CHECK(of(R"((name == "read" and cat == "POSIX") or pid == 1234)")
                  .clauses() ==
              Clauses{{"\"read\"", "1234"}, {"\"POSIX\"", "1234"}});
    }

    TEST_CASE("leaves that cannot require bytes add nothing") {
        for (const char* q :
             {R"(name != "read")", "dur != 100", R"(not (name == "read"))",
              R"(name ilike "%rea%")", R"(name !~ "cuda")",
              R"q(name ~ "(cuda|hip)")q", R"(name ~* "cuda")",
              R"(name like "a%b")", R"(name not in ["read"])",
              R"(fpath == "/tmp/x")", R"(name == "a\"b")",
              R"(name == "read" or dur > 5)", "tags.0 > 5",
              R"(not (dur > 5))"}) {
            CAPTURE(q);
            CHECK(of(q).empty());
        }
        // One side of an and still requires its needle.
        CHECK(of(R"(name == "read" and dur > 100)").clauses() ==
              Clauses{{"\"read\""}});
    }

    TEST_CASE("case-sensitive patterns require their literals") {
        CHECK(of(R"(name like "%rea%")").clauses() == Clauses{{"rea"}});
        CHECK(of(R"(name ~ "cuda.*Memcpy")").clauses() ==
              Clauses{{"Memcpy"}, {"cuda"}});
        CHECK(of(R"q(name ~ "^MPI_(Send|Recv)$")q").clauses() ==
              Clauses{{"MPI_"}});
        const auto p = of(R"(name ~ "cuda.*Memcpy")");
        CHECK(p.may_match(R"({"name":"cudaMemcpyAsync"})"));
        CHECK_FALSE(p.may_match(R"({"name":"cudaMalloc"})"));
    }

    TEST_CASE("lines pass on needles, whatever the spacing") {
        const auto p = of(R"(name == "read" and pid in [1234, 5678])");
        CHECK(p.may_match(R"({"name":"read","pid":1234})"));
        CHECK(p.may_match(R"({"name": "read", "pid": 5678})"));
        CHECK_FALSE(p.may_match(R"({"name":"write","pid":1234})"));
        CHECK_FALSE(p.may_match(R"({"name":"read","pid":99})"));
    }

    TEST_CASE("order leaves test the numbers written after their key") {
        const auto p = of("ts >= 100 and ts < 200 and dur > 5");
        CHECK_FALSE(p.empty());
        CHECK(p.may_match(R"({"ts":150,"dur":6})"));
        CHECK(p.may_match(R"({"ts" : 100 , "dur": 7.5})"));
        CHECK_FALSE(p.may_match(R"({"ts":200,"dur":6})"));
        CHECK_FALSE(p.may_match(R"({"ts":150,"dur":5})"));
        CHECK_FALSE(p.may_match(R"({"ts":150})"));
        // args.ts and a flat "args.ts" key both answer `ts`.
        CHECK(p.may_match(R"({"ts":0,"args":{"ts":150},"dur":9})"));
        CHECK(p.may_match(R"({"args.ts":150,"dur":9})"));
        // A key merely ending in the name is another field only when no dot
        // or quote precedes the name.
        CHECK_FALSE(p.may_match(R"({"xts":150,"dur":9})"));
        // Not a number: the evaluator fails the leaf too.
        CHECK_FALSE(p.may_match(R"({"ts":"150","dur":9})"));
        CHECK_FALSE(p.may_match(R"({"ts":[150],"dur":9})"));
        // One field reads one value, which must meet all of its bounds.
        CHECK_FALSE(p.may_match(R"({"ts":50,"args":{"ts":250},"dur":9})"));
        // Different paths read different values, though their keys match.
        const auto two = of("args.ts >= 5 and ts <= 3");
        CHECK(two.may_match(R"({"ts":1,"args":{"ts":9}})"));
    }

    TEST_CASE("numeric equality is a range with equal ends") {
        const auto zero = of("ts == 0");
        CHECK(zero.may_match(R"({"ts":0,"dur":7})"));
        CHECK(zero.may_match(R"({"ts": 0.0})"));
        CHECK_FALSE(zero.may_match(R"({"ts":1788011425034752})"));
        CHECK_FALSE(zero.may_match(R"({"ts":"0"})"));
        CHECK(of("dur == 1.5").may_match(R"({"dur":1.5})"));
        CHECK_FALSE(of("dur == 1.5").may_match(R"({"dur":2})"));
    }

    TEST_CASE("an integer needle keeps its value written with an exponent") {
        // JSON spells 100 also as 1e2, so the digits of a needle need not be
        // in the line; the value of a number with an exponent still decides.
        const char* const lines[] = {
            R"({"args":{"n":1e2}})",           R"({"args":{"n":1E2}})",
            R"({"args":{"n":1e+2}})",          R"({"args":{"n":1.00e2,"m":3}})",
            R"({"args":{"n": 0.1e3}})",        R"({"args":{"n":[7, 1e2]}})",
            R"({"pid":1, "args":{"n":-1e2}})",
        };
        const char* const others[] = {
            R"({"args":{"n":1e3}})",
            R"({"args":{"n":"1e2"}})",
            R"({"args":{"h":"a1e2"},"n":5})",
            R"({"args":{"n":2.5e1}})",
        };
        for (const char* q :
             {"args.n == 100 or pid == 99999", "args.n in [100, 99999]",
              "args.n in [100, 99999, 88888, 77777, 66666]"}) {
            CAPTURE(q);
            const auto p = of(q);
            REQUIRE_FALSE(p.clauses().empty());
            for (const char* l : lines) {
                CAPTURE(l);
                const bool neg =
                    dstd::StringView(l).find("-1e2") != dstd::StringView::npos;
                CHECK(p.may_match(l) != neg);
                CHECK(p.may_match_per_needle(l) != neg);
            }
            for (const char* l : others) {
                CAPTURE(l);
                CHECK_FALSE(p.may_match(l));
                CHECK_FALSE(p.may_match_per_needle(l));
            }
        }
        const auto neg = of("args.n in [-100, 99999]");
        CHECK(neg.may_match(R"({"pid":1, "args":{"n":-1e2}})"));
        CHECK(of("args.n == 150").may_match(R"({"args":{"n":1.5e2}})"));
        CHECK(of("args.n == 100").may_match(R"({"args":{"n":1e2}})"));
        // A value past what a double holds exactly keeps the line.
        CHECK(of("args.n in [9007199254740993, 5555]")
                  .may_match(R"({"args":{"n":9.007199254740993e15}})"));
    }

    TEST_CASE("a number equal to an integer needle keeps its line") {
        // Its digits stand whole, apart from the needle, or split by a '.'.
        struct Case {
            const char* query;
            const char* line;
            bool kept;
        };
        const Case cases[] = {
            {"args.n == 777", R"({"args":{"n":7.77e2}})", true},
            {"args.n == 777", R"({"args":{"n":77.7E1}})", true},
            {"args.n == 777", R"({"args":{"n":0.777e3}})", true},
            {"args.n == 777", R"({"args":{"n":7.7e2,"m":7.78e2}})", false},
            {"args.n == 777", R"({"args":{"n":8e2,"f":"7.77e2x"}})", false},
            {"args.n == 150", R"({"args":{"n":15e1}})", true},
            {"args.n == 150", R"({"args":{"n":1.5e2}})", true},
            {"args.n == 150", R"({"args":{"n":0.15E+3}})", true},
            {"args.n == 150", R"({"args":{"n":15e2}})", false},
            {"args.n == -777", R"({"args":{"n":-7.77e2}})", true},
            {"args.n == -777", R"({"args":{"n":-0.777e3}})", true},
            {"args.n == -777", R"({"args":{"n":7.77e2}})", false},
            {"args.n in [4096, 777]", R"({"args":{"n":4.096e3}})", true},
            {"args.n in [4096, 777]", R"({"args":{"n":4.095e3}})", false},
        };
        for (const auto& c : cases) {
            CAPTURE(c.query);
            CAPTURE(c.line);
            const auto p = of(c.query);
            REQUIRE_FALSE(p.clauses().empty());
            CHECK(p.may_match(c.line) == c.kept);
            CHECK(p.may_match_per_needle(c.line) == c.kept);
        }
    }

    TEST_CASE("an integer needle keeps a fraction that rounds to it") {
        // A double holds 99.99999999999999999 as 100, which the scan matches.
        struct Case {
            const char* query;
            const char* line;
            bool kept;
        };
        const Case cases[] = {
            {"args.n == 100", R"({"args":{"n":99.99999999999999999}})", true},
            {"args.n == 100", R"({"args":{"n":99.999999999999995}})", true},
            {"args.n == 100", R"({"args":{"n":99.5}})", false},
            {"args.n == -100", R"({"args":{"n":-99.99999999999999999}})", true},
            {"args.n == -100", R"({"args":{"n":99.99999999999999999}})", false},
            {"args.n in [100, 200]", R"({"args":{"n":199.99999999999999}})",
             true},
            {"args.n == 1000", R"({"args":{"n":9.9999999999999999e2}})", true},
            {"args.n == 1125899906842625",
             R"({"args":{"n":1125899906842624.9}})", true},
            {"args.n == 4503599627370497",
             R"({"args":{"n":4503599627370496.6}})", true},
            {"args.n == 9007199254740995",
             R"({"args":{"n":9007199254740993.5}})", true},
        };
        for (const auto& c : cases) {
            const dstd::StringView query = c.query;
            const dstd::StringView line = c.line;
            CAPTURE(query);
            CAPTURE(line);
            const auto p = of(c.query);
            CHECK(p.may_match(c.line) == c.kept);
            CHECK(p.may_match_per_needle(c.line) == c.kept);
        }
    }

    TEST_CASE("every JSON space may stand around a key's colon") {
        dstd::String many = "args.n in [";
        for (int i = 100; i <= 116; ++i) {
            if (i > 100) many += ",";
            many += dstd::to_string(i);
        }
        many += "]";
        for (const char* space : {" ", "\t", "\r", "\n", "\r\n "}) {
            const dstd::String gap(space);
            CAPTURE(gap);
            for (const char* q :
                 {many.c_str(), "args.n > 104 and args.n < 106"}) {
                const dstd::StringView query = q;
                CAPTURE(query);
                const auto p = of(q);
                CHECK(p.may_match(R"({"args":{"n":)" + gap + "105}}"));
                CHECK(p.may_match(R"({"args":{"n")" + gap + ":105}}"));
                CHECK_FALSE(p.may_match(R"({"args":{"n":)" + gap + "99}}"));
            }
        }
    }

    TEST_CASE("an escape keeps a digit pattern but not an integer needle") {
        // A string may spell digits in escapes; a number holds none.
        const auto pattern = of(R"(args.k ~ "777")");
        REQUIRE_FALSE(pattern.clauses().empty());
        CHECK(pattern.may_match(R"({"args":{"k":"777"}})"));
        const auto number = of("args.n == 777");
        CHECK_FALSE(number.may_match(R"({"args":{"k":"7","n":5}})"));
        CHECK_FALSE(number.may_match_per_needle(R"({"args":{"k":"7","n":5}})"));
    }

    TEST_CASE("numbers the prefilter cannot read exactly keep the line") {
        const auto p = of("ts < 9007199254740993");
        CHECK(p.may_match(R"({"ts":9.1e15})"));
        CHECK(p.may_match(R"({"ts":99999999999999999999})"));
        CHECK_FALSE(of("ts < 10").may_match(R"({"ts":1e2})"));
    }

    TEST_CASE("a key or a string spelled with escapes keeps the line") {
        // JSON may spell any byte of a key or a string as an escape, so
        // neither the key a range looks for nor a string needle is in the
        // bytes, though the parse reads them.
        // Each `%` of a line stands for a backslash.
        struct Case {
            const char* query;
            const char* line;
        };
        const Case cases[] = {
            {"args.a == 3", R"({"args":{"%u0061":3}})"},
            {"args.a > 2", R"({"args":{"%u0061":3,"b":1}})"},
            {"`args.a.b` > 2", R"({"args":{"a%u002eb":3}})"},
            {"args.x.a == 3", R"({"args":{"x":{"%u0061":3}}})"},
            {"args.k1 == 3", R"({"args":{"k%u0031":3}})"},
            // A key with no rare letter is searched by a pair of its bytes.
            {"args.ts > 2", R"({"args":{"t%u0073":3}})"},
            {"args.ts > 2", R"({"args":{"%u0074s":3}})"},
            {"args.io_size > 2", R"({"args":{"io_si%u007ae":3}})"},
            {R"(args.k == "abc")", R"({"args":{"k":"%u0061bc"}})"},
            {R"(args.k in ["abc", "q"])", R"({"args":{"k":"%u0061bc"}})"},
            {R"(args.k in ["abc", "q", "r", "s", "t"])",
             R"({"args":{"k":"%u0061bc"}})"},
            {R"(args.k ~ "^abc")", R"({"args":{"k":"%u0061bc"}})"},
        };
        const char* plain =
            R"({"args":{"a":1,"k1":1,"k":"z","ts":1,"io_size":1}})";
        for (const auto& c : cases) {
            dstd::String line(c.line);
            for (char& ch : line)
                if (ch == '%') ch = '\\';
            const dstd::StringView query(c.query);
            CAPTURE(query);
            CAPTURE(line);
            const auto p = of(query);
            CHECK_FALSE(p.empty());
            CHECK(p.may_match(line));
            CHECK(p.may_match_per_needle(line));
            plan::Prefilter::Gate gate(p);
            CHECK(gate.may_match(line));
            // A line with no escape is still tested.
            CHECK_FALSE(p.may_match(plain));
            CHECK_FALSE(p.may_match_per_needle(plain));
        }
    }

    TEST_CASE("a gate stops checking needles that do not select") {
        const auto p = of(R"(name == "read")");
        plan::Prefilter::Gate gate(p);
        for (std::size_t i = 0; i < plan::Prefilter::CHECK_WINDOW; ++i)
            CHECK(gate.may_match(R"({"name":"read"})"));
        CHECK(gate.may_match(R"({"name":"write"})"));

        plan::Prefilter::Gate selective(p);
        for (std::size_t i = 0; i < plan::Prefilter::CHECK_WINDOW; ++i)
            selective.may_match(R"({"name":"write"})");
        CHECK_FALSE(selective.may_match(R"({"name":"write"})"));
    }

    TEST_CASE("one scan agrees with the per-needle path") {
        const auto one = of(R"(name == "read")");
        agree(one, {R"({"name":"read"})", R"({"name":"write"})", "", "read"});
        CHECK(one.may_match(R"("read")"));
        CHECK_FALSE(one.may_match(""));

        const auto several = of(
            R"(name == "read" and cat in ["POSIX", "STDIO"] and pid == 1234)");
        agree(several, {R"({"name":"read","cat":"POSIX","pid":1234})",
                        R"({"name":"read","cat":"STDIO","pid":1234})",
                        R"({"name":"read","cat":"MPI","pid":1234})",
                        R"({"name":"read","cat":"POSIX","pid":12})", ""});
        CHECK(several.may_match(R"({"name":"read","cat":"STDIO","pid":1234})"));
        CHECK_FALSE(
            several.may_match(R"({"name":"read","cat":"MPI","pid":1234})"));

        // More needles than one pass takes: one Vectorscan scan.
        dstd::String many = "name in [";
        dstd::String last;
        for (int i = 100; i < 200; ++i) {
            if (i > 100) many += ",";
            last = "\"s" + dstd::to_string(i) + "\"";
            many += last;
        }
        const auto big = of((many + "]").c_str());
        REQUIRE(big.clauses().size() == 1);
        REQUIRE(big.clauses()[0].size() == 100);
        CHECK(big.may_match("x " + last));
        CHECK(big.may_match(R"("s100")"));
        CHECK_FALSE(big.may_match(R"(x "s99" y "s200")"));
        agree(big, {R"("s199")", R"("s100" x)", R"("s99" "s200")", ""});
    }

    TEST_CASE("a long list of integers is checked by value after its key") {
        dstd::String many = "pid in [";
        for (int i = 100; i < 200; ++i) {
            if (i > 100) many += ",";
            many += dstd::to_string(i);
        }
        const auto big = of((many + "]").c_str());
        CHECK(big.clauses().empty());
        agree(big,
              {R"({"pid":199})", R"({"pid":100,"x":1})", R"({"pid": 1.5e2})",
               R"({"pid":150.0})", R"({"pid":-150})", R"({"pid":99,"x":150})",
               R"({"pid":150})", R"({"args.pid":120})", ""});
        CHECK(big.may_match(R"({"pid":199})"));
        CHECK(big.may_match(R"({"pid": 1.5e2})"));
        CHECK(big.may_match(R"({"pid":150.0})"));
        CHECK(big.may_match(R"({"args.pid":120})"));
        CHECK(big.may_match(R"({"args":{"pid":120}})"));
        // An escape may spell the key.
        CHECK(big.may_match(R"({"pid":150})"));
        CHECK_FALSE(big.may_match(R"({"pid":99,"x":150})"));
        CHECK_FALSE(big.may_match(R"({"pid":-150})"));
        CHECK_FALSE(big.may_match(R"({"pid":150.5})"));
        CHECK_FALSE(big.may_match(R"({"tid":150})"));
        CHECK_FALSE(big.may_match(""));
        // Under an `or` no range applies, so the needles stay.
        const auto either = of((many + "] or name == \"x\"").c_str());
        REQUIRE(either.clauses().size() == 1);
        CHECK(either.may_match("150"));
        CHECK(either.may_match("1.5e2"));
        CHECK_FALSE(either.may_match("99"));
    }

    TEST_CASE("one Vectorscan scan keeps escapes and exponents") {
        // Long string lists and lists of numbers and strings take the
        // Vectorscan scan, which sees neither an escaped string nor 1e2.
        dstd::String many = "args.k in [\"abc\"";
        for (int i = 100; i < 200; ++i)
            many += ", \"s" + dstd::to_string(i) + "\"";
        many += "]";
        struct Case {
            dstd::String query;
            const char* line;
        };
        const Case cases[] = {
            {many, R"({"args":{"k":"%u0061bc"}})"},
            {many, R"({"args":{"k":"s1%u00300"}})"},
            {R"(args.k in ["abc", 1, 2, 3, 4])",
             R"({"args":{"k":"%u0061bc"}})"},
            {R"(args.k in [100, "x", "y", "z", "w"])", R"({"args":{"k":1e2}})"},
            {R"(args.k in [100, "x", "y", "z", "w"])",
             R"({"args":{"k":1.0e2}})"},
            {R"(args.k in [100, "x", "y", "z", "w"])",
             R"({"args":{"k":"%u0078"}})"},
            {R"(args.k in [100, "x"])", R"({"args":{"k":1e2}})"},
        };
        for (const auto& c : cases) {
            dstd::String line(c.line);
            for (char& ch : line)
                if (ch == '%') ch = '\\';
            CAPTURE(c.query);
            CAPTURE(line);
            const auto p = of(c.query.c_str());
            CHECK(p.may_match(line));
            CHECK(p.may_match_per_needle(line));
            plan::Prefilter::Gate gate(p);
            CHECK(gate.may_match(line));
            // A list the prefilter cannot test keeps every line.
            if (!p.empty())
                CHECK_FALSE(p.may_match(R"({"args":{"k":"zzz","n":5}})"));
        }
    }

    TEST_CASE("clauses below and above HS_MIN_ALTERNATIVES agree") {
        constexpr std::size_t MIN = plan::Prefilter::HS_MIN_ALTERNATIVES;
        for (const std::size_t k :
             {std::size_t{1}, MIN - 1, MIN, MIN + 1, 2 * MIN, std::size_t{16},
              std::size_t{17}, std::size_t{40}}) {
            dstd::String q = "name in [";
            for (std::size_t i = 0; i < k; ++i)
                q += (i ? ", \"n" : "\"n") + dstd::to_string(i) + "\"";
            const auto p = of((q + "]").c_str());
            REQUIRE(p.clauses().size() == 1);
            REQUIRE(p.clauses()[0].size() == k);
            const dstd::String last = "\"n" + dstd::to_string(k - 1) + "\"";
            CHECK(p.may_match("x " + last + " y"));
            CHECK_FALSE(p.may_match(R"({"name":"other"})"));
            agree(p, {"\"n0\"", last.c_str(), R"("n)", "", R"({"name":"zz"})"});
        }
    }

    TEST_CASE("overlapping needles and line ends") {
        const auto p = of(R"(name like "%abcde%" and cat like "%cde%")");
        REQUIRE(p.clauses().size() == 2);
        agree(p, {"abcde", "abcde cde", "cde abcde", "abcd cde", "cde",
                  "xabcde", "abcdecde", ""});
        CHECK(p.may_match("abcde"));
        CHECK_FALSE(p.may_match("abcd cde"));
        CHECK_FALSE(p.may_match("cde"));
        CHECK(p.may_match("cde abcde"));
    }

    TEST_CASE("needles at the start and end of the line, or across clauses") {
        const auto p =
            of(R"((name == "read" or pid == 1234) and cat == "POSIX")");
        CHECK(p.may_match(R"("read" "POSIX")"));
        CHECK(p.may_match(R"("POSIX" "read")"));
        CHECK(p.may_match(R"(1234 "POSIX")"));
        CHECK_FALSE(p.may_match(R"("read" "STDIO")"));
        CHECK_FALSE(p.may_match(R"("POSIX" 123)"));
        CHECK_FALSE(p.may_match(""));
        agree(p, {R"("read" "POSIX")", R"("POSIX" 1234)", "1234", "",
                  "1234POSIX"});
    }

    TEST_CASE("a needle shared by clauses and ranges still apply") {
        const auto p = of(R"(name == "read" or pid == 1234)");
        agree(p, {R"("read")", "1234", "123", ""});
        const auto r = of(R"(name == "read" and ts > 5)");
        CHECK(r.may_match(R"({"name":"read","ts":6})"));
        CHECK_FALSE(r.may_match(R"({"name":"read","ts":5})"));
        CHECK_FALSE(r.may_match(R"({"name":"write","ts":6})"));
        CHECK_FALSE(r.may_match(""));
    }

    TEST_CASE("the plain and jcc kernels give the same answers") {
        const char* queries[] = {
            R"(name == "read")",
            R"(name == "read" and cat in ["POSIX", "STDIO"] and pid == 1234)",
            R"(name in ["read", "write", "open", "close", "fsync"])",
            R"(name == "read" and ts > 5)",
            R"(ts >= 10 and ts < 20.5 and dur != 3)",
            R"(name like "%abcde%" and cat like "%cde%")",
            R"((name == "read" or pid == 1234) and cat == "POSIX")",
            R"(pid in [100, 101, 102, 103, 104, 105])"};
        const char* lines[] = {
            R"({"name":"read","cat":"POSIX","pid":1234,"ts":6,"dur":3})",
            R"({"name":"write","cat":"STDIO","pid":1234,"ts":12})",
            R"({"name":"fsync","cat":"MPI","pid":103,"ts":20.5})",
            R"({"name":"read","cat":"POSIX","pid":12,"ts":5})",
            R"({"name":"open","args":{"ts":15},"ts":"x"})",
            R"({"ts": 11.5, "dur": 4, "name":"close"})",
            R"(abcde cde)",
            R"(abcd cde)",
            R"("read" "POSIX")",
            R"(1234 "POSIX")",
            "104",
            "",
            "ts"};
        const plan::PrefilterKernel* plain = common::jcc_variant(
            common::JccKernels::Plain, plan::prefilter_kernel_builds());
        const plan::PrefilterKernel* jcc = common::jcc_variant(
            common::JccKernels::Jcc, plan::prefilter_kernel_builds());
        REQUIRE(plain != nullptr);
        if (!jcc) MESSAGE("jcc variant not built in this configuration");
        for (const char* q : queries) {
            CAPTURE(q);
            const auto p = of(q);
            for (const char* l : lines) {
                CAPTURE(l);
                const bool expect = plain->may_match_per_needle(p.parts(), l);
                CHECK(plain->may_match(p.parts(), l) == expect);
                if (!jcc) continue;
                CHECK(jcc->may_match(p.parts(), l) == expect);
                CHECK(jcc->may_match_per_needle(p.parts(), l) == expect);
            }
            if (!jcc) continue;
            plan::Prefilter::GateState a{!p.empty()};
            plan::Prefilter::GateState b{!p.empty()};
            for (std::size_t i = 0; i < 2 * plan::Prefilter::CHECK_WINDOW;
                 ++i) {
                const char* l = lines[i % (sizeof(lines) / sizeof(lines[0]))];
                CHECK(plain->gate_may_match(p.parts(), a, l) ==
                      jcc->gate_may_match(p.parts(), b, l));
            }
            CHECK(a.on == b.on);
        }
    }

    TEST_CASE("a request picks its kernel") {
        const plan::PrefilterKernel* plain = common::jcc_variant(
            common::JccKernels::Plain, plan::prefilter_kernel_builds());
        const plan::PrefilterKernel* jcc = common::jcc_variant(
            common::JccKernels::Jcc, plan::prefilter_kernel_builds());
        const plan::PrefilterKernel* on_affected = jcc ? jcc : plain;
        CHECK(&common::resolve_jcc_variant(common::JccKernels::Plain, true,
                                           plan::prefilter_kernel_builds()) ==
              plain);
        CHECK(&common::resolve_jcc_variant(common::JccKernels::Jcc, false,
                                           plan::prefilter_kernel_builds()) ==
              on_affected);
        CHECK(&common::resolve_jcc_variant(common::JccKernels::Auto, true,
                                           plan::prefilter_kernel_builds()) ==
              on_affected);
        CHECK(&common::resolve_jcc_variant(common::JccKernels::Auto, false,
                                           plan::prefilter_kernel_builds()) ==
              plain);
    }

    // A Linux x86-64 build (the wheels) must carry the padded copy; a
    // toolchain without the branch-padding flag would drop it silently.
    TEST_CASE("a Linux x86-64 build carries the jcc prefilter kernel") {
#if defined(__linux__) && defined(__x86_64__)
        CHECK(common::jcc_variant(common::JccKernels::Jcc,
                                  plan::prefilter_kernel_builds()) != nullptr);
#else
        MESSAGE("only a Linux x86-64 build must carry the jcc kernel");
#endif
    }

    // The choice is cached on first use, so each request runs in a new process.
    TEST_CASE("the request in the environment picks the kernel" *
              doctest::skip()) {
        fresh_process::announce();
        const auto request = common::Env::get("DFTRACER_UTILS_JCC_KERNELS");
        REQUIRE(request.has_value());
        const plan::PrefilterKernel* want =
            common::jcc_variant(*request == "jcc" ? common::JccKernels::Jcc
                                                  : common::JccKernels::Plain,
                                plan::prefilter_kernel_builds());
        if (!want)
            want = common::jcc_variant(common::JccKernels::Plain,
                                       plan::prefilter_kernel_builds());
        CHECK(&plan::prefilter_kernel() == want);
    }

    TEST_CASE("DFTRACER_UTILS_JCC_KERNELS picks the prefilter kernel") {
        for (const char* request : {"plain", "jcc"}) {
            CAPTURE(request);
            ::setenv("DFTRACER_UTILS_JCC_KERNELS", request, 1);
            const auto result = fresh_process::run(
                "the request in the environment picks the kernel");
            ::unsetenv("DFTRACER_UTILS_JCC_KERNELS");
            CHECK(result.ok());
        }
    }
}
