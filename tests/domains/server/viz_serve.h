// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DOMAINS_SERVER_VIZ_SERVE_H
#define DFTRACER_UTILS_TESTS_DOMAINS_SERVER_VIZ_SERVE_H

#include <dftracer/utils/coro/detail/coro.h>
#include <dftracer/utils/domains/server/http_request.h>
#include <dftracer/utils/domains/server/http_response.h>
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/domains/server/trace_api.h>
#include <dftracer/utils/domains/server/trace_index.h>
#include <dftracer/utils/domains/server/viz_api.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <simdjson.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/gzip_member_helpers.h>

namespace dftracer::utils::domains::server::viz_test {

/// An index over the trace files of `dir`, kept in `dir/idx`, ready to serve.
inline dstd::UniquePtr<TraceIndex> index_over(const dstd::Path& dir) {
    auto index = dstd::make_unique<TraceIndex>(dir, dir / "idx");
    Runtime rt(4);
    auto task = coro::with_scope(
        [&](coro::Scope&) -> coro::CoroTask<dstd::Result<void>> {
            co_return co_await index->initialize();
        });
    dftu_utils_test::ok(rt.submit(std::move(task), "setup").wait());
    rt.shutdown();
    return index;
}

/// `content` written as the one trace file of `dir`, then indexed. Discovery
/// lists .pfw.gz files only.
inline dstd::UniquePtr<TraceIndex> build_index(dstd::StringView content,
                                               const dstd::Path& dir) {
    REQUIRE(dstd::fs::create_directories(dir).has_value());
    gzip_member_helpers::write_single_member(dir / "trace.pfw.gz", content);
    return index_over(dir);
}

/// Sends a request to `router` and returns the response.
inline HttpResponse respond(Router& router, dstd::StringView target,
                            dstd::String method = "GET") {
    HttpRequest req;
    req.method = method;
    req.path = target;
    HttpResponse out;
    Runtime rt(4);
    auto task = coro::with_scope([&](coro::Scope&) -> coro::CoroTask<void> {
        out = co_await router.handle(req);
        co_return;
    });
    dftu_utils_test::ok(rt.submit(std::move(task), "request").wait());
    rt.shutdown();
    return out;
}

/// The body of a GET to `router`, which must answer 200.
inline dstd::String get_body(Router& router, dstd::StringView target) {
    HttpResponse resp = respond(router, target);
    CHECK_MESSAGE(resp.status_code == 200, target, ": ", resp.body);
    return resp.body;
}

/// One .pfw trace of `n` events over three names. The durations differ per
/// name so no two names share a total, and a dur:0 counter is sprinkled in so
/// the fold counts a zero duration.
inline dstd::String make_trace(int n) {
    const char* names[] = {"read", "write", "open"};
    const char* cats[] = {"POSIX", "STDIO", "MPI"};
    const int durs[] = {100, 250, 40};
    dstd::String s = "[\n";
    for (int i = 0; i < n; ++i) {
        int k = i % 3;
        s += "{\"id\":" + dstd::to_string(i) + ",\"name\":\"" + names[k] +
             "\",\"cat\":\"" + cats[k] +
             "\",\"pid\":" + dstd::to_string(1 + k) +
             ",\"tid\":1,\"ts\":" + dstd::to_string(1000 + i) +
             ",\"dur\":" + dstd::to_string(durs[k]) + ",\"ph\":1}\n";
        if (i % 50 == 0) {
            s += "{\"id\":" + dstd::to_string(i) +
                 ",\"name\":\"cpu\",\"cat\":\"sys\",\"pid\":9,\"tid\":1,"
                 "\"ts\":" +
                 dstd::to_string(1000 + i) + ",\"dur\":0,\"ph\":2}\n";
        }
    }
    return s;
}

struct Served {
    explicit Served(dstd::StringView name) : dir(dstd::String(name)) {}
    dftu_utils_test::ScopedTestDir dir;
    dstd::UniquePtr<TraceIndex> index;
    Router router;
};

/// A server over `content`, the one trace file of a fresh directory. The viz
/// routes are registered, the trace routes too when `with_trace_api`.
inline dstd::UniquePtr<Served> serve(dstd::StringView name,
                                     dstd::StringView content,
                                     bool with_trace_api = false) {
    auto s = dstd::make_unique<Served>(name);
    gzip_member_helpers::write_single_member(s->dir.path() / "trace.pfw.gz",
                                             content);
    s->index = index_over(s->dir.path());
    REQUIRE(s->index->file_count() == 1);
    if (with_trace_api) register_trace_api(s->router, *s->index);
    register_viz_api(s->router, *s->index);
    return s;
}

inline dstd::String get(Served& s, dstd::StringView target) {
    return get_body(s.router, target);
}

/// The groups the blocks of a density body carry, "" for none.
inline dstd::Set<dstd::String> block_groups(dstd::StringView body) {
    simdjson::dom::parser parser;
    auto root = parser.parse(simdjson::padded_string(body)).value();
    dstd::Set<dstd::String> out;
    for (auto block : root["density"].get_array()) {
        auto group = block["group"];
        out.insert(group.error() ? dstd::String()
                                 : dstd::String(group.get_string().value()));
    }
    return out;
}

}  // namespace dftracer::utils::domains::server::viz_test

#endif  // DFTRACER_UTILS_TESTS_DOMAINS_SERVER_VIZ_SERVE_H
