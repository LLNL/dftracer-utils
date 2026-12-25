// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_TRACE_INDEX_AGG_ROWS_HELPERS_H
#define DFTRACER_UTILS_TESTS_TRACE_INDEX_AGG_ROWS_HELPERS_H
#include <dftracer/utils/dataframe/field_stat.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_partial.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_store.h>
#include <dftracer/utils/trace/index/store/layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <utility>

namespace dftracer::utils::agg_rows_helpers {

using Rows = dstd::Map<dstd::String, dstd::String>;

inline trace::index::Snapshot open_index(dstd::PathView index_path) {
    return dftu_utils_test::ok(trace::index::plan::open_snapshot(index_path));
}

inline trace::index::FileRef file_of(const trace::index::Snapshot& snapshot,
                                     dstd::PathView path) {
    auto file = snapshot.file(fileio::get_logical_path(path));
    REQUIRE(file.has_value());
    return std::move(*file);
}

// The text of each dictionary id of one file. An id it lacks gives no text.
class FileTexts {
   public:
    FileTexts(const trace::index::Snapshot& snapshot,
              const trace::index::FileRef& file) {
        dftu_utils_test::ok(trace::index::agg_file_texts(snapshot, file, ids_));
    }

    dstd::StringView operator()(std::uint32_t id) const {
        const auto at = ids_.find(id);
        return at == ids_.end() ? dstd::StringView() : at->second;
    }

   private:
    dstd::HashMap<std::uint32_t, dstd::String> ids_;
};

// Every aggregation row of `file` in the index at `index_path`, keyed by text
// in place of dictionary ids, so two indexes compare whatever ids they gave.
inline Rows agg_rows_at(dstd::PathView index_path, dstd::PathView file) {
    const auto snapshot = open_index(index_path);
    const auto stored_file = file_of(snapshot, file);
    const FileTexts text(snapshot, stored_file);
    Rows rows;
    dftu_utils_test::ok(trace::index::for_each_agg_partial(
        snapshot, stored_file,
        [&](std::uint64_t chunk, std::uint32_t cat, std::uint32_t name,
            std::uint32_t host, std::uint32_t extra,
            trace::index::schemas::dft::agg::PartialKind kind,
            dstd::Span<const std::uint8_t> bytes) {
            rows.emplace(dstd::fmt<"p {} {} {} {} {} {}">(
                             chunk, text(cat), text(name), text(host),
                             text(extra), static_cast<int>(kind)),
                         dstd::String(bytes.begin(), bytes.end()));
            return true;
        }));
    dftu_utils_test::ok(trace::index::for_each_agg_file_partial(
        snapshot, stored_file,
        [&](std::uint64_t chunk, std::uint32_t file_id,
            trace::index::schemas::dft::agg::PartialKind kind,
            dstd::Span<const std::uint8_t> bytes) {
            const dstd::StringView named =
                file_id == trace::index::store::layout::agg_kind::NO_FILE
                    ? dstd::StringView("-")
                    : text(file_id);
            rows.emplace(
                dstd::fmt<"f {} {} {}">(chunk, named, static_cast<int>(kind)),
                dstd::String(bytes.begin(), bytes.end()));
            return true;
        }));
    dftu_utils_test::ok(trace::index::for_each_agg_chunk_columns(
        snapshot, stored_file,
        [&](std::uint64_t chunk,
            const trace::index::schemas::dft::agg::ChunkColumns& block) {
            dstd::String value;
            dstd::fmt_append<"{}">(value, block.rows);
            for (const auto* locals :
                 {&block.cat, &block.name, &block.host, &block.file})
                for (const std::uint32_t local : *locals)
                    dstd::fmt_append<"{}{}">(
                        value, ' ',
                        dstd::StringView(block.texts[local].data(),
                                         block.texts[local].size()));
            for (const auto* numbers :
                 {&block.ts, &block.dur, &block.pid, &block.tid})
                for (const std::uint64_t v : *numbers)
                    dstd::fmt_append<"{}{}">(value, ' ', v);
            rows.emplace(dstd::fmt<"c {}">(chunk), value);
            return true;
        }));
    return rows;
}

// The rows of `file` in the index the build of `index_dir` wrote.
inline Rows agg_rows(dstd::PathView file, dstd::PathView index_dir) {
    return agg_rows_at(trace::internal::determine_index_path(file, index_dir),
                       file);
}

// The rows of a build whose slots went to disk against those of one that
// held them: a row of a key from more than one run differs only in the last
// bits of its moments.
inline void check_spilled_rows(const Rows& spilled, const Rows& held) {
    using trace::index::schemas::dft::agg::AggPartial;
    REQUIRE(spilled.size() == held.size());
    std::size_t merged = 0;
    for (const auto& [key, value] : held) {
        const auto at = spilled.find(key);
        REQUIRE_MESSAGE(at != spilled.end(), "only held: ", key);
        if (at->second == value) continue;
        INFO("row ", key);
        REQUIRE(key[0] != 'c');
        ++merged;
        auto bytes = [](dstd::StringView s) {
            return dstd::Span<const std::uint8_t>(
                reinterpret_cast<const std::uint8_t*>(s.data()), s.size());
        };
        auto a =
            dftu_utils_test::ok(AggPartial::deserialize(bytes(at->second)));
        auto b = dftu_utils_test::ok(AggPartial::deserialize(bytes(value)));
        auto near = [](double x, double y) {
            if (std::isnan(x) || std::isnan(y))
                return std::isnan(x) && std::isnan(y);
            return std::fabs(x - y) <=
                   1e-9 * std::max({1.0, std::fabs(x), std::fabs(y)});
        };
        for (auto [sa, sb] :
             {dstd::Pair<dataframe::FieldStat*, dataframe::FieldStat*>{
                  &a.duration, &b.duration},
              {&a.size, &b.size},
              {&a.offset, &b.offset}}) {
            CHECK(near(sa->mean(), sb->mean()));
            CHECK(near(sa->variance(false), sb->variance(false)));
            CHECK(near(sa->skewness(), sb->skewness()));
            CHECK(near(sa->kurtosis(), sb->kurtosis()));
            sa->shift = sb->shift;
            sa->cmean = sb->cmean;
            sa->cm2 = sb->cm2;
            sa->cm3 = sb->cm3;
            sa->cm4 = sb->cm4;
        }
        dstd::Vector<std::uint8_t> ea;
        dstd::Vector<std::uint8_t> eb;
        a.serialize_into(ea);
        b.serialize_into(eb);
        CHECK(ea == eb);
    }
    MESSAGE(merged, " of ", held.size(), " rows differ in their moments");
}

}  // namespace dftracer::utils::agg_rows_helpers

#endif  // DFTRACER_UTILS_TESTS_TRACE_INDEX_AGG_ROWS_HELPERS_H
