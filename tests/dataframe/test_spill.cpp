// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/heap_room.h>
#include <dataframe/peak_sampler.h>
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/agg_spill.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/scope_exit.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/settings.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <few_files.h>
#include <memory/fresh_process.h>
#include <scoped_env.h>
#include <small_files.h>
#include <sys/stat.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <thread>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {
dstd::Optional<Morsel> run(dftracer::utils::coro::CoroTask<MorselResult> t) {
    return dftu_utils_test::ok(
        dftracer::utils::default_runtime().submit(std::move(t)).get());
}

dstd::SharedPtr<spill::Dir> make_dir() {
    return dftu_utils_test::ok(spill::Dir::create());
}

// Reads `plan` two rows at a time. The count of its rows, or -1 when a value of
// the first column is not the number of its row.
coro::CoroTask<std::int64_t> count_ordered_rows(LazyFrame plan) {
    auto stream = plan.stream(2);
    std::int64_t rows = 0;
    for (;;) {
        auto part = co_await stream.next();
        if (!part) break;
        const DataFrame df = dftu_utils_test::ok(std::move(*part));
        const Series column = df.columns[0].materialize();
        for (std::int64_t i = 0; i < column.length(); ++i)
            if (column.data<std::int64_t>()[i] != rows++) co_return -1;
    }
    co_return rows;
}

// count_ordered_rows of `plan` while `others` more reads of it have each given
// one part.
coro::CoroTask<std::int64_t> count_beside_others(LazyFrame plan, int others) {
    dstd::Vector<coro::AsyncGenerator<dstd::Result<DataFrame>>> open;
    for (int i = 0; i < others; ++i) {
        open.push_back(plan.stream(2));
        const auto part = co_await open.back().next();
        REQUIRE(part);
        REQUIRE(*part);
    }
    co_return co_await count_ordered_rows(plan);
}

std::int64_t wait_count(coro::CoroTask<std::int64_t> count) {
    return dftu_utils_test::ok(
        default_runtime().submit(std::move(count)).get());
}

// The rows of one run of sort_of_runs.
constexpr std::int64_t RUN_ROWS = 1024;
// A run holds a small morsel for every two rows, as the rows are read, so it
// takes at most 40 bytes a row, and more than 30.
constexpr std::int64_t MOST_RUN_BYTES = 40 * RUN_ROWS;

// A sort that spills `runs` runs and whose budget holds a morsel of each when
// it is read two rows at a time.
LazyFrame sort_of_runs(std::int64_t runs) {
    constexpr std::size_t RUN_BYTES = RUN_ROWS * sizeof(std::int64_t);
    dstd::Vector<std::int64_t> values(
        static_cast<std::size_t>(runs * RUN_ROWS));
    for (std::size_t i = 0; i < values.size(); ++i)
        values[i] = static_cast<std::int64_t>(i * 7919 % values.size());
    DataFrame df;
    df.columns.push_back(Series::flat_i64(
        values.data(), static_cast<std::int64_t>(values.size())));
    const dstd::String names[] = {"ts"};
    df.names = dstd::make_shared_strings(names);
    return df.lazy().sort_by("ts").memory_budget(4 * RUN_BYTES);
}

spill::Writer open_writer(dstd::CStringView path) {
    return dftu_utils_test::ok(spill::Writer::open(path));
}

// The run at `path` as if every byte in it now were what the writer wrote.
common::RunFile as_written(const dstd::Path& path) {
    return {path, dftu_utils_test::ok(dstd::fs::file_size(path))};
}

dstd::UniquePtr<spill::Reader> open_reader(const dstd::Path& path) {
    return dftu_utils_test::ok(spill::Reader::open(as_written(path)));
}

// `cols` as `count` morsels of `rows` rows in run file `run` of a fresh spill
// directory, whose lifetime the caller keeps through the returned owner.
dstd::SharedPtr<spill::Dir> write_morsels(std::int64_t rows,
                                          dstd::Span<const Series> cols,
                                          std::int64_t count, int run = 0) {
    auto dir = make_dir();
    const dstd::Path path = dir->run_path(run);
    auto w = open_writer(path);
    for (std::int64_t i = 0; i < count; ++i)
        dftu_utils_test::ok(w.write(cols, rows));
    dftu_utils_test::ok(w.close());
    return dir;
}

// The rows of `run`.
dstd::Result<std::int64_t> drain_run(const common::RunFile& run) {
    auto reader = spill::Reader::open(run);
    if (!reader) return reader.error();
    for (std::int64_t rows = 0;;) {
        auto next =
            dftracer::utils::default_runtime().submit((*reader)->next(0)).get();
        if (!next) return next.error();
        if (!*next) return rows;
        rows += (**next).rows;
    }
}
}  // namespace

TEST_SUITE("spill") {
    TEST_CASE("partitions keep no buffer of a large morsel") {
        constexpr std::int64_t ROWS = 1 << 19;
        constexpr std::size_t PARTS = 16;
        const dstd::Vector<std::int64_t> ones(static_cast<std::size_t>(ROWS),
                                              1);
        dstd::Vector<Series> cols;
        cols.push_back(Series::flat_i64(ones.data(), ROWS));
        const dstd::SharedPtr<spill::Dir> dir = make_dir();
        auto parts =
            dftu_utils_test::ok(spill::HashPartitions::make(*dir, PARTS));
        const std::size_t before = dftu_utils_test::live();
        for (std::size_t p = 0; p < PARTS; ++p)
            dftu_utils_test::ok(parts.write(p, cols, ROWS));
        // Each morsel has 4 MiB.
        CHECK(dftu_utils_test::live() - before < std::size_t{16} << 20);
        dftu_utils_test::ok(parts.close());
        for (std::size_t p = 0; p < PARTS; ++p) CHECK(parts.rows(p) == ROWS);
    }

    TEST_CASE("an open compressed file holds no more memory than a plain one") {
        constexpr std::int64_t ROWS = 8192;
        constexpr int FILES = 32;
        constexpr std::size_t SLACK = std::size_t{256} << 10;
        // Two of eight bytes are noise, so the stored bytes of a file are more
        // than its share of the slack.
        dstd::Vector<std::int64_t> values;
        for (std::uint64_t i = 1; i <= ROWS; ++i)
            values.push_back(static_cast<std::int64_t>(
                (i * dftracer::utils::dstd::hash::GOLDEN_RATIO) >> 48));
        dstd::Vector<Series> cols;
        cols.push_back(Series::flat_i64(values.data(), ROWS));
        struct Held {
            std::size_t writer_bytes = 0;
            std::size_t reader_bytes = 0;
        };
        const auto held = [&](dstd::CStringView mode) {
            const dftu_utils_test::ScopedEnv env(
                "DFTRACER_UTILS_SPILL_COMPRESS", mode);
            const auto dir = make_dir();
            Held held_now;
            std::size_t before = dftu_utils_test::live();
            dstd::Vector<spill::Writer> writers;
            for (int f = 0; f < FILES; ++f) {
                writers.push_back(open_writer(dir->run_path(f)));
                dftu_utils_test::ok(writers.back().write(cols, ROWS));
                const std::size_t stored =
                    writers.back().max_compressed_bytes();
                CHECK((stored > SLACK / FILES) == (mode == "on"));
            }
            held_now.writer_bytes = dftu_utils_test::live() - before;
            for (spill::Writer& w : writers) dftu_utils_test::ok(w.close());
            writers = dstd::Vector<spill::Writer>();
            before = dftu_utils_test::live();
            dstd::Vector<dstd::UniquePtr<spill::Reader>> readers;
            for (int f = 0; f < FILES; ++f) {
                readers.push_back(open_reader(dir->run_path(f)));
                REQUIRE(run(readers.back()->next(0)).has_value());
            }
            held_now.reader_bytes = dftu_utils_test::live() - before;
            return held_now;
        };
        held("off");  // starts the runtime
        const Held plain = held("off");
        const Held packed = held("on");
        CHECK(packed.writer_bytes < plain.writer_bytes + SLACK);
        CHECK(packed.reader_bytes < plain.reader_bytes + SLACK);
    }

    TEST_CASE("a string slice is zero copy and spills only its own bytes") {
        constexpr std::int64_t ROWS = 10000;
        dstd::Vector<dstd::String> values;
        for (std::int64_t i = 0; i < ROWS; ++i)
            values.push_back(
                dstd::String(200, static_cast<char>('a' + i % 26)) +
                dstd::fmt<"{}">(i));
        const Series parent = Series::strings(values);
        const Series part = parent.slice(5000, 10);
        REQUIRE(part.length() == 10);
        const std::int32_t* offs = dftu_series_offsets(part.handle());
        CHECK(offs[0] != 0);
        for (std::int64_t i = 0; i < 10; ++i)
            CHECK(part.string_at(i) == values[5000 + i]);

        dstd::String parent_bytes, part_bytes;
        dftu_utils_test::ok(spill::put_series(parent_bytes, parent));
        dftu_utils_test::ok(spill::put_series(part_bytes, part));
        CHECK(part_bytes.size() < 3000);
        CHECK(part_bytes.size() < parent_bytes.size() / 100);
        dstd::Vector<Series> cols;
        cols.push_back(part.share());
        CHECK(spill::columns_bytes(cols) < 3000);

        const auto* p =
            reinterpret_cast<const std::uint8_t*>(part_bytes.data());
        auto back =
            dftu_utils_test::ok(spill::get_series(p, p + part_bytes.size()));
        REQUIRE(back.length() == 10);
        CHECK(dftu_series_offsets(back.handle())[0] == 0);
        for (std::int64_t i = 0; i < 10; ++i)
            CHECK(back.string_at(i) == values[5000 + i]);

        auto file = dftu_utils_test::ok(spill::PartFile::create());
        auto mapped = dftu_utils_test::ok(file->append(cols));
        REQUIRE(mapped.size() == 1);
        CHECK(dftu_series_offsets(mapped[0].handle())[0] == 0);
        for (std::int64_t i = 0; i < 10; ++i)
            CHECK(mapped[0].string_at(i) == values[5000 + i]);
    }

    TEST_CASE("a list column counts the bytes of its items") {
        // The items of a list live in its child, which the count reaches.
        dstd::Vector<dstd::String> items;
        for (int i = 0; i < 1000; ++i) items.push_back(dstd::String(100, 'x'));
        const Series child = Series::strings(items);
        const dstd::Vector<std::int32_t> offsets{0, 500, 1000};
        dstd::Vector<Series> cols;
        cols.push_back(Series::list(offsets, child.share()));
        CHECK(spill::columns_bytes(cols) >=
              spill::columns_bytes(dstd::Span<const Series>(&child, 1)));
    }

    TEST_CASE("a constant column counts its value once a row") {
        // A constant text or list column holds one value. A part counts it
        // at the bytes each row takes once the column is made flat.
        constexpr std::int64_t N = 4096;
        constexpr std::size_t TEXT = 1000;
        const dstd::Vector<dstd::String> one{dstd::String(TEXT, 'z')};
        Series text = Series::strings(one);
        text.handle()->encoding = Encoding::Constant;
        text.handle()->length = N;
        dstd::Vector<Series> cols;
        cols.push_back(text.share());
        CHECK(spill::columns_bytes(cols) >= static_cast<std::size_t>(N) * TEXT);

        constexpr std::int64_t ITEMS = 64;
        dstd::Vector<std::int64_t> items(static_cast<std::size_t>(ITEMS), 3);
        const dstd::Vector<std::int32_t> offsets{
            0, static_cast<std::int32_t>(ITEMS)};
        Series list =
            Series::list(offsets, Series::flat_i64(items.data(), ITEMS));
        list.handle()->encoding = Encoding::Constant;
        list.handle()->length = N;
        cols.clear();
        cols.push_back(list.share());
        CHECK(spill::columns_bytes(cols) >=
              static_cast<std::size_t>(N * ITEMS) * sizeof(std::int64_t));
    }

    TEST_CASE("a flat copy counts a repeated wide value once a row") {
        // A constant list and a dictionary of wide fixed-size binary hold a
        // few values; made FLAT they write one value a row.
        constexpr std::int64_t N = 4096;
        constexpr std::int64_t ITEMS = 512;
        constexpr std::int32_t WIDTH = 1024;
        dstd::Vector<std::int64_t> items(static_cast<std::size_t>(ITEMS), 7);
        const dstd::Vector<std::int32_t> offsets{
            0, static_cast<std::int32_t>(ITEMS)};
        Series constant =
            Series::list(offsets, Series::flat_i64(items.data(), ITEMS));
        constant.handle()->encoding = Encoding::Constant;
        constant.handle()->length = N;
        const Series flat_list = constant.materialize();
        REQUIRE(flat_list.length() == N);
        CHECK(spill::flat_bytes(constant) >=
              static_cast<std::size_t>(N * ITEMS) * sizeof(std::int64_t));

        constexpr std::int64_t VALUES = 4;
        dstd::Vector<std::uint8_t> bytes(
            static_cast<std::size_t>(VALUES * WIDTH), 'x');
        Series dict =
            Series::flat(TypeId::Uint8, bytes.data(), VALUES * WIDTH, nullptr);
        dict.handle()->type = TypeId::FixedSizeBinary;
        dict.handle()->length = VALUES;
        dict.handle()->params.set_fixed_size(TypeId::FixedSizeBinary, WIDTH);
        dstd::Vector<std::int32_t> codes(static_cast<std::size_t>(N));
        for (std::int64_t r = 0; r < N; ++r)
            codes[static_cast<std::size_t>(r)] =
                static_cast<std::int32_t>(r % VALUES);
        Series words = Series::flat(TypeId::Int32, codes.data(), N, nullptr);
        dftu_series* h = words.handle();
        h->type = TypeId::FixedSizeBinary;
        h->params = TypeParams{};
        h->params.set_fixed_size(TypeId::FixedSizeBinary, WIDTH);
        h->encoding = Encoding::Dictionary;
        h->set_child(adopt_series(dict.release()));
        const Series flat_words = words.materialize();
        REQUIRE(flat_words.length() == N);
        REQUIRE(flat_words.encoding() == Encoding::Flat);
        CHECK(spill::flat_bytes(words) >=
              spill::columns_bytes(dstd::Span<const Series>(&flat_words, 1)));
        CHECK(spill::flat_bytes(words) >= static_cast<std::size_t>(N * WIDTH));

        Series wide = Series::flat(TypeId::Uint8, bytes.data(), WIDTH, nullptr);
        wide.handle()->type = TypeId::FixedSizeBinary;
        wide.handle()->params.set_fixed_size(TypeId::FixedSizeBinary, WIDTH);
        wide.handle()->encoding = Encoding::Constant;
        wide.handle()->length = N;
        const Series flat_wide = wide.materialize();
        REQUIRE(flat_wide.length() == N);
        REQUIRE(flat_wide.encoding() == Encoding::Flat);
        CHECK(spill::flat_bytes(wide) >= static_cast<std::size_t>(N * WIDTH));
    }

    TEST_CASE("a merge take counts only the children in its selected rows") {
        constexpr std::size_t CHILDREN = 4096;
        const dstd::Vector<std::int64_t> values(CHILDREN, 1);
        const dstd::Vector<std::int32_t> offsets{0, 0, CHILDREN, CHILDREN};
        const auto list =
            Series::list(offsets, Series::flat_i64(values.data(), CHILDREN));
        const auto empty = spill::range_gather_bytes(list, 0, 1);
        const auto full = spill::range_gather_bytes(list, 1, 1);
        CHECK(full >=
              empty + CHILDREN * (sizeof(std::int64_t) + sizeof(std::int64_t)));
        CHECK(spill::range_gather_bytes(list, 2, 1) == empty);
    }

    TEST_CASE("a gather of picked nested rows counts all that it makes") {
        // `made` is what the gather allocates beside its result.
        const auto covers = [](const Series& base,
                               dstd::Span<const std::int64_t> picks,
                               std::size_t made) {
            const Series picked = select_rows(base, picks);
            const Series flat = picked.materialize();
            REQUIRE(flat.valid());
            CHECK(spill::nested_gather_bytes(picked, 0, picked.length()) >=
                  held_bytes(flat) + made);
        };
        constexpr std::size_t INDEX = sizeof(std::int64_t);
        constexpr std::size_t ROWS = 4096;
        dstd::Vector<std::int64_t> missing(ROWS, -1);
        const dstd::Vector<dstd::Vector<std::int64_t>> cells{
            dstd::Vector<std::int64_t>(256, 7)};
        const Series fixed = test_types::make_fixed_size_list_i64(cells);
        covers(fixed, missing, ROWS * cells[0].size() * INDEX);
        // One missing row gives every child of the others a validity bit.
        dstd::Vector<std::int64_t> one_missing(ROWS, 0);
        one_missing[1] = -1;
        covers(fixed, one_missing, ROWS * cells[0].size() * INDEX);

        constexpr std::size_t FIELDS = 20;
        const std::int64_t value = 1;
        dstd::Vector<dstd::SharedString> names;
        dstd::Vector<Series> fields;
        for (std::size_t f = 0; f < FIELDS; ++f) {
            names.push_back(dstd::SharedString{dstd::fmt<"f{}">(f)});
            fields.push_back(Series::flat_i64(&value, 1));
        }
        covers(Series::structs(dstd::Span<const dstd::SharedString>(
                                   names.data(), names.size()),
                               std::move(fields)),
               missing, ROWS * INDEX);
        const dstd::Vector<std::int32_t> offsets{0, 1};
        covers(Series::list(offsets, Series::flat_i64(&value, 1)), missing,
               ROWS * INDEX);
        // A dictionary gathers four-byte codes, also over one-byte values.
        const auto small_words = [](std::int64_t rows) {
            const dstd::Vector<std::int32_t> codes(
                static_cast<std::size_t>(rows), 0);
            const std::int8_t word = 5;
            Series words =
                Series::flat(TypeId::Int32, codes.data(), rows, nullptr);
            words.handle()->type = TypeId::Int8;
            words.handle()->encoding = Encoding::Dictionary;
            words.handle()->set_child(
                adopt_series(Series::flat(TypeId::Int8, &word, 1).release()));
            return words;
        };
        dstd::Vector<Series> words_of;
        for (std::size_t f = 0; f < FIELDS; ++f)
            words_of.push_back(small_words(1));
        covers(Series::structs(dstd::Span<const dstd::SharedString>(
                                   names.data(), names.size()),
                               std::move(words_of)),
               missing, 0);
        const Series fixed_words = fixed.share();
        fixed_words.handle()->set_child(adopt_series(
            small_words(static_cast<std::int64_t>(cells[0].size())).release()));
        covers(fixed_words, missing, ROWS * cells[0].size() * INDEX);

        // Rows out of order join a chunked field whole first.
        constexpr std::int64_t HALF = 50'000;
        const dstd::Vector<std::int64_t> values(2 * HALF, 3);
        dstd::Vector<dstd::SharedPtr<dftu_series>> chunks;
        for (int c = 0; c < 2; ++c)
            chunks.push_back(
                adopt_series(Series::flat_i64(values.data(), HALF).release()));
        dstd::Vector<Series> chunked;
        chunked.push_back(Series{make_chunked(std::move(chunks))});
        const dstd::Vector<std::int64_t> back{HALF, 0};
        covers(Series::structs({"x"}, std::move(chunked)), back,
               values.size() * sizeof(std::int64_t));
    }

    TEST_CASE("a missing pivot cell builds every fixed list child index") {
        const dstd::Vector<dstd::Vector<std::int64_t>> rows{{1, 2, 3}};
        dstd::Vector<Series> fields;
        fields.push_back(test_types::make_fixed_size_list_i64(rows));
        const auto value = Series::structs({"list"}, std::move(fields));
        CHECK(spill::null_child_index_bytes(*value.handle()) ==
              rows.front().size() * sizeof(std::int64_t));
    }

    TEST_CASE("pivot key room counts a long field name and its longest text") {
        const dstd::String name(80, 'n');
        const dstd::Vector<dstd::String> values{"short",
                                                dstd::String(4096, 'k')};
        dstd::Vector<Series> fields;
        fields.push_back(Series::strings(values));
        const auto key = Series::structs({name.c_str()}, std::move(fields));
        CHECK(spill::max_key_bytes(*key.handle()) >=
              values.back().size() + name.size() + 2 * sizeof(std::int32_t));
    }

    TEST_CASE("round-trip mixed-type morsels through a run file") {
        dstd::Vector<std::int64_t> a{1, 2, 3, 4};
        std::uint8_t bm = 0b1011;  // row 2 null
        dstd::Vector<double> b{1.5, 2.5, 3.5, 4.5};
        dstd::Vector<dstd::String> s{"foo", "", "bar", "baz"};

        dstd::Vector<Series> cols;
        cols.push_back(Series::flat_i64(a.data(), 4, &bm));
        cols.push_back(Series::flat_f64(b.data(), 4));
        cols.push_back(Series::strings(s));

        const auto dir_owner = write_morsels(4, cols, 2);
        const dstd::Path path = dir_owner->run_path(0);

        auto r = open_reader(path);
        int morsels = 0;
        while (auto m = run(r->next(0))) {
            ++morsels;
            REQUIRE(m->rows == 4);
            REQUIRE(m->columns.size() == 3);
            const std::int64_t* ap = m->columns[0].data<std::int64_t>();
            CHECK(ap[0] == 1);
            CHECK(ap[3] == 4);
            CHECK(m->columns[0].is_null(2));
            CHECK_FALSE(m->columns[0].is_null(0));
            const double* bp = m->columns[1].data<double>();
            CHECK(bp[2] == doctest::Approx(3.5));
            CHECK(m->columns[2].string_at(0) == "foo");
            CHECK(m->columns[2].string_at(1) == "");
            CHECK(m->columns[2].string_at(2) == "bar");
        }
        CHECK(morsels == 2);
    }

    TEST_CASE("compressed morsels read back exactly and take less room") {
        constexpr std::int64_t N = 20000;
        dstd::Vector<std::int64_t> a(N);
        dstd::Vector<dstd::String> s(N);
        dstd::Vector<std::uint8_t> valid((N + 7) / 8, 0xFF);
        std::uint64_t x = 88172645463325252ULL;
        for (std::int64_t i = 0; i < N; ++i) {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            a[i] = i < N / 2 ? i % 97 : static_cast<std::int64_t>(x);
            s[i] = dstd::fmt<"name{}">(i % 31);
            if (i % 13 == 0)
                valid[i / 8] =
                    static_cast<std::uint8_t>(valid[i / 8] & ~(1u << (i % 8)));
        }
        dstd::Vector<Series> cols;
        cols.push_back(Series::flat_i64(a.data(), N, valid.data()));
        cols.push_back(Series::strings(s));

        auto round_trip = [&](dstd::CStringView mode, std::uintmax_t* bytes) {
            const dftu_utils_test::ScopedEnv env(
                "DFTRACER_UTILS_SPILL_COMPRESS", mode);
            const auto dir_owner = make_dir();
            const dstd::Path path = dir_owner->run_path(0);
            auto writer = open_writer(path);
            dftu_utils_test::ok(writer.write(cols, N));
            dftu_utils_test::ok(writer.write(cols, N));
            dftu_utils_test::ok(writer.close());
            constexpr std::size_t HEADER = 2 * sizeof(std::int64_t);
            const auto payload = writer.bytes() / 2 - HEADER;
            if (mode == "on") {
                CHECK(writer.max_compressed_bytes() == payload);
                CHECK(writer.max_raw_bytes() > payload);
            } else {
                CHECK(writer.max_compressed_bytes() == 0);
                CHECK(writer.max_raw_bytes() == payload);
            }
            *bytes = dstd::fs::file_size(path).value();
            auto r = open_reader(path);
            int morsels = 0;
            while (auto m = run(r->next(0))) {
                ++morsels;
                REQUIRE(m->rows == N);
                for (std::int64_t i = 0; i < N; ++i) {
                    REQUIRE(m->columns[0].is_null(i) == (i % 13 == 0));
                    if (i % 13 != 0)
                        REQUIRE(m->columns[0].data<std::int64_t>()[i] == a[i]);
                    REQUIRE(m->columns[1].string_at(i) == s[i]);
                }
            }
            CHECK(morsels == 2);
        };
        std::uintmax_t raw_bytes = 0, packed_bytes = 0;
        round_trip("off", &raw_bytes);
        round_trip("on", &packed_bytes);
        CHECK(packed_bytes < raw_bytes);
    }

    TEST_CASE("empty run reads back as no morsels") {
        const auto dir_owner = make_dir();
        spill::Dir& dir = *dir_owner;
        const dstd::Path path = dir.run_path(1);
        {
            auto w = open_writer(path);
            dftu_utils_test::ok(w.close());
        }
        auto r = open_reader(path);
        CHECK_FALSE(run(r->next(0)).has_value());
    }

    TEST_CASE("a JSON column keeps its flag through a run file") {
        Series text = Series::strings(dstd::Vector<dstd::String>{"1", "\"a\""});
        dstd::Vector<Series> cols;
        cols.push_back(text.as_json());
        cols.push_back(Series::strings(dstd::Vector<dstd::String>{"x", "y"}));
        const auto dir_owner = write_morsels(2, cols, 1);
        const dstd::Path path = dir_owner->run_path(0);
        auto r = open_reader(path);
        auto m = run(r->next(0));
        REQUIRE(m);
        CHECK(m->columns[0].is_json());
        CHECK_FALSE(m->columns[1].is_json());
        CHECK(m->columns[0].string_at(1) == "\"a\"");
    }
}

TEST_SUITE("spill errors") {
    TEST_CASE("a sort of more runs than a process may open files ends") {
        constexpr std::int64_t RUNS = 300;
        const LazyFrame sorted = sort_of_runs(RUNS);
        const dftu_utils_test::FewFiles few;
        CHECK(wait_count(count_ordered_rows(sorted)) == RUNS * RUN_ROWS);
    }

    TEST_CASE("two sorts at once share the files a process may open") {
        // The runs of one sort fit in the 256 files, but not those of both.
        constexpr std::int64_t RUNS = 128;
        const LazyFrame sorted = sort_of_runs(RUNS);
        const dftu_utils_test::FewFiles few;
        CHECK(wait_count(count_beside_others(sorted, 1)) == RUNS * RUN_ROWS);
    }

    TEST_CASE("a sort that merges leaves files for the steps beside it") {
        // More runs than files, so each sort merges some of them first.
        constexpr std::int64_t RUNS = 300;
        const LazyFrame sorted = sort_of_runs(RUNS);
        const dftu_utils_test::FewFiles few;
        CHECK(wait_count(count_beside_others(sorted, 3)) == RUNS * RUN_ROWS);
    }

    TEST_CASE("a sort of nearly as many runs as files leaves some free") {
        default_runtime();
        const dftu_utils_test::FewFiles few;
        const std::int64_t runs = few.free_count() - 4;
        const LazyFrame sorted = sort_of_runs(runs);
        CHECK(wait_count(count_beside_others(sorted, 1)) == runs * RUN_ROWS);
    }

    TEST_CASE("sorts that open their runs at once share the files") {
        constexpr std::int64_t RUNS = 200;
        const LazyFrame sorted = sort_of_runs(RUNS);
        const dftu_utils_test::FewFiles few;
        auto first = default_runtime().submit(count_ordered_rows(sorted));
        auto second = default_runtime().submit(count_ordered_rows(sorted));
        auto third = default_runtime().submit(count_ordered_rows(sorted));
        CHECK(wait_count(count_ordered_rows(sorted)) == RUNS * RUN_ROWS);
        CHECK(dftu_utils_test::ok(first.get()) == RUNS * RUN_ROWS);
        CHECK(dftu_utils_test::ok(second.get()) == RUNS * RUN_ROWS);
        CHECK(dftu_utils_test::ok(third.get()) == RUNS * RUN_ROWS);
    }

    TEST_CASE("a sort whose runs can all be open writes none again") {
        default_runtime();
        const dftu_utils_test::FewFiles few;
        const std::int64_t runs = few.free_count() - 12;
        // Room for a run, not for two merged ones.
        constexpr std::size_t MOST_BYTES = MOST_RUN_BYTES * 3 / 2;
        const LazyFrame sorted = sort_of_runs(runs);
        const dftu_utils_test::SmallFiles small(MOST_BYTES);
        CHECK(wait_count(count_ordered_rows(sorted)) == runs * RUN_ROWS);
    }

    TEST_CASE("a sort writes again only the runs that are too many to open") {
        const dftu_utils_test::FewFiles few;
        // More than can be open, by a few and the files open now.
        const std::int64_t runs = few.count() + 4;
        // Room for a merged run of half the runs, less than a merge of all that
        // can be open.
        const auto most_bytes =
            static_cast<std::size_t>(runs / 2 * MOST_RUN_BYTES);
        const LazyFrame sorted = sort_of_runs(runs);
        const dftu_utils_test::SmallFiles small(most_bytes);
        CHECK(wait_count(count_ordered_rows(sorted)) == runs * RUN_ROWS);
    }

    TEST_CASE("a run in a missing directory cannot be opened") {
        dftu_utils_test::expect_error(
            spill::Writer::open("/dftu_no_such_dir/run0"),
            common::ErrorCode::Io);
        dftu_utils_test::expect_error(
            spill::Reader::open({dstd::Path("/dftu_no_such_dir/run0"), 0}),
            common::ErrorCode::Io);
        dftu_utils_test::expect_error(
            spill::AggRunReader::open({dstd::Path("/dftu_no_such_dir/run0"), 0},
                                      std::size_t{0}),
            common::ErrorCode::Io);
    }

    TEST_CASE("a failed aggregate spill leaves no partial run behind") {
        if (::geteuid() == 0) return;
        const dstd::Path root = dstd::fs::temp_directory() /
                                dstd::fmt<"dftu_agg_spill_fail_{}">(::getpid());
        REQUIRE(dstd::fs::remove_all(root).has_value());
        REQUIRE(dstd::fs::create_directories(root).has_value());
        const dftu_utils_test::ScopedEnv var("DFTRACER_UTILS_SPILL_DIR", root);

        dstd::Vector<std::int64_t> keys{1, 2, 3};
        dstd::Vector<std::int64_t> vals{4, 5, 6};
        const Series k = Series::flat_i64(keys.data(), 3);
        const Series v = Series::flat_i64(vals.data(), 3);
        auto fill = []() { return agg_new({AggSpec{AggOp::Count, -1, "n"}}); };
        AggStatePtr state = fill();
        dftu_utils_test::ok(agg_accumulate(*state,
                                           dstd::Vector<const Series*>{&k},
                                           dstd::Vector<const Series*>{&v}));

        AggSpiller spiller(1);
        CHECK(dftu_utils_test::ok(spiller.maybe_spill(state)));
        REQUIRE(spiller.runs() == 1);

        dstd::Path sub;
        for (const auto& e : dftu_utils_test::list_dir(root)) sub = e.path;
        REQUIRE_FALSE(sub.empty());
        REQUIRE(::chmod(sub.c_str(), 0500) == 0);

        state = fill();
        dftu_utils_test::ok(agg_accumulate(*state,
                                           dstd::Vector<const Series*>{&k},
                                           dstd::Vector<const Series*>{&v}));
        dftu_utils_test::expect_error(spiller.maybe_spill(state),
                                      common::ErrorCode::Io);
        CHECK(spiller.runs() == 1);
        CHECK(agg_group_count(*state) == 3);

        ::chmod(sub.c_str(), 0700);
        const auto drained =
            spiller.drain(*state, dstd::Vector<dstd::String>{"k"});
        CHECK(drained.has_value());

        dstd::fs::remove_all(root).discard();
    }

    TEST_CASE("a truncated run is an error, not the end of the run") {
        dstd::Vector<std::int64_t> a{1, 2, 3, 4, 5, 6, 7, 8};
        dstd::Vector<Series> cols;
        cols.push_back(Series::flat_i64(a.data(), 8));
        const auto dir_owner = write_morsels(8, cols, 2);
        const dstd::Path path = dir_owner->run_path(0);
        const std::uintmax_t full = dstd::fs::file_size(path).value();
        CHECK(drain_run(as_written(path)).has_value());
        // Cut inside the second morsel's payload, then inside its header.
        REQUIRE(dstd::fs::resize_file(path, full - 5).has_value());
        dftu_utils_test::expect_error(drain_run(as_written(path)),
                                      common::ErrorCode::Parse);
        REQUIRE(dstd::fs::resize_file(path, full / 2 + 5).has_value());
        dftu_utils_test::expect_error(drain_run(as_written(path)),
                                      common::ErrorCode::Io);
    }

    // Cuts the file of `run` after `first` bytes, then to nothing, and opens it
    // both times with `open`. Each must fail and name both sizes.
    template <class Open>
    void check_cuts(const common::RunFile& run, std::uint64_t first,
                    Open open) {
        REQUIRE(first > 0);
        REQUIRE(first < run.bytes);
        CHECK(open().has_value());
        for (const std::uint64_t cut : {first, std::uint64_t{0}}) {
            CAPTURE(cut);
            REQUIRE(dstd::fs::resize_file(run.path, cut).has_value());
            const auto got = open();
            dftu_utils_test::expect_error(got, common::ErrorCode::Io);
            const dstd::String text(got.error().message());
            CHECK(text.find(run.path.str()) != dstd::String::npos);
            CHECK(text.find(dstd::fmt<"cut from {} to {} bytes">(
                      run.bytes, cut)) != dstd::String::npos);
        }
    }

    TEST_CASE("a run cut between two morsels or to nothing is an error") {
        dstd::Vector<std::int64_t> a{1, 2, 3, 4, 5, 6, 7, 8};
        dstd::Vector<Series> cols;
        cols.push_back(Series::flat_i64(a.data(), 8));
        const auto dir = write_morsels(8, cols, 2);
        const common::RunFile run_file = as_written(dir->run_path(0));
        check_cuts(run_file, run_file.bytes / 2,
                   [&] { return drain_run(run_file); });
    }

    TEST_CASE("an aggregate run cut between two groups is an error") {
        dstd::Vector<std::int64_t> keys{1, 2};
        const Series k = Series::flat_i64(keys.data(), 2);
        AggStatePtr state = agg_new({AggSpec{AggOp::Count, -1, "n"}});
        dftu_utils_test::ok(agg_accumulate(*state,
                                           dstd::Vector<const Series*>{&k},
                                           dstd::Vector<const Series*>{&k}));
        const auto dir = make_dir();
        const common::RunFile run_file =
            dftu_utils_test::ok(spill::write_agg_run(*state, dir->run_path(0)));
        CHECK(run_file.bytes == as_written(run_file.path).bytes);
        // Both groups have a blob of one size.
        check_cuts(run_file, run_file.bytes / 2, [&] {
            return spill::AggRunReader::open(run_file, std::size_t{0});
        });
    }

    TEST_CASE("a partition file knows the bytes that went to it") {
        dstd::Vector<std::int64_t> a{1, 2, 3, 4};
        dstd::Vector<Series> cols;
        cols.push_back(Series::flat_i64(a.data(), 4));
        const auto dir = make_dir();
        auto parts = dftu_utils_test::ok(spill::HashPartitions::make(*dir, 2));
        for (int i = 0; i < 2; ++i)
            dftu_utils_test::ok(parts.write(0, cols, 4));
        dftu_utils_test::ok(parts.close());
        const common::RunFile run_file = parts.file(0);
        CHECK(run_file.bytes == as_written(run_file.path).bytes);
        CHECK(dftu_utils_test::ok(drain_run(run_file)) == 8);
        check_cuts(run_file, run_file.bytes / 2,
                   [&] { return drain_run(run_file); });
        // A partition with no row is a file of no bytes, not a cut one.
        CHECK(parts.file(1).bytes == 0);
        CHECK(drain_run(parts.file(1)).has_value());
    }

    TEST_CASE("a spool whose run was cut is an error in each direction") {
        dstd::Vector<std::int64_t> a{1, 2, 3, 4};
        const auto fill = [&](spill::Spool& spool) {
            // The first morsel stays in memory, the other two go to disk.
            for (int i = 0; i < 3; ++i) {
                dstd::Vector<Series> cols;
                cols.push_back(Series::flat_i64(a.data(), 4));
                dftu_utils_test::ok(spool.add(std::move(cols), 4));
            }
        };
        for (const bool is_reverse : {false, true}) {
            CAPTURE(is_reverse);
            const auto dir = make_dir();
            spill::Spool spool(0, dir);
            fill(spool);
            const common::RunFile run_file = as_written(dir->run_path(0));
            check_cuts(run_file, run_file.bytes / 2, [&] {
                return is_reverse ? spool.reverse_reader() : spool.reader();
            });
        }
        // A shared file is opened once, so each cut has a spool of its own. It
        // holds the three morsels.
        for (const std::uint64_t kept : {1, 0}) {
            CAPTURE(kept);
            const auto dir = make_dir();
            spill::Spool spool(0, dstd::make_shared<spill::RunFiles>(
                                      dir, std::size_t{1}, std::uint64_t{0}));
            fill(spool);
            const common::RunFile run_file = as_written(dir->run_path(0));
            REQUIRE(run_file.bytes % 3 == 0);
            REQUIRE(
                dstd::fs::resize_file(run_file.path, run_file.bytes / 3 * kept)
                    .has_value());
            dftu_utils_test::expect_error(spool.reader(),
                                          common::ErrorCode::Io);
        }
    }

    TEST_CASE(
        "a run is read up to what was written while a writer adds to it") {
        dstd::Vector<std::int64_t> a{1, 2, 3, 4};
        dstd::Vector<Series> cols;
        cols.push_back(Series::flat_i64(a.data(), 4));
        const auto dir = make_dir();
        const dstd::Path path = dir->run_path(0);
        auto w = open_writer(path);
        dftu_utils_test::ok(w.write(cols, 4));
        const std::uint64_t first = w.bytes();
        const auto early =
            dftu_utils_test::ok(spill::Reader::open({path, first}));
        dftu_utils_test::ok(w.write(cols, 4));
        // The file is longer than what this reader may read.
        const auto behind =
            dftu_utils_test::ok(spill::Reader::open({path, first}));
        const auto late =
            dftu_utils_test::ok(spill::Reader::open({path, w.bytes()}));
        const auto rows = [](spill::Reader& reader) {
            std::int64_t sum = 0;
            while (auto m = run(reader.next(0))) sum += m->rows;
            return sum;
        };
        CHECK(rows(*early) == 4);
        CHECK(rows(*behind) == 4);
        CHECK(rows(*late) == 8);
        dftu_utils_test::ok(w.close());
    }

    TEST_CASE("a truncated aggregate run is an error") {
        const auto dir_owner = make_dir();
        spill::Dir& dir = *dir_owner;
        const dstd::Path path = dir.run_path(0);
        {
            dstd::String os;
            const std::uint32_t len = 100;
            os.append(reinterpret_cast<const char*>(&len), sizeof(len));
            os.append("abcd", 4);
            dstd::fs::write_file(dstd::PathView(path), os).discard();
        }
        dftu_utils_test::expect_error(
            spill::AggRunReader::open(as_written(path), std::size_t{0}),
            common::ErrorCode::Parse);
        {
            dstd::String os;
            os.append("ab", 2);
            dstd::fs::write_file(dstd::PathView(path), os).discard();
        }
        dftu_utils_test::expect_error(
            spill::AggRunReader::open(as_written(path), std::size_t{0}),
            common::ErrorCode::Io);
        {
            dstd::String os;
            dstd::fs::write_file(dstd::PathView(path), os).discard();
        }
        const auto empty = dftu_utils_test::ok(
            spill::AggRunReader::open(as_written(path), std::size_t{0}));
        CHECK_FALSE(empty->valid());
    }

    TEST_CASE("a morsel size that is not in the file is an error") {
        const auto dir_owner = make_dir();
        const dstd::Path path = dir_owner->run_path(0);
        // Reads a run of `sizes` and then `rest`.
        const auto read = [&](std::int64_t stored, std::int64_t raw,
                              dstd::StringView rest) {
            const std::int64_t sizes[2] = {stored, raw};
            dstd::String os(reinterpret_cast<const char*>(sizes),
                            sizeof(sizes));
            os.append(rest);
            REQUIRE(dstd::fs::write_file(dstd::PathView(path), os));
            auto reader = open_reader(path);
            return default_runtime().submit(reader->next(0)).get();
        };
        constexpr std::int64_t LARGE = std::int64_t{1} << 40;
        dftu_utils_test::expect_error(
            read(LARGE, LARGE, "abcd"), common::ErrorCode::Parse,
            "spill: corrupt run file (bad morsel size)");
        dftu_utils_test::expect_error(
            read(-5, -5, ""), common::ErrorCode::Parse,
            "spill: corrupt run file (bad morsel size)");
        // Zeros, as a file system gives for a lost block.
        dftu_utils_test::expect_error(read(0, 0, dstd::String(48, '\0')),
                                      common::ErrorCode::Parse,
                                      "spill: truncated read");
    }

    TEST_CASE("a compressed morsel with a wrong raw size is an error") {
        const auto dir_owner = make_dir();
        const dstd::Path path = dir_owner->run_path(0);
        constexpr std::int64_t ROWS = 8192;
        const dstd::Vector<std::int64_t> ones(static_cast<std::size_t>(ROWS),
                                              1);
        dstd::Vector<Series> columns;
        columns.push_back(Series::flat_i64(ones.data(), ROWS));
        {
            const dftu_utils_test::ScopedEnv compress(
                common::constants::SPILL_COMPRESS_ENV, "on");
            auto writer = dftu_utils_test::ok(spill::Writer::open(path));
            REQUIRE(writer.write(columns, ROWS));
            REQUIRE(writer.max_compressed_bytes() > 0);
            REQUIRE(writer.close());
        }
        dstd::String bytes = dftu_utils_test::ok(dstd::fs::read_file(path));
        // More than any heap gives, so the read must see it before it asks.
        const std::int64_t raw = std::int64_t{1} << 60;
        std::memcpy(bytes.data() + sizeof(raw), &raw, sizeof(raw));
        REQUIRE(dstd::fs::write_file(dstd::PathView(path), bytes));
        // With a configured cap the reservation refuses the size first. The
        // runtime sets that cap when it starts.
        auto& runtime = dftracer::utils::default_runtime();
        const DefaultCapGuard cap(memory::detail::default_hard_cap());
        auto reader = open_reader(path);
        dftu_utils_test::expect_error(
            runtime.submit(reader->next(0)).get(), common::ErrorCode::Parse,
            "spill: corrupt run file (bad compressed size)");
    }

    TEST_CASE("an aggregate state length past the file is an error") {
        const auto dir_owner = make_dir();
        spill::Dir& dir = *dir_owner;
        const dstd::Path path = dir.run_path(0);
        dstd::String os;
        const std::uint32_t len = 0xFFFFFFF0u;
        os.append(reinterpret_cast<const char*>(&len), sizeof(len));
        os.append("abcdefgh", 8);
        dstd::fs::write_file(dstd::PathView(path), os).discard();
        dftu_utils_test::expect_error(
            spill::AggRunReader::open(as_written(path), std::size_t{0}),
            common::ErrorCode::Parse);
    }

    TEST_CASE("write_run with a zero morsel size still writes every row") {
        dstd::Vector<std::int64_t> a{1, 2, 3};
        dstd::Vector<Series> cols;
        cols.push_back(Series::flat_i64(a.data(), 3));
        const auto dir_owner = make_dir();
        spill::Dir& dir = *dir_owner;
        const dstd::Path path = dir.run_path(0);
        std::uint64_t largest = 0;
        {
            auto w = open_writer(path);
            largest =
                dftu_utils_test::ok(spill::write_run(w, cols, 3, 0)).bytes;
            dftu_utils_test::ok(w.close());
        }
        CHECK(largest > 0);
        auto r = open_reader(path);
        std::int64_t rows = 0;
        while (auto m = run(r->next(0))) rows += m->rows;
        CHECK(rows == 3);
    }

    TEST_CASE(
        "two readers of a spool each read every morsel, in memory or on disk") {
        for (const std::uint64_t budget :
             {std::uint64_t{1} << 20, std::uint64_t{1}}) {
            dstd::Vector<std::int64_t> a{1, 2, 3};
            spill::Spool spool(budget);
            dstd::Vector<Series> cols;
            cols.push_back(Series::flat_i64(a.data(), 3));
            dftu_utils_test::ok(spool.add(std::move(cols), 3));
            dstd::UniquePtr<dftracer::utils::dataframe::Cursor> first =
                dftu_utils_test::ok(spool.reader());
            dstd::UniquePtr<dftracer::utils::dataframe::Cursor> second =
                dftu_utils_test::ok(spool.reader());
            // Both readers read the three rows.
            for (auto* r : {first.get(), second.get()}) {
                auto m = run(r->next(0));
                REQUIRE(m);
                CHECK(m->rows == 3);
            }
        }
    }

    TEST_CASE("a spool offers its bytes until it has a reader") {
        for (const bool reverse : {false, true}) {
            CAPTURE(reverse);
            dstd::Vector<std::int64_t> a{1, 2, 3};
            spill::Spool spool(std::uint64_t{1} << 20);
            dstd::Vector<Series> cols;
            cols.push_back(Series::flat_i64(a.data(), 3));
            dftu_utils_test::ok(spool.add(std::move(cols), 3));
            REQUIRE(spool.memory_bytes() > 0);
            CHECK(spool.spillable_bytes() == spool.memory_bytes());
            auto reader = dftu_utils_test::ok(reverse ? spool.reverse_reader()
                                                      : spool.reader());
            CHECK(spool.memory_bytes() > 0);
            CHECK(spool.spillable_bytes() == 0);
            CHECK(dftu_utils_test::ok(spool.spill()) == 0);
        }
    }

    TEST_CASE("a spool splits a write that cannot reserve a whole block") {
        constexpr std::int64_t ROWS = (1 << 17) + 1;
        dstd::Vector<double> values(2 * ROWS);
        for (std::int64_t i = 0; i < 2 * ROWS; ++i)
            values[i] = static_cast<double>(i);
        const auto both = Series::flat_f64(values.data(), 2 * ROWS);
        for (const std::uint64_t budget : {1, 2 << 20}) {
            spill::Spool spool(budget);
            const auto add = [&](std::int64_t start) {
                dstd::Vector<Series> cols;
                cols.push_back(both.slice(start, ROWS));
                dftu_utils_test::ok(spool.add(std::move(cols), ROWS));
            };
            add(0);
            {
                const CapGuard cap(cap_with(5 << 19));
                REQUIRE(dftu_utils_test::ok(spool.spill()) > 0);
                add(ROWS);
            }
            using Reverse = spill::Spool::Reverse;
            const auto check = [&](bool is_reverse, Reverse order) {
                auto reader = dftu_utils_test::ok(
                    is_reverse ? spool.reverse_reader(order) : spool.reader());
                std::int64_t row_count = 0;
                while (auto part = run(reader->next(0))) {
                    REQUIRE(part->rows > 0);
                    REQUIRE(part->rows < ROWS);
                    const auto* data = part->columns.front().data<double>();
                    std::int64_t i = 0;
                    for (; i < part->rows; ++i) {
                        const auto at = row_count + i;
                        if (order == Reverse::Pieces) {
                            if (data[part->rows - i - 1] !=
                                static_cast<double>(2 * ROWS - 1 - at))
                                break;
                        } else {
                            const auto want =
                                is_reverse ? (at + ROWS) % (2 * ROWS) : at;
                            if (data[i] != static_cast<double>(want)) break;
                        }
                    }
                    REQUIRE(i == part->rows);
                    row_count += part->rows;
                }
                CHECK(row_count == 2 * ROWS);
            };
            check(false, Reverse::Blocks);
            check(true, Reverse::Blocks);
            check(true, Reverse::Pieces);
        }
    }

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("a spool splits a column whose labels cannot be sliced") {
        const auto limit = spill::g_spool_row_limit.exchange(1);
        const auto restore =
            dstd::defer([limit] { spill::g_spool_row_limit = limit; });
        const dstd::Vector<dstd::Pair<dstd::String, std::int64_t>> maps[] = {
            {{"a", 1}}, {{"b", 2}}};
        const dstd::StringView names[] = {"m"};
        const Series levels[] = {test_types::make_map_string_i64(maps)};
        const std::int64_t values[] = {5, 6};
        const auto labelled =
            Series::flat_i64(values, 2).with_index(names, levels);
        REQUIRE(labelled.has_index());
        spill::Spool spool(1 << 20);
        dstd::Vector<Series> columns;
        columns.push_back(labelled.share());
        dftu_utils_test::ok(spool.add(std::move(columns), 2));
        REQUIRE(dftu_utils_test::ok(spool.spill()) > 0);
        const auto reader = dftu_utils_test::ok(spool.reader());
        for (const std::int64_t value : values) {
            const auto part = run(reader->next(0));
            REQUIRE(part.has_value());
            REQUIRE(part->rows == 1);
            CHECK(part->columns.front().data<std::int64_t>()[0] == value);
        }
    }
#endif

    TEST_CASE("spilling a spool releases its prefix after overflow") {
        spill::Spool spool(1);
        for (std::int64_t value : {1, 2, 3}) {
            dstd::Vector<Series> cols;
            cols.push_back(Series::flat_i64(&value, 1));
            dftu_utils_test::ok(spool.add(std::move(cols), 1));
        }
        REQUIRE(spool.spilled());
        const auto prefix = spool.memory_bytes();
        REQUIRE(prefix > 0);
        CHECK(dftu_utils_test::ok(spool.spill()) == prefix);
        CHECK(spool.memory_bytes() == 0);
        CHECK(dftu_utils_test::ok(spool.spill()) == 0);
        for (bool reverse : {false, true}) {
            auto reader = dftu_utils_test::ok(reverse ? spool.reverse_reader()
                                                      : spool.reader());
            for (std::int64_t i = 0; i < 3; ++i) {
                auto row = run(reader->next(1));
                REQUIRE(row);
                CHECK(row->columns.front().data<std::int64_t>()[0] ==
                      (reverse ? 3 - i : i + 1));
            }
            CHECK_FALSE(run(reader->next(1)));
        }
    }

    TEST_CASE("a spool that takes a morsel after a reader ends the process" *
              doctest::skip()) {
        fresh_process::announce_abort();
        dstd::Vector<std::int64_t> a{1, 2, 3};
        spill::Spool spool(1);
        dstd::Vector<Series> cols;
        cols.push_back(Series::flat_i64(a.data(), 3));
        dftu_utils_test::ok(spool.add(std::move(cols), 3));
        auto reader = dftu_utils_test::ok(spool.reader());
        dstd::Vector<Series> more;
        more.push_back(Series::flat_i64(a.data(), 3));
        (void)spool.add(std::move(more), 3);
    }

    TEST_CASE("a spool that takes a morsel after a reader is fatal") {
        auto result = fresh_process::run(
            "a spool that takes a morsel after a reader ends the process");
        CHECK(result.aborted_with("spool: a morsel was added after a reader"));
    }

    TEST_CASE("a spool read backwards returns the morsels last first") {
        // A budget of one byte puts the first morsel in memory and the rest on
        // disk; a large one keeps all of them in memory.
        for (const std::uint64_t budget :
             {std::uint64_t{1} << 20, std::uint64_t{1}}) {
            spill::Spool spool(budget);
            for (std::int64_t m = 0; m < 5; ++m) {
                dstd::Vector<std::int64_t> a{m * 10, m * 10 + 1, m * 10 + 2};
                dstd::Vector<Series> cols;
                cols.push_back(Series::flat_i64(a.data(), 3));
                dftu_utils_test::ok(spool.add(std::move(cols), 3));
            }
            for (int pass = 0; pass < 2; ++pass) {
                auto back = dftu_utils_test::ok(spool.reverse_reader());
                dstd::Vector<std::int64_t> firsts;
                while (auto m = run(back->next(0))) {
                    REQUIRE(m->rows == 3);
                    const Series c = m->columns[0].materialize();
                    CHECK(c.data<std::int64_t>()[1] ==
                          c.data<std::int64_t>()[0] + 1);
                    firsts.push_back(c.data<std::int64_t>()[0]);
                }
                CHECK(firsts == dstd::Vector<std::int64_t>{40, 30, 20, 10, 0});
            }
        }
    }

    TEST_CASE(
        "opening a run file that blocks leaves the worker to other tasks") {
        const auto dir_owner = make_dir();
        spill::Dir& dir = *dir_owner;
        const dstd::Path path = dir.run_path(0);
        REQUIRE(::mkfifo(path.c_str(), 0600) == 0);

        // One worker: the open of a FIFO blocks until a writer appears, so the
        // second task runs only if the open handed its permit away.
        Runtime rt(1);
        std::atomic<bool> opened{false};
        std::atomic<bool> other_ran{false};
        const auto open_task = [&]() -> dftracer::utils::coro::CoroTask<void> {
            const auto r = spill::Reader::open({path, 0});
            opened.store(r.has_value());
            co_return;
        };
        const auto other_task = [&]() -> dftracer::utils::coro::CoroTask<void> {
            other_ran.store(true);
            co_return;
        };
        rt.submit(open_task(), "open");
        rt.submit(other_task(), "other");

        const auto deadline = dstd::steady_now() + std::chrono::seconds(5);
        while (!other_ran.load() && dstd::steady_now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        const bool ran_while_blocked = other_ran.load() && !opened.load();

        const int writer = ::open(path.c_str(), O_WRONLY);
        rt.wait_all();
        if (writer >= 0) ::close(writer);
        ::unlink(path.c_str());

        CHECK(ran_while_blocked);
        CHECK(opened.load());
    }
}
