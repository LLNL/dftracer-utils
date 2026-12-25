// SPDX-License-Identifier: MIT
// VIEW columns: 16-byte Arrow views over buffers the column keeps alive,
// their constructor, readers, kernels and the spill and native writers.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN

#include <dataframe/frame_values.h>
#include <dataframe/nullable_strings.h>
#include <dataframe/selection_over.h>
#include <dataframe/string_view_put.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/frame_native.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/kernels/dictionary.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/scalar.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>

#include <cstdint>
#include <cstring>

using namespace dftracer::utils;

using namespace dftracer::utils::dataframe;

namespace {

using Row = dstd::Optional<dstd::String>;
using Rows = dstd::Vector<Row>;

struct Owner {
    dstd::Vector<std::uint8_t> views;
    dstd::Vector<dstd::String> blobs;
    dstd::Vector<std::uint8_t> validity;
    int* released = nullptr;
};

void on_release(void* ctx) {
    auto* o = static_cast<Owner*>(ctx);
    ++*o->released;
    dstd::Delete<Owner>{}(o);
}

// Long values go to blob (i % 2), so two buffers are in use.
dstd::UniquePtr<Owner> build_owner(const Rows& rows, int* released) {
    auto o = dstd::make_unique<Owner>();
    o->released = released;
    o->blobs.assign(2, dstd::String());
    o->views.assign(rows.size() * 16, 0);
    bool any_null = false;
    o->validity.assign((rows.size() + 7) / 8, 0);
    for (std::size_t i = 0; i < rows.size(); ++i) {
        if (!rows[i]) {
            any_null = true;
            continue;
        }
        o->validity[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
        const dstd::String& s = *rows[i];
        std::int32_t offset = 0;
        const std::int32_t index = static_cast<std::int32_t>(i % 2);
        if (s.size() > static_cast<std::size_t>(STRING_VIEW_INLINE_MAX)) {
            offset = static_cast<std::int32_t>(o->blobs[index].size());
            o->blobs[index] += s;
        }
        put_string_view(o->views.data() + i * 16, s, index, offset);
    }
    if (!any_null) o->validity.clear();
    return o;
}

dftu_series* make_raw(const Rows& rows, int* released,
                      TypeId type = TypeId::String) {
    auto o = build_owner(rows, released);
    const void* bufs[2] = {o->blobs[0].data(), o->blobs[1].data()};
    const std::int64_t sizes[2] = {
        static_cast<std::int64_t>(o->blobs[0].size()),
        static_cast<std::int64_t>(o->blobs[1].size())};
    Owner* raw = o.release();
    return dftu_series_new_string_view(
        static_cast<dftu_dtype>(type), raw->views.data(),
        static_cast<std::int64_t>(rows.size()),
        raw->validity.empty() ? nullptr : raw->validity.data(), bufs, sizes, 2,
        on_release, raw);
}

Series make_view(const Rows& rows, int* released) {
    Series s{make_raw(rows, released)};
    REQUIRE(s.valid());
    return s;
}

Rows rows_of(const Series& s) {
    Rows out;
    for (std::int64_t i = 0; i < s.length(); ++i)
        out.push_back(s.is_null(i) ? Row() : Row(dstd::String(s.string_at(i))));
    return out;
}

dstd::Vector<int> bits_of(const Series& mask) {
    const Series m = mask.materialize();
    dstd::Vector<int> out;
    for (std::int64_t i = 0; i < m.length(); ++i) {
        if (m.is_null(i))
            out.push_back(2);
        else
            out.push_back((m.handle()->data.data()[i >> 3] >> (i & 7)) & 1);
    }
    return out;
}

const Rows SAMPLE = {Row("short"),
                     Row("a value longer than twelve"),
                     Row(),
                     Row("pear"),
                     Row("exactly12byt"),
                     Row("exactly13byte"),
                     Row("pear"),
                     Row(""),
                     Row("zz another long value here"),
                     Row("apple")};

// A String Dictionary column of five rows over `values`, row r holding the
// value that `codes[r]` names.
Series dictionary_of(const Series& values, const std::int32_t (&codes)[5]) {
    auto* d = new dftu_series();
    d->type = TypeId::String;
    d->encoding = Encoding::Dictionary;
    d->length = 5;
    d->data = new_buffer(sizeof(codes));
    std::memcpy(writable(d->data), codes, sizeof(codes));
    d->set_child(dstd::make_shared<dftu_series>(*values.handle()));
    return Series{d};
}

}  // namespace

TEST_SUITE("string view") {
    TEST_CASE("inline and out-of-line values read back") {
        int released = 0;
        {
            Series s = make_view(SAMPLE, &released);
            CHECK(s.encoding() == Encoding::View);
            CHECK(s.type() == TypeId::String);
            CHECK(s.length() == 10);
            CHECK(s.null_count() == 1);
            CHECK(s.string_at(0) == "short");
            CHECK(s.string_at(1) == "a value longer than twelve");
            CHECK(s.string_at(4) == "exactly12byt");
            CHECK(s.string_at(5) == "exactly13byte");
            CHECK(s.string_at(7) == "");
            CHECK(s.string_at(8) == "zz another long value here");
            CHECK(s.is_null(2));
            CHECK(s.string_at(2).empty());
            CHECK(s.string_at(-1).empty());
            CHECK(s.string_at(10).empty());
            CHECK(rows_of(s) == SAMPLE);
        }
        CHECK(released == 1);
    }

    TEST_CASE("the release runs once, after the last column that uses it") {
        int released = 0;
        Series filtered;
        {
            Series s = make_view(SAMPLE, &released);
            filtered = s.filter(s.str_contains("long"));
            CHECK(filtered.encoding() == Encoding::View);
        }
        CHECK(released == 0);
        CHECK(rows_of(filtered) == Rows{Row("a value longer than twelve"),
                                        Row("zz another long value here")});
        filtered = Series();
        CHECK(released == 1);
    }

    TEST_CASE("the constructor rejects a bad column and releases once") {
        const dstd::String blob(40, 'q');
        std::uint8_t view[16];
        const void* bufs[1] = {blob.data()};
        const std::int64_t sizes[1] = {40};
        int released = 0;
        auto run = [&](dftu_dtype type, std::int64_t n, std::int32_t nb,
                       const std::int64_t* sz) {
            released = 0;
            dftu_series* s = dftu_series_new_string_view(
                type, view, n, nullptr, bufs, sz, nb,
                [](void* c) { ++*static_cast<int*>(c); }, &released);
            if (s != nullptr) dftu_series_free(s);
            return dstd::Pair<bool, int>{s != nullptr, released};
        };
        const auto S = static_cast<dftu_dtype>(TypeId::String);

        put_string_view(view, blob.substr(0, 20), 0, 0);
        CHECK(run(S, 1, 1, sizes) == dstd::Pair<bool, int>{true, 1});
        CHECK(run(static_cast<dftu_dtype>(TypeId::Int64), 1, 1, sizes) ==
              dstd::Pair<bool, int>{false, 1});
        CHECK(run(S, -1, 1, sizes) == dstd::Pair<bool, int>{false, 1});
        CHECK(run(S, 1, -1, sizes) == dstd::Pair<bool, int>{false, 1});
        const std::int64_t negative[1] = {-1};
        CHECK(run(S, 1, 1, negative) == dstd::Pair<bool, int>{false, 1});
        CHECK(run(S, 1, 0, sizes) == dstd::Pair<bool, int>{false, 1});

        put_string_view(view, blob.substr(0, 20), 2, 0);
        CHECK(run(S, 1, 1, sizes) == dstd::Pair<bool, int>{false, 1});
        put_string_view(view, blob.substr(0, 20), -1, 0);
        CHECK(run(S, 1, 1, sizes) == dstd::Pair<bool, int>{false, 1});
        put_string_view(view, blob.substr(0, 20), 0, 21);
        CHECK(run(S, 1, 1, sizes) == dstd::Pair<bool, int>{false, 1});
        put_string_view(view, blob.substr(0, 20), 0, -1);
        CHECK(run(S, 1, 1, sizes) == dstd::Pair<bool, int>{false, 1});
        const std::int32_t negative_size = -5;
        put_string_view(view, blob.substr(0, 20), 0, 0);
        std::memcpy(view, &negative_size, 4);
        CHECK(run(S, 1, 1, sizes) == dstd::Pair<bool, int>{false, 1});
    }

    TEST_CASE("a null row's view is not checked") {
        std::uint8_t view[16] = {};
        const std::int32_t size = 99;
        std::memcpy(view, &size, 4);
        const std::uint8_t validity[1] = {0};
        int released = 0;
        dftu_series* s = dftu_series_new_string_view(
            static_cast<dftu_dtype>(TypeId::String), view, 1, validity, nullptr,
            nullptr, 0, [](void* c) { ++*static_cast<int*>(c); }, &released);
        REQUIRE(s != nullptr);
        CHECK(dftu_series_is_null(s, 0) == 1);
        dftu_series_free(s);
        CHECK(released == 1);
    }

    TEST_CASE("a Binary view column reads and materializes as Binary") {
        int released = 0;
        Series s{make_raw(SAMPLE, &released, TypeId::Binary)};
        REQUIRE(s.valid());
        CHECK(s.type() == TypeId::Binary);
        const Series flat = s.materialize();
        CHECK(flat.type() == TypeId::Binary);
        CHECK(rows_of(flat) == SAMPLE);
    }

    TEST_CASE("materialize gives the flat column with the same rows") {
        int released = 0;
        const Series s = make_view(SAMPLE, &released);
        const Series flat = s.materialize();
        CHECK(flat.encoding() == Encoding::Flat);
        CHECK(flat.type() == TypeId::String);
        CHECK(flat.null_count() == 1);
        CHECK(rows_of(flat) == SAMPLE);
        const Series empty = make_view({}, &released).materialize();
        CHECK(empty.length() == 0);
        CHECK(empty.encoding() == Encoding::Flat);
    }

    TEST_CASE("buffer_bytes counts the views, validity and each blob once") {
        int released = 0;
        const Series s = make_view(SAMPLE, &released);
        std::int64_t expected = 10 * 16 + 2;
        for (const auto& b : *s.handle()->blobs)
            expected += static_cast<std::int64_t>(b.size());
        CHECK(dftu_series_buffer_bytes(s.handle()) == expected);
        const Series filtered = s.filter(s.str_contains("long"));
        CHECK(dftu_series_buffer_bytes(filtered.handle()) ==
              2 * 16 + 1 + (expected - 10 * 16 - 2));
    }

    TEST_CASE("a dictionary over a view column reads and materializes") {
        int released = 0;
        const Rows values = {Row("short"), Row("a value longer than twelve"),
                             Row("pear")};
        Series base = make_view(values, &released);
        const std::int32_t codes[5] = {1, 0, 2, 1, 1};
        Series dict = dictionary_of(base, codes);
        const Rows expected = {values[1], values[0], values[2], values[1],
                               values[1]};
        CHECK(rows_of(dict) == expected);
        CHECK(rows_of(dict.materialize()) == expected);
        CHECK(bits_of(dict.str_contains("long")) ==
              dstd::Vector<int>{1, 0, 0, 1, 1});
        CHECK(bits_of(dict.str_eq("pear")) == dstd::Vector<int>{0, 0, 1, 0, 0});
    }

    TEST_CASE("normalize, translate and wrap read a view and a dictionary") {
        int released = 0;
        const Rows values = {
            Row("cafe\xCC\x81 au lait, a value longer than 12"), Row(),
            Row("\xEF\xAC\x81sh and chips"), Row("bad \xFF byte")};
        const Series view = make_view(values, &released);
        const std::int32_t codes[5] = {2, 0, 1, 3, 0};
        const Series dict = dictionary_of(view, codes);
        const Series from = Series::strings(
            dftu_utils_test::span_of<dstd::StringView>({"a", "\xC3\xA9"}));
        const Series to = Series::strings(
            dftu_utils_test::span_of<dstd::StringView>({"A", "e"}));
        for (const Series* in : {&view, &dict}) {
            const Series ref = strings_with_nulls(rows_of(in->materialize()));
            CHECK(rows_of(in->str_normalize(DFTU_NORM_NFKC)) ==
                  rows_of(ref.str_normalize(DFTU_NORM_NFKC)));
            CHECK(rows_of(in->str_translate(from, to)) ==
                  rows_of(ref.str_translate(from, to)));
            CHECK(rows_of(in->str_wrap(8, 31)) == rows_of(ref.str_wrap(8, 31)));
        }
        const Rows nfc = rows_of(view.str_normalize(DFTU_NORM_NFC));
        CHECK(nfc[0] == Row("caf\xC3\xA9 au lait, a value longer than 12"));
        CHECK_FALSE(nfc[1].has_value());
        CHECK_FALSE(nfc[3].has_value());
    }

    TEST_CASE("a selection over a view column reads and materializes") {
        int released = 0;
        Series base = make_view(SAMPLE, &released);
        const std::int64_t idx[4] = {8, -1, 3, 1};
        Series sel = selection_over(base, idx);
        const Rows expected = {SAMPLE[8], Row(), SAMPLE[3], SAMPLE[1]};
        CHECK(rows_of(sel) == expected);
        CHECK(rows_of(sel.materialize()) == expected);
        CHECK(sel.null_count() == 1);
    }
}

TEST_SUITE("string view frame filter") {
    TEST_CASE("a filter view of view text keeps a JSON mark when gathered") {
        int released = 0;
        {
            Series s = make_view(SAMPLE, &released);
            const std::int64_t idx[] = {0, 3, 8};
            const Series pos = Series::flat_i64(idx, 3);
            const Series cols[] = {s.share()};
            dstd::Vector<Series> views =
                select_rows(dstd::Span<const Series>(cols, 1), pos);
            REQUIRE(views[0].encoding() == Encoding::Selection);
            const Series marked = views[0].as_json();
            REQUIRE(marked.valid());
            const Series rows = view_rows(marked);
            CHECK(rows.encoding() == Encoding::View);
            CHECK(rows.is_json());
            CHECK(marked.materialize().is_json());
            CHECK(rows_of(rows) == Rows{SAMPLE[0], SAMPLE[3], SAMPLE[8]});
        }
        CHECK(released == 1);
    }
}

TEST_SUITE("string view kernels match the flat column") {
    struct Pair {
        int released = 0;
        Series view;
        Series flat;
        Pair()
            : view(make_view(SAMPLE, &released)),
              flat(strings_with_nulls(SAMPLE)) {}
    };

    TEST_CASE("compare, string predicates, filter and take") {
        Pair p;
        for (CmpOp op : {CmpOp::Eq, CmpOp::Ne})
            CHECK(bits_of(p.view.compare(op, str("pear"))) ==
                  bits_of(p.flat.compare(op, str("pear"))));
        const Series pivot = strings_with_nulls(Rows(10, Row("pear")));
        for (CmpOp op : {CmpOp::Lt, CmpOp::Ge}) {
            const auto code = static_cast<dftu_cmp_op>(op);
            const Series on_view{dftu_series_compare_series(
                p.view.handle(), pivot.handle(), code)};
            const Series on_flat{dftu_series_compare_series(
                p.flat.handle(), pivot.handle(), code)};
            REQUIRE(on_view.valid());
            REQUIRE(on_flat.valid());
            CHECK(bits_of(on_view) == bits_of(on_flat));
        }
        CHECK(bits_of(p.view.str_contains("long")) ==
              bits_of(p.flat.str_contains("long")));
        CHECK(bits_of(p.view.str_starts_with("exactly")) ==
              bits_of(p.flat.str_starts_with("exactly")));
        CHECK(bits_of(p.view.str_eq("exactly13byte")) ==
              bits_of(p.flat.str_eq("exactly13byte")));
        const Series mask = p.flat.str_contains("e");
        CHECK(rows_of(p.view.filter(mask)) == rows_of(p.flat.filter(mask)));
        const dstd::Vector<std::int64_t> idx = {9, 1, 2, 2, 0, 8};
        CHECK(rows_of(p.view.take(idx)) == rows_of(p.flat.take(idx)));
        const dstd::Vector<std::int64_t> with_null = {3, -1, 1};
        CHECK(rows_of(p.view.take(with_null)) ==
              rows_of(p.flat.take(with_null)));
    }

    TEST_CASE("sort, argsort and unique") {
        Pair p;
        CHECK(rows_of(p.view.sort()) == rows_of(p.flat.sort()));
        CHECK(rows_of(p.view.sort(true)) == rows_of(p.flat.sort(true)));
        dstd::Vector<std::int64_t> order;
        const Series a = p.view.argsort();
        for (std::int64_t i = 0; i < a.length(); ++i)
            order.push_back(a.data<std::int64_t>()[i]);
        CHECK(rows_of(p.view.take(order)) == rows_of(p.flat.sort()));
        CHECK(rows_of(p.view.unique().sort()) ==
              rows_of(p.flat.unique().sort()));
    }

    TEST_CASE("group_by count and join on the string key") {
        Pair p;
        dstd::Vector<std::int64_t> v(10);
        for (std::int64_t i = 0; i < 10; ++i)
            v[static_cast<std::size_t>(i)] = i;
        auto frame = [&](const Series& key) {
            DataFrame f;
            f.names = dstd::make_shared_strings({"k", "v"});
            f.columns.push_back(key.share());
            f.columns.push_back(Series::flat_i64(v.data(), 10));
            return f;
        };
        auto counts = [&](const Series& key) {
            DataFrame g = dftu_utils_test::ok(frame(key).group_by(
                dstd::String("k"),
                dftu_utils_test::span_of<dftracer::utils::dataframe::GroupAgg>(
                    {GroupAgg{Agg::Count, "v", "n"}})));
            g = dftu_utils_test::ok(g.sort_by("k"));
            dstd::Vector<dstd::Pair<Row, std::int64_t>> out;
            const Series k = g.column("k");
            const Series n = g.column("n").materialize();
            for (std::int64_t i = 0; i < g.num_rows(); ++i)
                out.emplace_back(rows_of(k)[static_cast<std::size_t>(i)],
                                 n.data<std::int64_t>()[i]);
            return out;
        };
        CHECK(counts(p.view) == counts(p.flat));

        DataFrame right = test_types::frame(
            {"k", "w"},
            Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                {"pear", "short", "zz another long value here"})));
        const std::int64_t w[3] = {10, 20, 30};
        right.columns.push_back(Series::flat_i64(w, 3));
        const DataFrame jv = dftu_utils_test::ok(frame(p.view).join(
            right, dftu_utils_test::span_of<dstd::String>({"k"})));
        const DataFrame jf = dftu_utils_test::ok(frame(p.flat).join(
            right, dftu_utils_test::span_of<dstd::String>({"k"})));
        REQUIRE(jv.num_rows() == jf.num_rows());
        CHECK(jv.num_rows() == 4);
        for (std::int64_t i = 0; i < jv.num_rows(); ++i) {
            CHECK(jv.column("v").materialize().data<std::int64_t>()[i] ==
                  jf.column("v").materialize().data<std::int64_t>()[i]);
            CHECK(jv.column("w").materialize().data<std::int64_t>()[i] ==
                  jf.column("w").materialize().data<std::int64_t>()[i]);
        }
        int released = 0;
        DataFrame left_flat = frame(p.flat);
        DataFrame right_view = test_types::frame(
            {"k", "w"},
            Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                {"pear", "short", "zz another long value here"})),
            Series::flat_i64(w, 3));
        right_view.columns[0] = make_view(
            {Row("pear"), Row("short"), Row("zz another long value here")},
            &released);
        const DataFrame jw = dftu_utils_test::ok(left_flat.join(
            right_view, dftu_utils_test::span_of<dstd::String>({"k"})));
        CHECK(rows_of(jw.column("k")) == rows_of(jf.column("k")));
        CHECK(jw.num_rows() == 4);
    }

    TEST_CASE("concat of two view parts and of a view with a flat part") {
        Pair p;
        int released = 0;
        const Rows other = {Row("tail"), Row(), Row("a third long value here")};
        const Series other_view = make_view(other, &released);
        const Series other_flat = strings_with_nulls(other);
        Rows both = SAMPLE;
        both.insert(both.end(), other.begin(), other.end());

        CHECK(rows_of(dftu_utils_test::ok(
                  concat_columns(dftu_utils_test::span_of<
                                 const dftracer::utils::dataframe::Series*>(
                      {&p.view, &other_view})))) == both);
        CHECK(rows_of(dftu_utils_test::ok(
                  concat_columns(dftu_utils_test::span_of<
                                 const dftracer::utils::dataframe::Series*>(
                      {&p.view, &other_flat})))) == both);
        CHECK(rows_of(dftu_utils_test::ok(
                  concat_columns(dftu_utils_test::span_of<
                                 const dftracer::utils::dataframe::Series*>(
                      {&p.flat, &other_view})))) == both);
        CHECK(rows_of(dftu_utils_test::ok(
                  concat_columns(dftu_utils_test::span_of<
                                 const dftracer::utils::dataframe::Series*>(
                      {&p.flat, &other_flat})))) == both);
    }
}

TEST_SUITE("string view writers") {
    TEST_CASE("spill writes a view column as values") {
        int released = 0;
        const Series s = make_view(SAMPLE, &released);
        dstd::String bytes;
        dftu_utils_test::ok(spill::put_series(bytes, s));
        const auto* p = reinterpret_cast<const std::uint8_t*>(bytes.data());
        const Series back =
            dftu_utils_test::ok(spill::get_series(p, p + bytes.size()));
        REQUIRE(back.valid());
        CHECK(back.encoding() == Encoding::Flat);
        CHECK(rows_of(back) == SAMPLE);
        dstd::Vector<Series> cols;
        cols.push_back(s.share());
        CHECK(spill::columns_bytes(cols) > 10 * 16);
    }

    TEST_CASE("a native frame writes a view column as values") {
        int released = 0;
        DataFrame f = test_types::frame({"s"}, make_view(SAMPLE, &released));
        const auto back =
            frame_from_native(dftu_utils_test::ok(frame_to_native(f)));
        REQUIRE(back);
        CHECK(back->columns[0].encoding() == Encoding::Flat);
        CHECK(back->columns[0].type() == TypeId::String);
        CHECK(rows_of(back->columns[0]) == SAMPLE);
    }
}

namespace {

Series make_large(const Rows& rows, bool binary = false) {
    auto* w = new dftu_series();
    w->type = binary ? TypeId::LargeBinary : TypeId::LargeString;
    w->encoding = Encoding::Flat;
    w->length = static_cast<std::int64_t>(rows.size());
    w->offsets = new_buffer((rows.size() + 1) * sizeof(std::int64_t));
    dstd::String bytes;
    dstd::Vector<std::uint8_t> valid((rows.size() + 7) / 8, 0);
    auto* off = reinterpret_cast<std::int64_t*>(writable(w->offsets));
    off[0] = 0;
    for (std::size_t i = 0; i < rows.size(); ++i) {
        if (rows[i]) {
            bytes += *rows[i];
            valid[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
        } else {
            ++w->null_count;
        }
        off[i + 1] = static_cast<std::int64_t>(bytes.size());
    }
    w->data = new_buffer(bytes.size());
    if (!bytes.empty())
        std::memcpy(writable(w->data), bytes.data(), bytes.size());
    if (w->null_count > 0) {
        w->validity = new_buffer(valid.size());
        std::memcpy(writable(w->validity), valid.data(), valid.size());
    }
    return Series{w};
}

bool blobs_hold(const Series& s, const BufferView& b) {
    for (const auto& x : *s.handle()->blobs)
        if (x.data() == b.data()) return true;
    return false;
}

Rows join(std::initializer_list<Rows> parts) {
    Rows out;
    for (const Rows& p : parts) out.insert(out.end(), p.begin(), p.end());
    return out;
}

}  // namespace

TEST_SUITE("string view concat") {
    TEST_CASE("flat, view and dictionary parts concatenate without copying") {
        int released = 0;
        const Rows flat_rows = {Row("a flat value over twelve"), Row(),
                                Row("f")};
        const Rows dict_rows = {Row("a dictionary value over twelve"), Row("d"),
                                Row("d")};
        Series f = strings_with_nulls(flat_rows);
        Series v = make_view(SAMPLE, &released);
        Series d = strings_with_nulls(dict_rows).dictionary_encode();
        REQUIRE(d.encoding() == Encoding::Dictionary);
        Series out = dftu_utils_test::ok(concat_columns(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&f, &v, &d})));
        CHECK(out.encoding() == Encoding::View);
        CHECK(out.type() == TypeId::String);
        CHECK(out.length() == 16);
        CHECK(out.null_count() == 2);
        CHECK(rows_of(out) == join({flat_rows, SAMPLE, dict_rows}));
        CHECK(blobs_hold(out, f.handle()->data));
        CHECK(blobs_hold(out, d.handle()->child()->data));
        for (const auto& b : *v.handle()->blobs) CHECK(blobs_hold(out, b));
        CHECK(out.handle()->blobs->size() == 4);
        v = Series();
        CHECK(released == 0);
        out = Series();
        CHECK(released == 1);
    }

    TEST_CASE("view parts remap buffer indexes and dedupe shared buffers") {
        int r1 = 0, r2 = 0;
        Series a = make_view(SAMPLE, &r1);
        Series b = make_view(SAMPLE, &r2);
        Series out = dftu_utils_test::ok(concat_columns(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&a, &b, &a})));
        CHECK(out.handle()->blobs->size() == 4);
        CHECK(rows_of(out) == join({SAMPLE, SAMPLE, SAMPLE}));
        CHECK(rows_of(out.materialize()) == join({SAMPLE, SAMPLE, SAMPLE}));
    }

    TEST_CASE("a selection part resolves its rows and nulls") {
        int released = 0;
        Series base = make_view(SAMPLE, &released);
        Series sel = selection_over(base, {8, -1, 3, 1});
        Series f = strings_with_nulls({Row("tail")});
        Series out = dftu_utils_test::ok(concat_columns(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&sel, &f})));
        CHECK(out.encoding() == Encoding::View);
        CHECK(rows_of(out) ==
              Rows{SAMPLE[8], Row(), SAMPLE[3], SAMPLE[1], Row("tail")});
        CHECK(out.null_count() == 1);
    }

    TEST_CASE("nulls of each layout survive at unaligned part seams") {
        int released = 0;
        const Rows a = {Row(), Row("x"), Row("long value number one")};
        const Rows b = {Row("y"), Row(), Row()};
        Series fa = strings_with_nulls(a);
        Series vb = make_view(b, &released);
        Series dc = strings_with_nulls({Row("p"), Row()}).dictionary_encode();
        Series out = dftu_utils_test::ok(concat_columns(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&fa, &vb, &dc})));
        CHECK(rows_of(out) == join({a, b, rows_of(dc)}));
        CHECK(out.null_count() == 4);
    }

    TEST_CASE("all dictionary parts with view children give one dictionary") {
        int released = 0;
        Series v1 =
            make_view({Row("alpha"), Row("a long distinct value"), Row("beta")},
                      &released);
        const std::int32_t c1[] = {0, 1, 2, 1};
        Series d1 = dictionary_from_codes(c1, Series(v1.share()), nullptr);
        Series d2 =
            strings_with_nulls({Row("beta"), Row("a long distinct value"),
                                Row("gamma"), Row("beta")})
                .dictionary_encode();
        Series out = dftu_utils_test::ok(concat_columns(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&d1, &d2})));
        CHECK(out.encoding() == Encoding::Dictionary);
        CHECK(out.handle()->child()->encoding == Encoding::View);
        CHECK(out.handle()->child()->length == 4);
        CHECK(rows_of(out) == Rows{Row("alpha"), Row("a long distinct value"),
                                   Row("beta"), Row("a long distinct value"),
                                   Row("beta"), Row("a long distinct value"),
                                   Row("gamma"), Row("beta")});
    }

    TEST_CASE("dictionary parts with nulls keep them") {
        const std::int32_t codes[] = {0, 1, 0};
        const std::uint8_t valid = 0x05;
        Series a = dictionary_from_codes(
            codes,
            strings_with_nulls({Row("p"), Row("a long value past twelve")}),
            &valid);
        Series v = strings_with_nulls({Row("q")}).dictionary_encode();
        Series out = dftu_utils_test::ok(concat_columns(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&a, &v})));
        CHECK(out.encoding() == Encoding::Dictionary);
        CHECK(rows_of(out) == Rows{Row("p"), Row(), Row("p"), Row("q")});
    }

    TEST_CASE("JSON parts keep the flag") {
        int released = 0;
        Series a =
            strings_with_nulls({Row("\"a long json string value\""), Row("1")})
                .as_json();
        Series b =
            make_view({Row("{\"k\":\"a long json object value\"}")}, &released)
                .as_json();
        Series out = dftu_utils_test::ok(concat_columns(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&a, &b})));
        CHECK(out.is_json());
        CHECK(out.encoding() == Encoding::View);
        CHECK(rows_of(out) ==
              Rows{Row("\"a long json string value\""), Row("1"),
                   Row("{\"k\":\"a long json object value\"}")});
    }

    TEST_CASE("LargeString and LargeBinary parts keep the type as views") {
        const Rows rows = {Row("wide value longer than twelve"), Row(),
                           Row("w")};
        Series w = make_large(rows);
        Series f = strings_with_nulls({Row("narrow")});
        Series out = dftu_utils_test::ok(concat_columns(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&w, &f})));
        CHECK(out.type() == TypeId::LargeString);
        CHECK(out.encoding() == Encoding::View);
        CHECK(blobs_hold(out, w.handle()->data));
        CHECK(rows_of(out) == join({rows, Rows{Row("narrow")}}));

        Series wb = make_large(rows, true);
        Series bin = dftu_utils_test::ok(concat_columns(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&wb, &wb})));
        CHECK(bin.type() == TypeId::LargeBinary);
        CHECK(bin.encoding() == Encoding::View);
        CHECK(bin.length() == 6);
        CHECK(bin.null_count() == 2);
        CHECK(dstd::String(bin.string_at(3)) == *rows[0]);
    }

    TEST_CASE("empty and single parts") {
        Series e = strings_with_nulls({});
        Series a =
            strings_with_nulls({Row("one"), Row("a value over twelve bytes")});
        Series out = dftu_utils_test::ok(concat_columns(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&e, &a, &e})));
        CHECK(out.encoding() == Encoding::View);
        CHECK(rows_of(out) == rows_of(a));
        Series none = dftu_utils_test::ok(concat_columns(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&e, &e})));
        CHECK(none.length() == 0);
        CHECK(none.null_count() == 0);
        Series one = dftu_utils_test::ok(concat_columns(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&a})));
        CHECK(rows_of(one) == rows_of(a));
    }

    TEST_CASE("a concat result filters and concatenates again") {
        Series a =
            strings_with_nulls({Row("keep this long value"), Row("drop")});
        Series b = strings_with_nulls({Row("keep that long value")});
        Series once = dftu_utils_test::ok(concat_columns(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&a, &b})));
        Series twice = dftu_utils_test::ok(concat_columns(
            dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
                {&once, &a})));
        CHECK(rows_of(twice) == Rows{Row("keep this long value"), Row("drop"),
                                     Row("keep that long value"),
                                     Row("keep this long value"), Row("drop")});
        Series kept = twice.filter(twice.str_contains("keep"));
        CHECK(kept.length() == 3);
    }
}
