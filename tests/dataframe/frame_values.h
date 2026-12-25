// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_FRAME_VALUES_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_FRAME_VALUES_H

// Small builders and readers the frame tests share: run a lazy plan, make an
// Int64 column, read a column back as optional cells and hand a frame to the
// C ABI.

#include <dataframe/series_reprs.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <cstdint>
#include <utility>

namespace dftracer::utils::dataframe::test_types {

using I = dstd::Optional<std::int64_t>;
using S = dstd::Optional<dstd::String>;
inline const I NI = dstd::nullopt;

inline DataFrame run(coro::CoroTask<dstd::Result<DataFrame>> t) {
    return dftu_utils_test::ok(default_runtime().submit(std::move(t)).get());
}

template <class... Cols>
DataFrame frame(dstd::Vector<dstd::String> names, Cols&&... cols) {
    DataFrame out;
    out.names = dstd::make_shared_strings(names);
    (out.columns.push_back(std::forward<Cols>(cols)), ...);
    return out;
}

/// Checks each cell of `got` and `want` as text, whatever holds the columns.
inline void check_cell_texts(const DataFrame& got, const DataFrame& want) {
    REQUIRE(got.num_rows() == want.num_rows());
    REQUIRE(got.columns.size() == want.columns.size());
    for (std::size_t c = 0; c < want.columns.size(); ++c) {
        CAPTURE(want.names[c]);
        CHECK(cell_texts(got.columns[c]) == cell_texts(want.columns[c]));
    }
}

template <class Cells>
dstd::Vector<std::uint8_t> pack_bits(const Cells& set) {
    dstd::Vector<std::uint8_t> bits((set.size() + 7) / 8, 0);
    for (std::size_t i = 0; i < set.size(); ++i)
        if (set[i]) bits[i >> 3] |= static_cast<std::uint8_t>(1U << (i & 7));
    return bits;
}

/// Arrow validity bits: bit i is set when `valid[i]`.
inline dstd::Vector<std::uint8_t> bits_of(dstd::Vector<bool> valid) {
    return pack_bits(valid);
}

/// Arrow validity bits: bit i is set when `ok[i]` is non-zero.
inline dstd::Vector<std::uint8_t> bits_of(dstd::Span<const std::uint8_t> ok) {
    return pack_bits(ok);
}

/// Arrow validity bits of `v`: bit i is set when cell i holds a value.
template <class T>
dstd::Vector<std::uint8_t> validity_of(dstd::Vector<dstd::Optional<T>> v) {
    dstd::Vector<bool> valid(v.size());
    for (std::size_t i = 0; i < v.size(); ++i) valid[i] = v[i].has_value();
    return bits_of(std::move(valid));
}

/// A Bool column whose row i is true when `cells[i]` is non-zero.
template <class Cells>
Series bool_column(const Cells& cells) {
    dstd::Vector<bool> set(cells.size());
    for (std::size_t i = 0; i < cells.size(); ++i) set[i] = cells[i] != 0;
    const dstd::Vector<std::uint8_t> bits = bits_of(std::move(set));
    return Series::flat(TypeId::Bool, bits.data(),
                        static_cast<std::int64_t>(cells.size()));
}

inline Series i64s(dstd::Vector<std::int64_t> v,
                   dstd::Vector<std::uint8_t> validity = {}) {
    return Series::flat_i64(v.data(), static_cast<std::int64_t>(v.size()),
                            validity.empty() ? nullptr : validity.data());
}

inline Series f64s(dstd::Vector<double> v,
                   dstd::Vector<std::uint8_t> validity = {}) {
    return Series::flat_f64(v.data(), static_cast<std::int64_t>(v.size()),
                            validity.empty() ? nullptr : validity.data());
}

/// `values` under one index level named `name`.
inline Series labelled(Series values, Series level,
                       dstd::StringView name = "k") {
    const dstd::StringView names[] = {name};
    Series levels[] = {std::move(level)};
    return values.with_index(names, levels);
}

/// Column `name` of `df`, read flat.
inline Series materialized(const DataFrame& df, dstd::StringView name) {
    Series c = df.column(name);
    REQUIRE(c.valid());
    return c.materialize();
}

/// The cells of a flat column of `T`, null cells as nullopt.
template <class T>
dstd::Vector<dstd::Optional<T>> cells(const Series& c) {
    dstd::Vector<dstd::Optional<T>> out;
    for (std::int64_t i = 0; i < c.length(); ++i) {
        if (c.is_null(i))
            out.emplace_back(dstd::nullopt);
        else
            out.emplace_back(c.data<T>()[i]);
    }
    return out;
}

inline dstd::Vector<std::int64_t> ints(const Series& s) {
    dstd::Vector<std::int64_t> out;
    for (const std::int64_t v : s.values<std::int64_t>()) out.push_back(v);
    return out;
}

inline dstd::Vector<I> i64_col(const DataFrame& df, dstd::StringView name) {
    return cells<std::int64_t>(materialized(df, name));
}

inline dstd::Vector<dstd::Optional<double>> f64_col(const DataFrame& df,
                                                    dstd::StringView name) {
    const Series c = materialized(df, name);
    REQUIRE(c.type() == TypeId::Float64);
    return cells<double>(c);
}

inline dstd::Vector<S> texts(const Series& s) {
    dstd::Vector<S> out;
    for (std::int64_t i = 0; i < s.length(); ++i)
        out.push_back(s.is_null(i) ? dstd::nullopt
                                   : dstd::Optional<dstd::String>(
                                         dstd::String(s.string_at(i))));
    return out;
}

/// `df` with the text columns `names` made again by `make`.
inline DataFrame make_frame_with_texts(const DataFrame& df,
                                       dstd::Span<const dstd::StringView> names,
                                       Series (*make)(dstd::Span<const S>)) {
    DataFrame out = df.share();
    for (const dstd::StringView name : names)
        for (std::size_t c = 0; c < out.names.size(); ++c)
            if (out.names[c].view() == name)
                out.columns[c] = make(texts(out.columns[c].materialize()));
    return out;
}

/// The strings of row `row` of the List<String> column `name`.
inline dstd::Vector<dstd::String> str_list(const DataFrame& df,
                                           dstd::StringView name,
                                           std::int64_t row) {
    const Series c = materialized(df, name);
    REQUIRE(c.type() == TypeId::List);
    const std::int32_t* off = c.offsets();
    REQUIRE(off != nullptr);
    const Series elems = c.child(0).materialize();
    dstd::Vector<dstd::String> out;
    for (std::int32_t at = off[row]; at < off[row + 1]; ++at)
        out.emplace_back(elems.string_at(at));
    return out;
}

inline dstd::Vector<S> str_col(const DataFrame& df, dstd::StringView name) {
    return texts(materialized(df, name));
}

inline dftu_dataframe* to_abi(const DataFrame& df) {
    dstd::Vector<const char*> names;
    dstd::Vector<dftu_series*> cols;
    for (std::size_t i = 0; i < df.names.size(); ++i) {
        names.push_back(df.names[i].c_str());
        cols.push_back(df.columns[i].share().release());
    }
    return dftu_dataframe_new(names.data(), cols.data(),
                              static_cast<std::int32_t>(names.size()));
}

}  // namespace dftracer::utils::dataframe::test_types

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_FRAME_VALUES_H
