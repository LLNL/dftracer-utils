// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/decimal.h>
#include <dftracer/utils/dataframe/internal/float16.h>
#include <dftracer/utils/dataframe/internal/string_reader.h>
#include <dftracer/utils/dataframe/kernels/order.h>
#include <dftracer/utils/dataframe/kernels/sort.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/algorithm.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <hwy/contrib/sort/vqsort.h>

#include <algorithm>
#include <bit>
#include <cstdint>
#include <cstring>
#include <limits>
#include <numeric>

namespace dftracer::utils::dataframe {

namespace {

// Scalar fallback for strings, nested types, and columns with nulls.
template <class T>
int cmp_numeric(const Series& v, std::int64_t a, std::int64_t b) {
    const T* d = v.data<T>();
    if (d[a] < d[b]) return -1;
    if (d[a] > d[b]) return 1;
    return 0;
}

int cmp_bool(const Series& v, std::int64_t a, std::int64_t b) {
    const std::uint8_t* bits = v.data<std::uint8_t>();
    int xa = (bits[a >> 3] >> (a & 7)) & 1;
    int xb = (bits[b >> 3] >> (b & 7)) & 1;
    return xa - xb;
}

int cmp_row(const Series& v, std::int64_t a, std::int64_t b) {
    // physical_type() routes Date32/Time32 to the Int32 case and
    // Date64/Time64/Timestamp/Duration to Int64, no case added per type;
    // narrow_varwidth_type() routes LargeString to the String case (its own
    // width is Series::string_at's concern, not this switch's).
    switch (narrow_varwidth_type(physical_type(v.type()))) {
        case TypeId::Bool:
            return cmp_bool(v, a, b);
        case TypeId::Int8:
            return cmp_numeric<std::int8_t>(v, a, b);
        case TypeId::Int16:
            return cmp_numeric<std::int16_t>(v, a, b);
        case TypeId::Int32:
            return cmp_numeric<std::int32_t>(v, a, b);
        case TypeId::Int64:
            return cmp_numeric<std::int64_t>(v, a, b);
        case TypeId::Uint8:
            return cmp_numeric<std::uint8_t>(v, a, b);
        case TypeId::Uint16:
            return cmp_numeric<std::uint16_t>(v, a, b);
        case TypeId::Uint32:
            return cmp_numeric<std::uint32_t>(v, a, b);
        case TypeId::Uint64:
            return cmp_numeric<std::uint64_t>(v, a, b);
        case TypeId::Float16: {
            const std::uint16_t* d = v.data<std::uint16_t>();
            const float fa = half_to_float(d[a]), fb = half_to_float(d[b]);
            return fa < fb ? -1 : (fa > fb ? 1 : 0);
        }
        case TypeId::Float32:
            return cmp_numeric<float>(v, a, b);
        case TypeId::Float64:
            return cmp_numeric<double>(v, a, b);
        case TypeId::String:
        case TypeId::Binary:
        case TypeId::FixedSizeBinary: {
            // read_bytes gives the row extent for both the offset-backed and
            // the fixed-width layouts.
            int c = read_bytes(v, a).compare(read_bytes(v, b));
            return c < 0 ? -1 : (c > 0 ? 1 : 0);
        }
        case TypeId::Decimal128: {
            const std::uint8_t* d = v.data<std::uint8_t>();
            return compare_decimal128(d + static_cast<std::size_t>(a) * 16,
                                      d + static_cast<std::size_t>(b) * 16);
        }
        case TypeId::Decimal256: {
            const std::uint8_t* d = v.data<std::uint8_t>();
            return compare_decimal256(d + static_cast<std::size_t>(a) * 32,
                                      d + static_cast<std::size_t>(b) * 32);
        }
        default:
            // Nested and Unknown reach no case: they have no total order, and
            // every entry point refuses them before comparing a row.
            return 0;
    }
}

Series argsort_string(const Series& v, bool descending, bool nulls_last) {
    const dftu_series* h = v.handle();
    const std::int64_t n = v.length();
    dstd::Vector<std::int64_t> idx(static_cast<std::size_t>(n));
    dstd::Vector<std::int32_t> ranks;
    std::int32_t nranks = 0;
    if (string_ranks(h, ranks, nranks)) {
        counting_order(ranks, nranks, descending, idx.data(), nulls_last);
        return Series::flat_i64(idx.data(), n);
    }
    std::iota(idx.begin(), idx.end(), 0);
    dstd::stable_sort(idx.begin(), idx.end(),
                      [&](std::int64_t a, std::int64_t b) {
                          dstd::StringView x, y;
                          const bool va = str_at(h, a, x);
                          const bool vb = str_at(h, b, y);
                          if (!va || !vb) {
                              if (!va && !vb) return false;
                              return nulls_last ? va : vb;
                          }
                          return descending ? y < x : x < y;
                      });
    return Series::flat_i64(idx.data(), n);
}

// The order of a sort: a float is ordered by compare_doubles (NaN greatest and
// equal to NaN, -0.0 equal to +0.0), which is a strict weak order; `<` is not,
// once a NaN is among the values. Every other type is ordered by cmp_row.
int cmp_sort_row(const Series& v, std::int64_t a, std::int64_t b) {
    switch (physical_type(v.type())) {
        case TypeId::Float16:
            return compare_doubles(
                static_cast<double>(half_to_float(v.data<std::uint16_t>()[a])),
                static_cast<double>(half_to_float(v.data<std::uint16_t>()[b])));
        case TypeId::Float32:
            return compare_doubles(static_cast<double>(v.data<float>()[a]),
                                   static_cast<double>(v.data<float>()[b]));
        case TypeId::Float64:
            return compare_doubles(v.data<double>()[a], v.data<double>()[b]);
        default:
            return cmp_row(v, a, b);
    }
}

Series argsort_scalar(const Series& v, bool descending, bool nulls_last) {
    if (is_string_column(*v.handle()))
        return argsort_string(v, descending, nulls_last);
    const std::int64_t n = v.length();
    dstd::Vector<std::int64_t> idx(static_cast<std::size_t>(n));
    std::iota(idx.begin(), idx.end(), 0);
    const bool has_nulls = v.null_count() > 0;
    dstd::stable_sort(idx.begin(), idx.end(),
                      [&](std::int64_t a, std::int64_t b) {
                          if (has_nulls) {
                              bool na = v.is_null(a), nb = v.is_null(b);
                              if (na || nb) {
                                  if (na && nb) return false;
                                  return nulls_last ? nb : na;
                              }
                          }
                          int c = cmp_sort_row(v, a, b);
                          return descending ? c > 0 : c < 0;
                      });
    return Series::flat_i64(idx.data(), n);
}

// SIMD fast path. Map each value to an order-preserving unsigned key (signed
// ints flip the sign bit; floats flip the sign bit, or all bits when negative),
// pack (key << width | row-index) into a wider int, and VQSort: sorting by the
// full word orders by key with the index breaking ties, so it is stable.
// Descending inverts the key bits and keeps the index ascending, stable both
// ways.

// Float bits to an order-preserving unsigned key: Michael Herf's FloatFlip,
// Radix Tricks (2001), MIT-style license, https://stereopsis.com/radix.html
// A total order on floats: every NaN is one value above +infinity, and -0.0
// is the same value as +0.0, so ties keep input order (stable) and the order
// is a valid strict weak order, which `<` over NaN is not.
std::uint32_t sortable_f32(float f) {
    if (f != f) return 0xFFFFFFFFu;
    if (f == 0.0f) f = 0.0f;
    std::uint32_t u = std::bit_cast<std::uint32_t>(f);
    return u ^ ((u >> 31) ? 0xFFFFFFFFu : 0x80000000u);
}
std::uint64_t sortable_f64(double f) {
    if (f != f) return ~0ULL;
    if (f == 0.0) f = 0.0;
    std::uint64_t u = std::bit_cast<std::uint64_t>(f);
    return u ^ ((u >> 63) ? ~0ULL : 0x8000000000000000ULL);
}

template <class At>
Series index_column(std::int64_t n, At at) {
    return Series{dftu_int64_column(n, at)};
}

// The first k of `num` words in sorted order. Both degenerate ends are kept
// away from highway's partial sort, whose non-vector fallback (every SVE
// target takes it) builds a heap of k + 1 keys: at k == num that reads and
// swaps one key past the end, and at k == 0 it heap-sorts an empty range,
// whose loop index underflows and never terminates.
template <class P>
void sort_first(P* p, std::size_t num, std::size_t k) {
    if (k == 0 || num < 2) return;
    if (k >= num)
        vqsort(p, num);
    else
        hwy::VQPartialSort(p, num, k, hwy::SortAscending());
}

// The first k of n packed words in sorted order, a run at a time: each run
// is packed into a buffer of its own size, partially sorted, and its first
// k kept; the survivors are partially sorted once more. Never holds more
// than the runs in flight plus the survivors.
template <class P, class PackFn, class IndexFn>
Series topk_packed(std::int64_t n, std::int64_t k, PackFn pack,
                   IndexFn index_of) {
    constexpr std::int64_t RUN = std::int64_t{1} << 18;
    const auto nruns = static_cast<std::size_t>((n + RUN - 1) / RUN);
    dstd::Vector<dstd::Vector<P>> cand(nruns);
    parallel_for(static_cast<std::int64_t>(nruns), 1,
                 [&](std::int64_t c0, std::int64_t c1) {
                     dstd::Vector<P> buf;
                     for (std::int64_t c = c0; c < c1; ++c) {
                         const std::int64_t lo = c * RUN;
                         const std::int64_t hi = std::min(n, lo + RUN);
                         buf.resize(static_cast<std::size_t>(hi - lo));
                         for (std::int64_t i = lo; i < hi; ++i)
                             buf[static_cast<std::size_t>(i - lo)] = pack(i);
                         const auto take =
                             static_cast<std::size_t>(std::min(k, hi - lo));
                         sort_first(buf.data(), buf.size(), take);
                         cand[static_cast<std::size_t>(c)].assign(
                             buf.begin(),
                             buf.begin() + static_cast<std::ptrdiff_t>(take));
                     }
                 });
    dstd::Vector<P> merged;
    merged.reserve(static_cast<std::size_t>(k) * nruns);
    for (const dstd::Vector<P>& part : cand)
        merged.insert(merged.end(), part.begin(), part.end());
    const std::size_t kk = std::min(static_cast<std::size_t>(k), merged.size());
    sort_first(merged.data(), merged.size(), kk);
    return index_column(static_cast<std::int64_t>(kk), [&](std::int64_t i) {
        return index_of(merged[static_cast<std::size_t>(i)]);
    });
}

// Pack 32-bit keys with the index into uint64 and (partial-)sort. `k < 0` sorts
// fully; otherwise only the first k indices are produced.
template <class KeyFn>
Series argsort_pack32(std::int64_t n, bool descending, std::int64_t k,
                      const std::int64_t* rows, KeyFn key_of) {
    auto pack = [&](std::int64_t j) {
        const std::int64_t i = rows ? rows[j] : j;
        std::uint32_t key = key_of(i);
        if (descending) key = ~key;
        return (static_cast<std::uint64_t>(key) << 32) |
               static_cast<std::uint32_t>(i);
    };
    if (k >= 0 && k < n)
        return topk_packed<std::uint64_t>(n, k, pack, [](std::uint64_t p) {
            return static_cast<std::int64_t>(static_cast<std::uint32_t>(p));
        });
    Scratch<std::uint64_t> packed(static_cast<std::size_t>(n));
    parallel_for(n, FILL_GRAIN, [&](std::int64_t b, std::int64_t e) {
        for (std::int64_t i = b; i < e; ++i)
            packed[static_cast<std::size_t>(i)] = pack(i);
    });
    // The key is the high 32 bits.
    Scratch<std::uint64_t> sorted;
    const bool done =
        n > (std::int64_t{1} << 20) && parallel_backend_installed() &&
        bucket_packed_sort(
            packed.data(), static_cast<std::size_t>(n), std::size_t{1} << 10,
            [](std::uint64_t x) { return x >> 32; }, sorted);
    if (done) {
        packed.swap(sorted);
        sorted.reset();
    } else {
        parallel_packed_sort(
            packed.data(), static_cast<std::size_t>(n),
            [](std::uint64_t a, std::uint64_t b) { return a < b; });
    }
    return index_column(n, [&](std::int64_t i) {
        return static_cast<std::int64_t>(
            static_cast<std::uint32_t>(packed[static_cast<std::size_t>(i)]));
    });
}

// Pack 64-bit keys with the index into uint128 (hi = key, lo = index).
template <class KeyFn>
Series argsort_pack64(std::int64_t n, bool descending, std::int64_t k,
                      const std::int64_t* rows, KeyFn key_of) {
    auto pack = [&](std::int64_t j) {
        const std::int64_t i = rows ? rows[j] : j;
        std::uint64_t key = key_of(i);
        if (descending) key = ~key;
        hwy::uint128_t p;
        p.hi = key;
        p.lo = static_cast<std::uint64_t>(i);
        return p;
    };
    if (k >= 0 && k < n)
        return topk_packed<hwy::uint128_t>(
            n, k, pack, [](const hwy::uint128_t& p) {
                return static_cast<std::int64_t>(p.lo);
            });
    Scratch<hwy::uint128_t> packed(static_cast<std::size_t>(n));
    parallel_for(n, FILL_GRAIN, [&](std::int64_t b, std::int64_t e) {
        for (std::int64_t i = b; i < e; ++i)
            packed[static_cast<std::size_t>(i)] = pack(i);
    });
    // The key is `hi`.
    Scratch<hwy::uint128_t> sorted;
    const bool done =
        n > (std::int64_t{1} << 20) && parallel_backend_installed() &&
        bucket_packed_sort(
            packed.data(), static_cast<std::size_t>(n), std::size_t{1} << 10,
            [](const hwy::uint128_t& x) { return x.hi; }, sorted);
    if (done) {
        packed.swap(sorted);
        sorted.reset();
    } else {
        parallel_packed_sort(
            packed.data(), static_cast<std::size_t>(n),
            [](const hwy::uint128_t& a, const hwy::uint128_t& b) {
                return a.hi < b.hi || (a.hi == b.hi && a.lo < b.lo);
            });
    }
    return index_column(n, [&](std::int64_t i) {
        return static_cast<std::int64_t>(
            packed[static_cast<std::size_t>(i)].lo);
    });
}

// The SIMD sort of the `m` rows `rows` of `v` (every row when `rows` is null).
// An invalid Series when the type is not eligible (variable-width, nested, or
// too many rows to pack). `k` is passed through: `k < 0` = full sort, else a
// partial sort of the first k.
Series argsort_keys(const Series& v, bool descending, std::int64_t k,
                    std::int64_t m, const std::int64_t* rows) {
    const std::int64_t n = v.length();
    const bool wide_index = n > std::numeric_limits<std::uint32_t>::max();

    switch (physical_type(v.type())) {
        case TypeId::Bool: {
            const std::uint8_t* b = v.data<std::uint8_t>();
            if (wide_index) return Series{};
            return argsort_pack32(m, descending, k, rows, [&](std::int64_t i) {
                return static_cast<std::uint32_t>((b[i >> 3] >> (i & 7)) & 1);
            });
        }
        case TypeId::Int8:
            if (wide_index) return Series{};
            return argsort_pack32(m, descending, k, rows, [&](std::int64_t i) {
                return static_cast<std::uint32_t>(
                    static_cast<std::uint8_t>(v.data<std::int8_t>()[i]) ^
                    0x80u);
            });
        case TypeId::Int16:
            if (wide_index) return Series{};
            return argsort_pack32(m, descending, k, rows, [&](std::int64_t i) {
                return static_cast<std::uint32_t>(
                    static_cast<std::uint16_t>(v.data<std::int16_t>()[i]) ^
                    0x8000u);
            });
        case TypeId::Int32:
            if (wide_index) return Series{};
            return argsort_pack32(m, descending, k, rows, [&](std::int64_t i) {
                return static_cast<std::uint32_t>(v.data<std::int32_t>()[i]) ^
                       0x80000000u;
            });
        case TypeId::Uint8:
            if (wide_index) return Series{};
            return argsort_pack32(m, descending, k, rows, [&](std::int64_t i) {
                return static_cast<std::uint32_t>(v.data<std::uint8_t>()[i]);
            });
        case TypeId::Uint16:
            if (wide_index) return Series{};
            return argsort_pack32(m, descending, k, rows, [&](std::int64_t i) {
                return static_cast<std::uint32_t>(v.data<std::uint16_t>()[i]);
            });
        case TypeId::Uint32:
            if (wide_index) return Series{};
            return argsort_pack32(m, descending, k, rows, [&](std::int64_t i) {
                return v.data<std::uint32_t>()[i];
            });
        case TypeId::Float32:
            if (wide_index) return Series{};
            return argsort_pack32(m, descending, k, rows, [&](std::int64_t i) {
                return sortable_f32(v.data<float>()[i]);
            });
        case TypeId::Int64:
            return argsort_pack64(m, descending, k, rows, [&](std::int64_t i) {
                return static_cast<std::uint64_t>(v.data<std::int64_t>()[i]) ^
                       0x8000000000000000ULL;
            });
        case TypeId::Uint64:
            return argsort_pack64(m, descending, k, rows, [&](std::int64_t i) {
                return v.data<std::uint64_t>()[i];
            });
        case TypeId::Float64:
            return argsort_pack64(m, descending, k, rows, [&](std::int64_t i) {
                return sortable_f64(v.data<double>()[i]);
            });
        default:
            return Series{};  // String / nested: scalar
    }
}

// Try the SIMD path; returns an invalid Series when the type/shape is not
// eligible. Rows with no value are left out of the sort and put first or last
// in their own order, as the scalar path orders them (a stable sort). `k` is
// as for argsort_keys; a partial sort only asks for `nulls_last`.
Series argsort_simd(const Series& v, bool descending, std::int64_t k,
                    bool nulls_last) {
    const std::int64_t n = v.length();
    if (v.null_count() == 0) return argsort_keys(v, descending, k, n, nullptr);
    // Only a flat column of numbers keeps its nulls in a bitmap of its own.
    if (!v.is_flat() || is_string_column(*v.handle()) ||
        !v.handle()->validity.block())
        return Series{};
    const std::uint8_t* valid_bits = v.handle()->validity.data();
    dstd::Vector<std::int64_t> valid;
    dstd::Vector<std::int64_t> nulls;
    valid.reserve(static_cast<std::size_t>(n - v.null_count()));
    nulls.reserve(static_cast<std::size_t>(v.null_count()));
    for (std::int64_t i = 0; i < n; ++i)
        ((valid_bits[i >> 3] >> (i & 7)) & 1 ? valid : nulls).push_back(i);
    Series part =
        argsort_keys(v, descending, k, static_cast<std::int64_t>(valid.size()),
                     valid.data());
    if (!part.valid()) return part;
    const std::int64_t want = k < 0 ? n : std::min(k, n);
    const std::int64_t have = part.length();
    const std::int64_t* sorted = part.data<std::int64_t>();
    dstd::Vector<std::int64_t> out(static_cast<std::size_t>(want));
    std::int64_t* o = out.data();
    const std::int64_t first_nulls =
        nulls_last ? 0
                   : std::min(want, static_cast<std::int64_t>(nulls.size()));
    std::copy_n(nulls.data(), first_nulls, o);
    o += first_nulls;
    const std::int64_t mid = std::min(want - first_nulls, have);
    std::copy_n(sorted, mid, o);
    o += mid;
    std::copy_n(nulls.data(), want - first_nulls - mid, o);
    return Series::flat_i64(out.data(), want);
}

// A chunked column, and a selection, view or constant of numbers, is read
// through its data pointer, which only a flat column has; a string column
// reads every encoding through its handle.
bool needs_flat(const Series& v) {
    return v.encoding() == Encoding::Chunked ||
           (v.encoding() != Encoding::Flat && !is_string_column(*v.handle()));
}

}  // namespace

int compare_rows(const Series& v, std::int64_t a, std::int64_t b) {
    return cmp_sort_row(v, a, b);
}

Series argsort(const Series& v, bool descending, bool nulls_last) {
    if (needs_flat(v)) return argsort(v.materialize(), descending, nulls_last);
    if (refuse_nested_value("argsort", v.type())) return Series{};
    Series simd = argsort_simd(v, descending, -1, nulls_last);
    if (simd.valid()) return simd;
    return argsort_scalar(v, descending, nulls_last);
}

Series topk_indices(const Series& v, std::int64_t k, bool largest) {
    if (needs_flat(v)) return topk_indices(v.materialize(), k, largest);
    if (refuse_nested_value("top_k", v.type())) return Series{};
    const std::int64_t n = v.length();
    k = k < 0 ? 0 : (k > n ? n : k);
    // largest -> descending key order; the first k are the k largest.
    Series simd = argsort_simd(v, largest, k, true);
    if (simd.valid()) return simd;
    Series full = argsort_scalar(v, largest, true);  // strings / nulls / nested
    const std::int64_t* idx = full.data<std::int64_t>();
    dstd::Vector<std::int64_t> head(idx, idx + k);
    return Series::flat_i64(head.data(), k);
}

}  // namespace dftracer::utils::dataframe

dftu_series* dftu_series_argsort(const dftu_series* v,
                                 std::int32_t descending) {
    return dftu_series_argsort_nulls(v, descending, 1);
}
dftu_series* dftu_series_argsort_nulls(const dftu_series* v,
                                       std::int32_t descending,
                                       std::int32_t nulls_last) {
    if (!v) return nullptr;
    if (!dftracer::utils::dataframe::is_string_column(*v))
        DFTU_FLAT_INPUT(v, dftu_series_argsort_nulls, descending, nulls_last);
    dftracer::utils::dataframe::Series col{const_cast<dftu_series*>(v)};
    dftracer::utils::dataframe::Series out =
        dftracer::utils::dataframe::argsort(col, descending != 0,
                                            nulls_last != 0);
    col.release();  // do not free the borrowed input
    return out.release();
}
