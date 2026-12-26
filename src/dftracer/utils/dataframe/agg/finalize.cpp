// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/decimal_arith.h>
#include <dftracer/utils/dataframe/internal/float16.h>
#include <dftracer/utils/dataframe/internal/quantile_lerp.h>
#include <dftracer/utils/dataframe/kernels/stats.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <bit>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <set>
#include <string>
#include <utility>

namespace dftracer::utils::dataframe {

namespace {

// One group's occupancy scalars from its endpoint delta-map. Reproduces
// view_aggregate.cpp occupancy_summary byte-for-byte: busy is the exact
// interval union (depth-sweep over sorted deltas), active the peak depth, span
// the makespan, total the raw sum(dur).
struct OccResult {
    std::uint64_t busy = 0;
    std::uint64_t active = 0;
    std::uint64_t total = 0;
    std::uint64_t span = 0;
};

OccResult occ_summarize(
    const dstd::HashMap<std::uint64_t, std::int64_t>& deltas,
    std::uint64_t total, std::uint64_t ts, std::uint64_t te) {
    OccResult o;
    o.total = total;
    o.span = te > ts ? te - ts : 0;
    if (deltas.empty()) return o;
    dstd::Vector<dstd::Pair<std::uint64_t, std::int64_t>> pts = deltas.values();
    std::sort(pts.begin(), pts.end(),
              [](const auto& x, const auto& y) { return x.first < y.first; });
    std::int64_t depth = 0;
    std::uint64_t last = 0, busy = 0, peak = 0;
    bool started = false;
    for (const auto& [t, dlt] : pts) {
        if (started && depth > 0) busy += t - last;
        depth += dlt;
        if (depth > 0 && static_cast<std::uint64_t>(depth) > peak)
            peak = static_cast<std::uint64_t>(depth);
        last = t;
        started = true;
    }
    o.busy = busy;
    o.active = peak;
    return o;
}

// KMV (bottom-k min-hash) distinct estimate: (k-1) / u_max, where u_max is the
// largest kept hash normalized to [0, 1). Exact (the kept count) while fewer
// than k distinct hashes have been seen.
//
// Bar-Yossef, Jayram, Kumar, Sivakumar, Trevisan, "Counting Distinct Elements
// in a Data Stream", RANDOM 2002.
double kmv_estimate(const KmvMap& m, std::size_t k) {
    if (k < 2 || m.size() < k) return static_cast<double>(m.size());
    const double u_max =
        static_cast<double>(m.rbegin()->first) / std::ldexp(1.0, 64);
    if (!(u_max > 0.0)) return static_cast<double>(m.size());
    return static_cast<double>(k - 1) / u_max;
}

// Time32/Time64/Timestamp/Duration group key column. Series::flat has no
// parametric constructor, so this builds the dftu_series directly to carry
// the source's own time_unit (and, for Timestamp, timezone).
Series flat_temporal(TypeId type, TimeUnit unit, dstd::StringView timezone,
                     const void* data, std::int64_t n,
                     const std::uint8_t* validity = nullptr) {
    auto* col = new dftu_series();
    col->type = type;
    col->encoding = Encoding::Flat;
    col->length = n;
    col->set_time_unit(unit);
    if (type == TypeId::Timestamp) col->set_timezone(timezone);
    const std::size_t bytes = buffer_bytes(type, n);
    col->data = copy_buffer(data, bytes);
    if (validity != nullptr) {
        col->validity = copy_bitmap(validity, n);
        for (std::int64_t i = 0; i < n; ++i)
            if ((validity[i >> 3] & (1u << (i & 7))) == 0) ++col->null_count;
    }
    return Series{col};
}

// The aggregate column of a temporal output type from per-group I64 values:
// Date32 and Time32 narrow to 32 bits, the rest keep 64.
Series temporal_column(const DataType& t, dstd::Span<const std::int64_t> v,
                       const std::uint8_t* validity) {
    const std::int64_t n = static_cast<std::int64_t>(v.size());
    if (t.id == TypeId::Date32 || t.id == TypeId::Time32) {
        dstd::Vector<std::int32_t> narrow(v.size());
        for (std::size_t i = 0; i < v.size(); ++i)
            narrow[i] = static_cast<std::int32_t>(v[i]);
        return flat_temporal(t.id, t.time_unit(), dstd::String(t.timezone()),
                             narrow.data(), n, validity);
    }
    return flat_temporal(t.id, t.time_unit(), dstd::String(t.timezone()),
                         v.data(), n, validity);
}

// The value column of field `fi` as agg_output_type sees it.
DataType field_data_type(const AggState& st, int fi) {
    if (fi < 0) return scalar(TypeId::Unknown);
    const std::size_t i = static_cast<std::size_t>(fi);
    const TypeId id =
        i < st.field_type.size() ? st.field_type[i] : TypeId::Unknown;
    const TimeUnit unit =
        i < st.field_time_unit.size() ? st.field_time_unit[i] : TimeUnit::Micro;
    DataType dt = scalar(id);
    if (id == TypeId::Timestamp || id == TypeId::Duration ||
        id == TypeId::Time32 || id == TypeId::Time64)
        dt.set_time_unit(unit);
    if (id == TypeId::Timestamp)
        dt.set_timezone(i < st.field_timezone.size() ? st.field_timezone[i]
                                                     : dstd::String());
    return dt;
}

// A String/Binary (32-bit offset) group key column: skey_cols already holds
// each group's raw bytes. Series::strings hardcodes TypeId::String, so a
// Binary key is built directly, mirroring wide_bytes_key below.
Series bytes_key(TypeId type, dstd::Span<const dstd::String> values) {
    auto* col = new dftu_series();
    col->type = type;
    col->encoding = Encoding::Flat;
    col->length = static_cast<std::int64_t>(values.size());
    std::size_t total = 0;
    for (const dstd::String& v : values) total += v.size();
    Series::check_string_bytes(total);
    col->offsets = new_buffer((values.size() + 1) * sizeof(std::int32_t));
    auto* off = reinterpret_cast<std::int32_t*>(writable(col->offsets));
    col->data = new_buffer(total);
    std::uint8_t* at = writable(col->data);
    off[0] = 0;
    std::size_t end = 0;
    for (std::size_t i = 0; i < values.size(); ++i) {
        if (!values[i].empty())
            std::memcpy(at + end, values[i].data(), values[i].size());
        end += values[i].size();
        off[i + 1] = static_cast<std::int32_t>(end);
    }
    return Series{col};
}

// A LargeString/LargeBinary group key column: skey_cols already holds each
// group's raw bytes (its distinct value). dftu_series_new_string only builds
// the 32-bit offset String/Binary pair, so this is built directly, mirroring
// flat_temporal above.
Series wide_bytes_key(TypeId type, dstd::Span<const dstd::String> values) {
    auto* col = new dftu_series();
    col->type = type;
    col->encoding = Encoding::Flat;
    col->length = static_cast<std::int64_t>(values.size());
    std::size_t total = 0;
    for (const dstd::String& v : values) total += v.size();
    col->offsets = new_buffer((values.size() + 1) * sizeof(std::int64_t));
    auto* off = reinterpret_cast<std::int64_t*>(writable(col->offsets));
    col->data = new_buffer(total);
    std::uint8_t* at = writable(col->data);
    off[0] = 0;
    std::size_t end = 0;
    for (std::size_t i = 0; i < values.size(); ++i) {
        if (!values[i].empty())
            std::memcpy(at + end, values[i].data(), values[i].size());
        end += values[i].size();
        off[i + 1] = static_cast<std::int64_t>(end);
    }
    return Series{col};
}

// A FixedSizeBinary/Decimal128/Decimal256 group key column: each group's
// value is already `key_byte_width` raw bytes in skey_cols. dftu_series_
// new_flat validates via byte_width(type), which is 0 for FixedSizeBinary
// (its width is a DataType parameter, not a per-TypeId constant), so this is
// built directly; see kernels/group_by.cpp's build_groups for the same
// shape.
Series bytes_flat_key(TypeId type, std::int32_t fixed_size,
                      std::int32_t decimal_precision,
                      std::int32_t decimal_scale,
                      dstd::Span<const dstd::String> values) {
    auto* col = new dftu_series();
    col->type = type;
    col->encoding = Encoding::Flat;
    col->length = static_cast<std::int64_t>(values.size());
    col->set_fixed_size(fixed_size);
    col->set_decimal(decimal_precision, decimal_scale);
    // A null key group holds no bytes; it still takes its slot of zeros so
    // the groups after it stay at their own offsets.
    const std::size_t width = static_cast<std::size_t>(fixed_size);
    std::size_t total = 0;
    for (const dstd::String& v : values) total += std::max(v.size(), width);
    col->data = new_buffer(total);
    std::uint8_t* at = writable(col->data);
    for (const dstd::String& v : values) {
        if (!v.empty()) std::memcpy(at, v.data(), v.size());
        if (v.size() < width) std::memset(at + v.size(), 0, width - v.size());
        at += std::max(v.size(), width);
    }
    return Series{col};
}

// A FLAT text column of `type` (String, Binary or their Large forms) from
// `values`, the text written once in place; a null row (bit 0 of `validity`)
// holds no bytes.
Series text_column(TypeId type, dstd::Span<const dstd::StringView> values,
                   const std::uint8_t* validity) {
    const bool wide =
        type == TypeId::LargeString || type == TypeId::LargeBinary;
    const std::size_t n = values.size();
    auto valid = [&](std::size_t i) {
        return !validity || ((validity[i >> 3] >> (i & 7)) & 1u) != 0;
    };
    std::size_t total = 0;
    for (std::size_t i = 0; i < n; ++i)
        if (valid(i)) total += values[i].size();
    if (!wide) Series::check_string_bytes(total);
    auto* col = new dftu_series();
    col->type = type;
    col->encoding = Encoding::Flat;
    col->length = static_cast<std::int64_t>(n);
    col->offsets = new_buffer(
        (n + 1) * (wide ? sizeof(std::int64_t) : sizeof(std::int32_t)));
    std::uint8_t* off = writable(col->offsets);
    col->data = new_buffer(total);
    std::uint8_t* at = writable(col->data);
    auto set_off = [&](std::size_t i, std::size_t end) {
        if (wide)
            reinterpret_cast<std::int64_t*>(off)[i] =
                static_cast<std::int64_t>(end);
        else
            reinterpret_cast<std::int32_t*>(off)[i] =
                static_cast<std::int32_t>(end);
    };
    set_off(0, 0);
    std::size_t end = 0;
    for (std::size_t i = 0; i < n; ++i) {
        if (valid(i) && !values[i].empty()) {
            std::memcpy(at + end, values[i].data(), values[i].size());
            end += values[i].size();
        }
        set_off(i + 1, end);
    }
    if (validity) {
        const std::size_t bytes = (n + 7) / 8;
        col->validity = new_buffer(bytes);
        std::memcpy(writable(col->validity), validity, bytes);
        std::int64_t set = 0;
        for (std::size_t i = 0; i < n; ++i) set += valid(i) ? 1 : 0;
        col->null_count = static_cast<std::int64_t>(n) - set;
    }
    return Series{col};
}

// The sets of spec `s` as one String column, each group's members sorted
// and joined by AGG_SET_SEP, the text written once in place.
Series set_text_column(const AggState& st, std::size_t s, std::int64_t ng) {
    const int slot = st.spec_set[s];
    const auto groups = static_cast<std::size_t>(ng);
    auto set_of = [&](std::size_t g) -> const AggState::StringSet& {
        return st.sets[g * st.n_set + static_cast<std::size_t>(slot)];
    };
    // The joined length takes no order: the members and a separator between
    // each two.
    std::size_t total = 0;
    for (std::size_t g = 0; g < groups && slot >= 0; ++g) {
        const AggState::StringSet& gset = set_of(g);
        for (const dstd::StringView x : gset) total += x.size();
        if (!gset.empty()) total += gset.size() - 1;
    }
    Series::check_string_bytes(total);
    auto* col = new dftu_series();
    col->type = TypeId::String;
    col->encoding = Encoding::Flat;
    col->length = ng;
    col->offsets = new_buffer((groups + 1) * sizeof(std::int32_t));
    auto* off = reinterpret_cast<std::int32_t*>(writable(col->offsets));
    col->data = new_buffer(total);
    std::uint8_t* at = writable(col->data);
    std::size_t end = 0;
    off[0] = 0;
    dstd::Vector<dstd::StringView> sorted;
    for (std::size_t g = 0; g < groups; ++g) {
        if (slot >= 0) {
            const AggState::StringSet& gset = set_of(g);
            sorted.assign(gset.begin(), gset.end());
            std::sort(sorted.begin(), sorted.end());
            // An empty string is a member, so the separator goes by position.
            for (std::size_t i = 0; i < sorted.size(); ++i) {
                if (i > 0) at[end++] = static_cast<std::uint8_t>(AGG_SET_SEP);
                if (!sorted[i].empty())
                    std::memcpy(at + end, sorted[i].data(), sorted[i].size());
                end += sorted[i].size();
            }
        }
        off[g + 1] = static_cast<std::int32_t>(end);
    }
    return Series{col};
}

// One list<string> column from a per-group vector of already-ordered reprs,
// the text written once into the child column.
Series strings_list(dstd::Span<const dstd::Vector<dstd::String>> rows) {
    dstd::Vector<std::int32_t> off;
    off.reserve(rows.size() + 1);
    off.push_back(0);
    std::size_t items = 0;
    std::size_t total = 0;
    for (const dstd::Vector<dstd::String>& row : rows) {
        items += row.size();
        for (const dstd::String& v : row) total += v.size();
        off.push_back(static_cast<std::int32_t>(items));
    }
    Series::check_string_bytes(total);
    auto* col = new dftu_series();
    col->type = TypeId::String;
    col->encoding = Encoding::Flat;
    col->length = static_cast<std::int64_t>(items);
    col->offsets = new_buffer((items + 1) * sizeof(std::int32_t));
    auto* text_off = reinterpret_cast<std::int32_t*>(writable(col->offsets));
    col->data = new_buffer(total);
    std::uint8_t* at = writable(col->data);
    text_off[0] = 0;
    std::size_t item = 0;
    std::size_t end = 0;
    for (const dstd::Vector<dstd::String>& row : rows)
        for (const dstd::String& v : row) {
            if (!v.empty()) std::memcpy(at + end, v.data(), v.size());
            end += v.size();
            text_off[++item] = static_cast<std::int32_t>(end);
        }
    return Series::list(off, Series{col});
}

}  // namespace

// The two-variable readouts over one slot's central co-moments. Fewer than two
// pairs, or a column with no spread, gives 0.
double co_readout(AggOp op, const CoStat& c) {
    if (c.n < 2) return 0.0;
    const double n = static_cast<double>(c.n);
    const double cxy = c.cxy;
    const double cxx = c.cxx;
    const double cyy = c.cyy;
    auto corr = [&]() -> double {
        return cxx > 0.0 && cyy > 0.0 ? cxy / (std::sqrt(cxx) * std::sqrt(cyy))
                                      : 0.0;
    };
    auto slope = [&]() -> double { return cxx > 0.0 ? cxy / cxx : 0.0; };
    switch (op) {
        case AggOp::CovarPop:
            return cxy / n;
        case AggOp::CovarSamp:
            return cxy / (n - 1.0);
        case AggOp::Corr:
            return corr();
        case AggOp::RegrSlope:
            return slope();
        case AggOp::RegrIntercept:
            return c.mean_y() - slope() * c.mean_x();
        default:  // RegrR2
            return corr() * corr();
    }
}

// The null key groups of column k as the output column's validity bitmap.
static void mark_null_keys(Series& col, dstd::Span<const std::uint8_t> nulls) {
    std::int64_t count = 0;
    for (std::uint8_t n : nulls) count += n ? 1 : 0;
    if (count == 0) return;
    dftu_series* h = col.handle();
    const std::size_t bytes = static_cast<std::size_t>((h->length + 7) / 8);
    auto validity = new_buffer(bytes);
    std::memset(writable(validity), 0xFF, bytes);
    auto* bits = writable(validity);
    for (std::int64_t g = 0; g < h->length; ++g)
        if (nulls[static_cast<std::size_t>(g)])
            bits[g >> 3] &= static_cast<std::uint8_t>(~(1u << (g & 7)));
    h->validity = std::move(validity);
    h->null_count = count;
}

namespace {

// The IEEE total order as an unsigned key: negative zero sorts before zero and
// NaN last, so the order of a float set never depends on hash order.
std::uint64_t total_order_key(double v) {
    std::uint64_t b = std::bit_cast<std::uint64_t>(v);
    return (b >> 63) ? ~b : (b | (std::uint64_t{1} << 63));
}

// A typed SetUnion: each group's set as a list of the element type, ascending.
// The set holds element text (decimal, shortest round-trip floats, 0/1 bools,
// a Decimal128's raw bytes), parsed back here; an element type the state never
// saw falls back to string. Dates, timestamps and decimals keep their type.
Series set_list_column(const AggState& st, std::size_t spec, std::int64_t ng) {
    const int slot = st.spec_set[spec];
    const double p = st.specs[spec].param;
    TypeId et = p >= 2.0 ? static_cast<TypeId>(static_cast<int>(p) - 1)
                         : TypeId::String;
    if (et == TypeId::LargeString) et = TypeId::String;
    const bool dec = et == TypeId::Decimal128;
    const FieldStatDomain dom =
        et == TypeId::String || dec ? FieldStatDomain::I64 : col_domain(et);
    dstd::Vector<std::int32_t> off{0};
    dstd::Vector<dstd::String> strs;
    dstd::Vector<std::int64_t> ints;
    dstd::Vector<std::uint64_t> uints;
    dstd::Vector<double> fls;
    dstd::Vector<std::uint8_t> bits;
    std::int64_t n = 0;
    dstd::Vector<dstd::StringView> sorted;
    for (std::int64_t g = 0; g < ng; ++g) {
        sorted.clear();
        if (slot >= 0) {
            const AggState::StringSet& gset =
                st.sets[static_cast<std::size_t>(g) * st.n_set +
                        static_cast<std::size_t>(slot)];
            sorted.assign(gset.begin(), gset.end());
        }
        if (et == TypeId::String) {
            std::sort(sorted.begin(), sorted.end());
            for (const dstd::StringView x : sorted) strs.emplace_back(x);
        } else if (dec) {
            std::sort(sorted.begin(), sorted.end(),
                      [](dstd::StringView a, dstd::StringView b) {
                          return load_i128(a.data()) < load_i128(b.data());
                      });
            for (const dstd::StringView x : sorted) strs.emplace_back(x);
        } else if (et == TypeId::Bool) {
            std::sort(sorted.begin(), sorted.end());
            for (std::size_t j = 0; j < sorted.size(); ++j) {
                const std::int64_t i = n + static_cast<std::int64_t>(j);
                if (static_cast<std::size_t>(i >> 3) >= bits.size())
                    bits.resize(static_cast<std::size_t>(i >> 3) + 1, 0);
                if (sorted[j] == "1")
                    bits[static_cast<std::size_t>(i >> 3)] |=
                        static_cast<std::uint8_t>(1u << (i & 7));
            }
        } else if (dom == FieldStatDomain::F64) {
            dstd::Vector<double> v;
            for (const dstd::StringView x : sorted) {
                double d = 0.0;
                dstd::from_chars_double(x, d);
                if (et == TypeId::Float32)
                    d = static_cast<double>(static_cast<float>(d));
                v.push_back(d);
            }
            std::sort(v.begin(), v.end(), [](double a, double b) {
                return total_order_key(a) < total_order_key(b);
            });
            fls.insert(fls.end(), v.begin(), v.end());
        } else if (dom == FieldStatDomain::U64) {
            dstd::Vector<std::uint64_t> v;
            for (const dstd::StringView x : sorted) {
                std::uint64_t d = 0;
                dstd::from_chars(x, d);
                v.push_back(d);
            }
            std::sort(v.begin(), v.end());
            uints.insert(uints.end(), v.begin(), v.end());
        } else {
            dstd::Vector<std::int64_t> v;
            for (const dstd::StringView x : sorted) {
                std::int64_t d = 0;
                dstd::from_chars(x, d);
                v.push_back(d);
            }
            std::sort(v.begin(), v.end());
            ints.insert(ints.end(), v.begin(), v.end());
        }
        n += static_cast<std::int64_t>(sorted.size());
        off.push_back(static_cast<std::int32_t>(n));
    }
    const DataType elem =
        slot >= 0 && static_cast<std::size_t>(slot) < st.set_elem_type.size()
            ? st.set_elem_type[static_cast<std::size_t>(slot)]
            : DataType{};
    Series child;
    if (dec)
        child = bytes_flat_key(TypeId::Decimal128, 16, elem.decimal_precision(),
                               elem.decimal_scale(), strs);
    else if (et == TypeId::String)
        child = Series::strings(strs);
    else if (et == TypeId::Date32 || et == TypeId::Date64 ||
             et == TypeId::Timestamp)
        child =
            temporal_column(elem.id == et ? elem : scalar(et), ints, nullptr);
    else if (et == TypeId::Bool)
        child = Series::flat(TypeId::Bool, bits.data(), n);
    else if (dom == FieldStatDomain::F64)
        child = Series::flat_f64(fls.data(), n);
    else if (dom == FieldStatDomain::U64)
        child = Series::flat(TypeId::Uint64, uints.data(), n);
    else
        child = Series::flat_i64(ints.data(), n);
    return Series::list(off, std::move(child));
}

// A flat `type` column of `n` rows whose row g is `at(g)`, written straight
// into the column's buffer.
template <class T, class At>
Series filled_column(TypeId type, std::int64_t n, const std::uint8_t* validity,
                     const At& at) {
    dftu_series* h = dftu_series_new_flat(static_cast<dftu_dtype>(type),
                                          nullptr, n, validity);
    T* out = reinterpret_cast<T*>(writable(h->data));
    for (std::int64_t g = 0; g < n; ++g) out[g] = at(g);
    return Series{h};
}

}  // namespace

// The finalized columns of one state. `with_keys` false leaves the key columns
// out, for a caller that writes them itself (the in-place group-by).
static DataFrame finalize_columns(const AggState& st_in,
                                  dstd::Span<const dstd::String> key_names,
                                  bool with_keys, const AggDynLayout* layout) {
    // A light state is read cell by cell, never expanded into field stats.
    const AggState& st =
        st_in.has_sketch || st_in.has_dyn ? settled(st_in) : st_in;
    const std::int64_t ng = st.ngroups();
    const std::size_t ns = st.nspecs();
    DataFrame out;
    // A state finalized without accumulating (empty stream) has no key layout;
    // still emit one empty column per requested key so the schema is complete.
    const std::size_t nk =
        !with_keys
            ? 0
            : (st.nkeys > key_names.size() ? st.nkeys : key_names.size());
    for (std::size_t k = 0; k < nk; ++k) {
        out.names.push_back(dstd::SharedString{
            k < key_names.size() ? key_names[k] : dstd::fmt<"key{}">(k)});
        if (k >= st.nkeys) {
            out.columns.push_back(Series::strings(
                dstd::Vector<dstd::String>(static_cast<std::size_t>(ng))));
            continue;
        }
        if (st.key_is_bytes[k]) {
            const TypeId kt =
                k < st.key_type.size() ? st.key_type[k] : TypeId::String;
            if (kt == TypeId::LargeString || kt == TypeId::LargeBinary) {
                out.columns.push_back(wide_bytes_key(kt, st.skey_cols[k]));
            } else if (kt == TypeId::FixedSizeBinary ||
                       kt == TypeId::Decimal128 || kt == TypeId::Decimal256) {
                out.columns.push_back(bytes_flat_key(
                    kt, st.key_byte_width[k], st.key_decimal_precision[k],
                    st.key_decimal_scale[k], st.skey_cols[k]));
            } else {
                // The seed path (agg_seed_begin) marks every key bytes-domain
                // with a placeholder key_type of Int64, since it never sees
                // the source column's real type; String is the only safe
                // default for that case, so only a genuine Binary key (from
                // accumulate on a real Binary column) retags as Binary.
                const TypeId bt =
                    kt == TypeId::Binary ? TypeId::Binary : TypeId::String;
                Series key = bytes_key(bt, st.skey_cols[k]);
                out.columns.push_back(k < st.key_json.size() && st.key_json[k]
                                          ? key.as_json()
                                          : std::move(key));
            }
            continue;
        }
        const FieldStatDomain kd =
            k < st.key_domain.size() ? st.key_domain[k] : FieldStatDomain::I64;
        const TypeId kt =
            k < st.key_type.size() ? st.key_type[k] : TypeId::Int64;
        const dstd::Vector<std::int64_t>& bits = st.ikey_cols[k];
        if (kd == FieldStatDomain::U64) {
            dstd::Vector<std::uint64_t> v(static_cast<std::size_t>(ng));
            for (std::int64_t g = 0; g < ng; ++g)
                v[static_cast<std::size_t>(g)] = std::bit_cast<std::uint64_t>(
                    bits[static_cast<std::size_t>(g)]);
            out.columns.push_back(Series::flat(TypeId::Uint64, v.data(), ng));
        } else if (kd == FieldStatDomain::F64 && kt == TypeId::Float16) {
            // Keyed on the exact half->double promotion (see col_domain), so
            // narrowing back is exact for every value that round-tripped
            // through accumulate: zero, subnormals, normals and infinities
            // all recover their original bits. A NaN key's payload does not
            // survive (float_to_half canonicalizes any NaN mantissa), only
            // that the group stays NaN with its original sign.
            dstd::Vector<std::uint16_t> v(static_cast<std::size_t>(ng));
            for (std::int64_t g = 0; g < ng; ++g)
                v[static_cast<std::size_t>(g)] =
                    float_to_half(static_cast<float>(std::bit_cast<double>(
                        bits[static_cast<std::size_t>(g)])));
            out.columns.push_back(Series::flat(TypeId::Float16, v.data(), ng));
        } else if (kd == FieldStatDomain::F64) {
            dstd::Vector<double> v(static_cast<std::size_t>(ng));
            for (std::int64_t g = 0; g < ng; ++g)
                v[static_cast<std::size_t>(g)] =
                    std::bit_cast<double>(bits[static_cast<std::size_t>(g)]);
            out.columns.push_back(Series::flat_f64(v.data(), ng));
        } else {
            // I64 domain: retag with key_type so a temporal key stays
            // Date32/64/Time32/64/Timestamp/Duration, not a bare Int64.
            // bits is always sign-extended to 64, so the 4-byte types narrow
            // back down.
            const TimeUnit ku = k < st.key_time_unit.size()
                                    ? st.key_time_unit[k]
                                    : TimeUnit::Micro;
            const dstd::String& ktz = k < st.key_timezone.size()
                                          ? st.key_timezone[k]
                                          : dstd::String();
            if (kt == TypeId::Time32) {
                dstd::Vector<std::int32_t> v(static_cast<std::size_t>(ng));
                for (std::int64_t g = 0; g < ng; ++g)
                    v[static_cast<std::size_t>(g)] = static_cast<std::int32_t>(
                        bits[static_cast<std::size_t>(g)]);
                out.columns.push_back(flat_temporal(kt, ku, ktz, v.data(), ng));
            } else if (kt == TypeId::Date32) {
                dstd::Vector<std::int32_t> v(static_cast<std::size_t>(ng));
                for (std::int64_t g = 0; g < ng; ++g)
                    v[static_cast<std::size_t>(g)] = static_cast<std::int32_t>(
                        bits[static_cast<std::size_t>(g)]);
                out.columns.push_back(Series::flat(kt, v.data(), ng));
            } else if (kt == TypeId::Time64 || kt == TypeId::Timestamp ||
                       kt == TypeId::Duration) {
                out.columns.push_back(
                    flat_temporal(kt, ku, ktz, bits.data(), ng));
            } else if (kt == TypeId::Date64) {
                out.columns.push_back(Series::flat(kt, bits.data(), ng));
            } else if (kt == TypeId::Bool) {
                dstd::Vector<std::uint8_t> packed(
                    static_cast<std::size_t>((ng + 7) / 8), 0);
                for (std::int64_t g = 0; g < ng; ++g)
                    if (bits[static_cast<std::size_t>(g)] != 0)
                        packed[static_cast<std::size_t>(g >> 3)] |=
                            static_cast<std::uint8_t>(1u << (g & 7));
                out.columns.push_back(Series::flat(kt, packed.data(), ng));
            } else {
                out.columns.push_back(Series::flat_i64(bits.data(), ng));
            }
        }
    }

    for (std::size_t k = 0;
         with_keys && k < st.nkeys && k < st.nkey_cols.size(); ++k)
        mark_null_keys(out.columns[k], st.nkey_cols[k]);

    for (std::size_t s = 0; s < ns; ++s) {
        const AggSpec& sp = st.specs[s];
        const int fi = st.spec_field[s];
        out.names.push_back(dstd::SharedString{sp.out});
        auto fs_at = [&](std::int64_t g) -> FieldStat {
            return st.field_stat(static_cast<std::size_t>(g) * st.nf +
                                 static_cast<std::size_t>(fi));
        };
        const FieldStatDomain dom =
            fi >= 0 ? st.field_domain[static_cast<std::size_t>(fi)]
                    : FieldStatDomain::I64;
        // The validity of a column that needs every value of its field, empty
        // when no group lost its spread.
        auto spread_validity = [&]() -> dstd::Vector<std::uint8_t> {
            dstd::Vector<std::uint8_t> valid;
            if (fi < 0 || st.light_on) return valid;
            for (std::int64_t g = 0; g < ng; ++g) {
                if (!fs_at(g).spread_lost()) continue;
                if (valid.empty())
                    valid.assign(static_cast<std::size_t>((ng + 7) / 8), 0xFF);
                valid[static_cast<std::size_t>(g >> 3)] &=
                    static_cast<std::uint8_t>(~(1u << (g & 7)));
            }
            return valid;
        };

        if (sp.op == AggOp::Udaf) {
            out.columns.push_back(st.udaf_column(s));
        } else if (sp.op == AggOp::Pct) {
            const int sk =
                fi >= 0 ? st.field_sketch[static_cast<std::size_t>(fi)] : -1;
            dstd::Vector<double> v(static_cast<std::size_t>(ng));
            for (std::int64_t g = 0; g < ng; ++g)
                v[static_cast<std::size_t>(g)] =
                    sk >= 0 ? st.sketches[static_cast<std::size_t>(g) *
                                              st.n_sketch +
                                          static_cast<std::size_t>(sk)]
                                  .quantile(sp.param)
                            : 0.0;
            const auto valid = spread_validity();
            out.columns.push_back(Series::flat_f64(
                v.data(), ng, valid.empty() ? nullptr : valid.data()));
        } else if (sp.op == AggOp::Hist) {
            // One list<struct{lo,hi,count}> row per group, from the shared
            // sketch's occupied bins (same shape the View emits).
            const int sk =
                fi >= 0 ? st.field_sketch[static_cast<std::size_t>(fi)] : -1;
            dstd::Vector<std::int32_t> off{0};
            dstd::Vector<double> lo, hi;
            dstd::Vector<std::uint64_t> cnt;
            for (std::int64_t g = 0; g < ng; ++g) {
                if (sk >= 0) {
                    for (const auto& bn :
                         st.sketches[static_cast<std::size_t>(g) * st.n_sketch +
                                     static_cast<std::size_t>(sk)]
                             .bins()) {
                        lo.push_back(bn.lower);
                        hi.push_back(bn.upper);
                        cnt.push_back(bn.count);
                    }
                }
                off.push_back(static_cast<std::int32_t>(lo.size()));
            }
            const std::int64_t nb = static_cast<std::int64_t>(lo.size());
            dstd::Vector<Series> fields;
            fields.push_back(Series::flat(TypeId::Float64, lo.data(), nb));
            fields.push_back(Series::flat(TypeId::Float64, hi.data(), nb));
            fields.push_back(Series::flat(TypeId::Uint64, cnt.data(), nb));
            Series bins = Series::list(
                off, Series::structs({"lo", "hi", "count"}, std::move(fields)));
            if (const auto valid = spread_validity(); !valid.empty()) {
                bins.handle()->validity = new_buffer(valid.size());
                std::memcpy(writable(bins.handle()->validity), valid.data(),
                            valid.size());
                for (std::int64_t g = 0; g < ng; ++g)
                    bins.handle()->null_count += fs_at(g).spread_lost() ? 1 : 0;
            }
            out.columns.push_back(std::move(bins));
        } else if (sp.op == AggOp::First || sp.op == AggOp::Last) {
            const bool first = sp.op == AggOp::First;
            const dstd::Vector<std::uint64_t>& bits =
                first ? st.fl_first : st.fl_last;
            const dstd::Vector<dstd::String>& strs =
                first ? st.fl_first_s : st.fl_last_s;
            const dstd::Vector<std::int64_t>& idx =
                first ? st.fl_first_idx : st.fl_last_idx;
            auto slot = [&](std::int64_t g) {
                return static_cast<std::size_t>(g) * st.nf +
                       static_cast<std::size_t>(fi);
            };
            // A group with no present value has no first or last: null.
            dstd::Vector<std::uint8_t> valid(
                static_cast<std::size_t>((ng + 7) / 8), 0);
            bool any_null = false;
            for (std::int64_t g = 0; g < ng; ++g) {
                if (idx[slot(g)] >= 0)
                    valid[static_cast<std::size_t>(g >> 3)] |=
                        static_cast<std::uint8_t>(1u << (g & 7));
                else
                    any_null = true;
            }
            const std::uint8_t* validity = any_null ? valid.data() : nullptr;
            if (fi >= 0 && st.field_is_str[static_cast<std::size_t>(fi)]) {
                dstd::Vector<dstd::StringView> v(static_cast<std::size_t>(ng));
                for (std::int64_t g = 0; g < ng; ++g)
                    v[static_cast<std::size_t>(g)] = strs[slot(g)];
                out.columns.push_back(text_column(
                    st.field_type[static_cast<std::size_t>(fi)],
                    dstd::Span<const dstd::StringView>(v.data(), v.size()),
                    validity));
            } else if (dom == FieldStatDomain::F64) {
                const bool f32 =
                    agg_output_type(sp.op, field_data_type(st, fi), sp.param)
                        .id == TypeId::Float32;
                auto at = [&](std::int64_t g) {
                    return std::bit_cast<double>(bits[slot(g)]);
                };
                out.columns.push_back(
                    f32 ? filled_column<float>(TypeId::Float32, ng, validity,
                                               [&](std::int64_t g) {
                                                   return static_cast<float>(
                                                       at(g));
                                               })
                        : filled_column<double>(TypeId::Float64, ng, validity,
                                                at));
            } else if (dom == FieldStatDomain::U64) {
                dstd::Vector<std::uint64_t> v(static_cast<std::size_t>(ng));
                for (std::int64_t g = 0; g < ng; ++g)
                    v[static_cast<std::size_t>(g)] = bits[slot(g)];
                out.columns.push_back(
                    Series::flat(TypeId::Uint64, v.data(), ng, validity));
            } else {
                dstd::Vector<std::int64_t> v(static_cast<std::size_t>(ng));
                for (std::int64_t g = 0; g < ng; ++g)
                    v[static_cast<std::size_t>(g)] =
                        std::bit_cast<std::int64_t>(bits[slot(g)]);
                const DataType want =
                    agg_output_type(sp.op, field_data_type(st, fi), sp.param);
                if (is_temporal_type(want.id))
                    out.columns.push_back(temporal_column(want, v, validity));
                else
                    out.columns.push_back(
                        Series::flat_i64(v.data(), ng, validity));
            }
        } else if (sp.op == AggOp::SumSq) {
            dstd::Vector<double> v(static_cast<std::size_t>(ng));
            for (std::int64_t g = 0; g < ng; ++g)
                v[static_cast<std::size_t>(g)] = fs_at(g).sumsq();
            const auto valid = spread_validity();
            out.columns.push_back(Series::flat_f64(
                v.data(), ng, valid.empty() ? nullptr : valid.data()));
        } else if (sp.op == AggOp::ArgMaxPos || sp.op == AggOp::ArgMinPos) {
            const int slot = st.spec_apos[s];
            dstd::Vector<std::int64_t> v(static_cast<std::size_t>(ng), 0);
            dstd::Vector<std::uint8_t> valid(
                static_cast<std::size_t>((ng + 7) / 8), 0);
            bool any_null = false;
            for (std::int64_t g = 0; g < ng; ++g) {
                const std::size_t at = static_cast<std::size_t>(g) * st.n_apos +
                                       static_cast<std::size_t>(slot);
                if (slot >= 0 && st.apos_dom[at] != 0) {
                    v[static_cast<std::size_t>(g)] = st.apos_rank[at];
                    valid[static_cast<std::size_t>(g >> 3)] |=
                        static_cast<std::uint8_t>(1u << (g & 7));
                } else {
                    any_null = true;
                }
            }
            out.columns.push_back(Series::flat_i64(
                v.data(), ng, any_null ? valid.data() : nullptr));
        } else if (sp.op == AggOp::ArgMax || sp.op == AggOp::ArgMin) {
            const int slot = st.spec_arg[s];
            const int ri = st.spec_arg_repr[s];
            dstd::Vector<dstd::String> v(static_cast<std::size_t>(ng));
            for (std::int64_t g = 0; g < ng; ++g) {
                if (slot < 0 || ri < 0) continue;
                if (st.arg_has[static_cast<std::size_t>(g) * st.n_arg +
                               static_cast<std::size_t>(slot)])
                    v[static_cast<std::size_t>(g)] =
                        st.arg_repr[static_cast<std::size_t>(g) *
                                        st.n_arg_repr +
                                    static_cast<std::size_t>(ri)];
            }
            out.columns.push_back(Series::strings(v));
        } else if (agg_is_bitwise(sp.op)) {
            const int slot = st.spec_bw[s];
            TypeId t =
                slot >= 0 && st.bw_type[static_cast<std::size_t>(slot)] !=
                                 TypeId::Unknown
                    ? st.bw_type[static_cast<std::size_t>(slot)]
                    : TypeId::Int64;
            if (slot >= 0 &&
                (st.bw_sign[static_cast<std::size_t>(slot)] & BW_MIXED))
                t = st.bw_sign[static_cast<std::size_t>(slot)] & BW_BIG
                        ? TypeId::Uint64
                        : TypeId::Int64;
            std::size_t width = 8;
            if (t == TypeId::Int8 || t == TypeId::Uint8) width = 1;
            if (t == TypeId::Int16 || t == TypeId::Uint16) width = 2;
            if (t == TypeId::Int32 || t == TypeId::Uint32) width = 4;
            const auto n = static_cast<std::size_t>(ng);
            dstd::Vector<std::uint8_t> bytes(
                t == TypeId::Bool ? (n + 7) / 8 : n * width, 0);
            dstd::Vector<std::uint8_t> valid((n + 7) / 8, 0);
            bool any_null = false;
            for (std::size_t g = 0; g < n; ++g) {
                const std::size_t at =
                    g * st.n_bw + static_cast<std::size_t>(slot);
                if (slot < 0 || !st.bw_seen[at]) {
                    any_null = true;
                    continue;
                }
                valid[g >> 3] |= static_cast<std::uint8_t>(1u << (g & 7));
                const std::uint64_t word = st.bw_acc[at];
                if (t == TypeId::Bool) {
                    if (word & 1)
                        bytes[g >> 3] |=
                            static_cast<std::uint8_t>(1u << (g & 7));
                } else {
                    for (std::size_t k = 0; k < width; ++k)
                        bytes[g * width + k] =
                            static_cast<std::uint8_t>(word >> (8 * k));
                }
            }
            out.columns.push_back(Series::flat(
                t, bytes.data(), ng, any_null ? valid.data() : nullptr));
        } else if (sp.op == AggOp::BitOr) {
            const int slot = st.spec_bitor[s];
            dstd::Vector<std::uint64_t> v(static_cast<std::size_t>(ng), 0);
            for (std::int64_t g = 0; g < ng && slot >= 0; ++g)
                v[static_cast<std::size_t>(g)] =
                    st.bitor_acc[static_cast<std::size_t>(g) * st.n_bitor +
                                 static_cast<std::size_t>(slot)];
            out.columns.push_back(Series::flat(TypeId::Uint64, v.data(), ng));
        } else if (sp.op == AggOp::Prod) {
            const int slot = st.spec_prod[s];
            dstd::Vector<double> v(static_cast<std::size_t>(ng), 1.0);
            for (std::int64_t g = 0; g < ng && slot >= 0; ++g)
                v[static_cast<std::size_t>(g)] =
                    st.prod_acc[static_cast<std::size_t>(g) * st.n_prod +
                                static_cast<std::size_t>(slot)];
            out.columns.push_back(Series::flat_f64(v.data(), ng));
        } else if (sp.op == AggOp::Quantile) {
            const int slot = st.spec_qv[s];
            const auto n = static_cast<std::size_t>(ng);
            const double q = sp.param;
            const Interpolation interp = sp.interp;
            const QuantileForm form = sp.form;
            dstd::Vector<double> v(n, 0.0);
            dstd::Vector<std::uint8_t> valid((n + 7) / 8, 0);
            for (std::size_t g = 0; g < n && slot >= 0; ++g) {
                dstd::Vector<double> values =
                    st.qv[g * st.n_qv + static_cast<std::size_t>(slot)];
                if (values.empty()) continue;
                v[g] = quantile_of(values, q, interp, true, form);
                valid[g >> 3] |= static_cast<std::uint8_t>(1u << (g & 7));
            }
            out.columns.push_back(Series::flat_f64(v.data(), ng, valid.data()));
        } else if (sp.op == AggOp::SketchQuantile) {
            const int slot = st.spec_msk[s];
            const auto n = static_cast<std::size_t>(ng);
            dstd::Vector<double> v(n, 0.0);
            dstd::Vector<std::uint8_t> valid((n + 7) / 8, 0);
            for (std::size_t g = 0; g < n && slot >= 0; ++g) {
                const MergeSketch& m =
                    st.msk[g * st.n_msk + static_cast<std::size_t>(slot)];
                if (m.empty()) continue;
                v[g] = std::clamp(m.quantile(sp.param), m.min(), m.max());
                valid[g >> 3] |= static_cast<std::uint8_t>(1u << (g & 7));
            }
            out.columns.push_back(Series::flat_f64(v.data(), ng, valid.data()));
        } else if (sp.op == AggOp::Distinct) {
            const int slot = st.spec_kmv[s];
            dstd::Vector<std::int64_t> v(static_cast<std::size_t>(ng), 0);
            for (std::int64_t g = 0; g < ng && slot >= 0; ++g) {
                const std::size_t ks = static_cast<std::size_t>(g) * st.n_kmv +
                                       static_cast<std::size_t>(slot);
                v[static_cast<std::size_t>(g)] =
                    static_cast<std::int64_t>(std::llround(kmv_estimate(
                        st.kmv[ks], st.kmv_k[static_cast<std::size_t>(slot)])));
            }
            out.columns.push_back(Series::flat_i64(v.data(), ng));
        } else if (sp.op == AggOp::Sample) {
            const int slot = st.spec_kmv[s];
            dstd::Vector<dstd::Vector<dstd::String>> rows(
                static_cast<std::size_t>(ng));
            for (std::int64_t g = 0; g < ng && slot >= 0; ++g) {
                const std::size_t ks = static_cast<std::size_t>(g) * st.n_kmv +
                                       static_cast<std::size_t>(slot);
                dstd::Vector<dstd::String>& row =
                    rows[static_cast<std::size_t>(g)];
                for (const auto& [h, val] : st.kmv[ks]) row.push_back(val);
                std::sort(row.begin(), row.end());
            }
            out.columns.push_back(strings_list(rows));
        } else if (sp.op == AggOp::ListSorted || sp.op == AggOp::TopK ||
                   sp.op == AggOp::BottomK) {
            const int slot = st.spec_lst[s];
            dstd::Vector<dstd::Vector<dstd::String>> rows(
                static_cast<std::size_t>(ng));
            for (std::int64_t g = 0; g < ng && slot >= 0; ++g) {
                const std::size_t ls = static_cast<std::size_t>(slot);
                ListItems items =
                    st.lst[static_cast<std::size_t>(g) * st.n_lst + ls];
                list_bound(items, st.lst_kind[ls], st.lst_k[ls]);
                dstd::Vector<dstd::String>& row =
                    rows[static_cast<std::size_t>(g)];
                row.reserve(items.size());
                for (auto& [by, repr] : items) row.push_back(std::move(repr));
            }
            out.columns.push_back(strings_list(rows));
        } else if (sp.op == AggOp::ApproxTopK) {
            // list<struct{value, count}>, heaviest first, value breaking ties.
            const int slot = st.spec_ss[s];
            dstd::Vector<std::int32_t> off{0};
            dstd::Vector<dstd::String> vals;
            dstd::Vector<std::uint64_t> cnts;
            for (std::int64_t g = 0; g < ng; ++g) {
                if (slot >= 0) {
                    const SpaceSavingMap& m =
                        st.ss_counters[static_cast<std::size_t>(g) * st.n_ss +
                                       static_cast<std::size_t>(slot)];
                    dstd::Vector<dstd::Pair<dstd::String, std::uint64_t>> hh(
                        m.begin(), m.end());
                    std::sort(hh.begin(), hh.end(),
                              [](const auto& a, const auto& b) {
                                  if (a.second != b.second)
                                      return a.second > b.second;
                                  return a.first < b.first;
                              });
                    for (auto& [val, cnt] : hh) {
                        vals.push_back(std::move(val));
                        cnts.push_back(cnt);
                    }
                }
                off.push_back(static_cast<std::int32_t>(vals.size()));
            }
            const std::int64_t nv = static_cast<std::int64_t>(vals.size());
            dstd::Vector<Series> fields;
            fields.push_back(Series::strings(vals));
            fields.push_back(Series::flat(TypeId::Uint64, cnts.data(), nv));
            out.columns.push_back(Series::list(
                off, Series::structs({"value", "count"}, std::move(fields))));
        } else if (sp.op == AggOp::Corr || sp.op == AggOp::CovarPop ||
                   sp.op == AggOp::CovarSamp || sp.op == AggOp::RegrSlope ||
                   sp.op == AggOp::RegrIntercept || sp.op == AggOp::RegrR2) {
            const int slot = st.spec_co[s];
            dstd::Vector<double> v(static_cast<std::size_t>(ng), 0.0);
            for (std::int64_t g = 0; g < ng && slot >= 0; ++g) {
                const std::size_t cs = static_cast<std::size_t>(g) * st.n_co +
                                       static_cast<std::size_t>(slot);
                v[static_cast<std::size_t>(g)] = co_readout(sp.op, st.co[cs]);
            }
            out.columns.push_back(Series::flat_f64(v.data(), ng));
        } else if (sp.op == AggOp::SetUnion && set_typed(sp)) {
            out.columns.push_back(set_list_column(st, s, ng));
        } else if (sp.op == AggOp::SetUnion) {
            out.columns.push_back(set_text_column(st, s, ng));
        } else if (sp.op == AggOp::Busy || sp.op == AggOp::Concurrency ||
                   sp.op == AggOp::Utilization || sp.op == AggOp::Active) {
            const int slot = st.spec_occ[s];
            dstd::Vector<double> v(static_cast<std::size_t>(ng), 0.0);
            for (std::int64_t g = 0; g < ng; ++g) {
                if (slot < 0) continue;
                const std::size_t b = static_cast<std::size_t>(g) * st.n_occ +
                                      static_cast<std::size_t>(slot);
                const OccResult o =
                    occ_summarize(st.occ_deltas[b], st.occ_total[b],
                                  st.occ_ts[b], st.occ_te[b]);
                double r = 0.0;
                switch (sp.op) {
                    case AggOp::Busy:
                        r = static_cast<double>(o.busy);
                        break;
                    case AggOp::Concurrency:
                        r = o.busy ? static_cast<double>(o.total) /
                                         static_cast<double>(o.busy)
                                   : 0.0;
                        break;
                    case AggOp::Utilization:
                        r = (o.busy && o.span) ? static_cast<double>(o.busy) /
                                                     static_cast<double>(o.span)
                                               : 0.0;
                        break;
                    default:  // Active
                        r = static_cast<double>(o.active);
                }
                v[static_cast<std::size_t>(g)] = r;
            }
            out.columns.push_back(Series::flat_f64(v.data(), ng));
        } else if (sp.op == AggOp::Count) {
            dstd::Vector<std::int64_t> v(static_cast<std::size_t>(ng));
            for (std::int64_t g = 0; g < ng; ++g)
                v[static_cast<std::size_t>(g)] = static_cast<std::int64_t>(
                    st.counts[static_cast<std::size_t>(g)]);
            out.columns.push_back(Series::flat_i64(v.data(), ng));
        } else if (sp.op == AggOp::CountValid) {
            dstd::Vector<std::int64_t> v(static_cast<std::size_t>(ng));
            for (std::int64_t g = 0; g < ng; ++g)
                v[static_cast<std::size_t>(g)] =
                    static_cast<std::int64_t>(fs_at(g).n);
            out.columns.push_back(Series::flat_i64(v.data(), ng));
        } else if (sp.op == AggOp::Sum || sp.op == AggOp::Min ||
                   sp.op == AggOp::Max) {
            // A light state with no wrapped integer sum holds each cell's
            // value in one word, which is read without the field stat.
            const bool direct =
                st.light_on && st.light_carry.empty() && fi >= 0;
            const std::uint8_t cell = sp.op == AggOp::Sum ? AggState::LIGHT_SUM
                                      : sp.op == AggOp::Min
                                          ? AggState::LIGHT_MIN
                                          : AggState::LIGHT_MAX;
            auto word = [&](std::int64_t g) {
                return st.light_word(static_cast<std::size_t>(g),
                                     static_cast<std::size_t>(fi), cell);
            };
            auto exact_at = [&](std::int64_t g) -> std::int64_t {
                if (direct) return std::bit_cast<std::int64_t>(word(g));
                const FieldStat f = fs_at(g);
                return sp.op == AggOp::Sum   ? f.esum
                       : sp.op == AggOp::Min ? f.emin
                                             : f.emax;
            };
            auto approx_at = [&](std::int64_t g) -> double {
                if (direct) return std::bit_cast<double>(word(g));
                const FieldStat f = fs_at(g);
                return sp.op == AggOp::Sum   ? f.exact_sum()
                       : sp.op == AggOp::Min ? f.min
                                             : f.max;
            };
            // A group with no present value has no minimum or maximum: null,
            // not the accumulator's seed. Its sum is 0, as SQL and pandas
            // report it. An integer sum that overflowed its type is null.
            dstd::Vector<std::uint8_t> valid;
            const std::uint8_t* validity = nullptr;
            if (sp.op != AggOp::Sum || dom != FieldStatDomain::F64) {
                valid.assign(static_cast<std::size_t>((ng + 7) / 8), 0);
                bool any_null = false;
                for (std::int64_t g = 0; g < ng; ++g) {
                    bool has;
                    if (direct)
                        has = sp.op == AggOp::Sum ||
                              st.light_count(static_cast<std::size_t>(g),
                                             static_cast<std::size_t>(fi)) != 0;
                    else
                        has = sp.op == AggOp::Sum ? fs_at(g).esum_fits()
                                                  : fs_at(g).n > 0;
                    if (has)
                        valid[static_cast<std::size_t>(g >> 3)] |=
                            static_cast<std::uint8_t>(1u << (g & 7));
                    else
                        any_null = true;
                }
                if (any_null) validity = valid.data();
            }
            const DataType want =
                agg_output_type(sp.op, field_data_type(st, fi), sp.param);
            if (dom == FieldStatDomain::U64) {
                out.columns.push_back(filled_column<std::uint64_t>(
                    TypeId::Uint64, ng, validity, [&](std::int64_t g) {
                        return std::bit_cast<std::uint64_t>(exact_at(g));
                    }));
            } else if (dom == FieldStatDomain::I64 &&
                       is_temporal_type(want.id)) {
                dstd::Vector<std::int64_t> v(static_cast<std::size_t>(ng));
                for (std::int64_t g = 0; g < ng; ++g)
                    v[static_cast<std::size_t>(g)] = exact_at(g);
                out.columns.push_back(temporal_column(want, v, validity));
            } else if (dom == FieldStatDomain::I64) {
                out.columns.push_back(filled_column<std::int64_t>(
                    TypeId::Int64, ng, validity,
                    [&](std::int64_t g) { return exact_at(g); }));
            } else if (want.id == TypeId::Float32) {
                out.columns.push_back(filled_column<float>(
                    TypeId::Float32, ng, validity, [&](std::int64_t g) {
                        return static_cast<float>(approx_at(g));
                    }));
            } else {
                out.columns.push_back(filled_column<double>(
                    TypeId::Float64, ng, validity,
                    [&](std::int64_t g) { return approx_at(g); }));
            }
        } else {  // Mean/Var/Std/Skew/Kurt -> Float64
            // Each moment needs that many present values to exist at all
            // (one for a mean, two for a sample variance, three and four for
            // the higher moments); below that the cell is null, not 0.
            // The unbiased moments are NaN below their count, as pandas has
            // them, and never null.
            const std::uint64_t needed = sp.op == AggOp::Mean           ? 1
                                         : sp.op == AggOp::Var          ? 2
                                         : sp.op == AggOp::Std          ? 2
                                         : sp.op == AggOp::Skew         ? 3
                                         : sp.op == AggOp::SkewUnbiased ? 0
                                         : sp.op == AggOp::KurtUnbiased ? 0
                                                                        : 4;
            dstd::Vector<double> v(static_cast<std::size_t>(ng));
            dstd::Vector<std::uint8_t> valid(
                static_cast<std::size_t>((ng + 7) / 8), 0);
            bool any_missing = false;
            // The mean of a light float field is its sum word over its count.
            const bool light_mean = st.light_on && fi >= 0 &&
                                    sp.op == AggOp::Mean &&
                                    dom == FieldStatDomain::F64;
            for (std::int64_t g = 0; g < ng; ++g) {
                double r = 0.0;
                std::uint64_t held = 0;
                bool lost = false;
                if (light_mean) {
                    const auto slot = static_cast<std::size_t>(g);
                    held = st.light_count(slot, static_cast<std::size_t>(fi));
                    if (held != 0)
                        r = std::bit_cast<double>(st.light_word(
                                slot, static_cast<std::size_t>(fi),
                                AggState::LIGHT_SUM)) /
                            static_cast<double>(held);
                } else {
                    const FieldStat f = fs_at(g);
                    held = f.n;
                    if (sp.op != AggOp::Mean && f.spread_lost()) lost = true;
                    switch (sp.op) {
                        case AggOp::Mean:
                            r = f.mean();
                            break;
                        case AggOp::Var:
                            r = f.variance(true);
                            break;
                        case AggOp::Std:
                            r = f.stddev(true);
                            break;
                        case AggOp::Skew:
                            r = f.skewness();
                            break;
                        case AggOp::SkewUnbiased:
                            r = f.skewness_unbiased();
                            break;
                        case AggOp::KurtUnbiased:
                            r = f.kurtosis_unbiased();
                            break;
                        default:
                            r = f.kurtosis();
                    }
                }
                v[static_cast<std::size_t>(g)] = r;
                if (held >= needed && !lost)
                    valid[static_cast<std::size_t>(g >> 3)] |=
                        static_cast<std::uint8_t>(1u << (g & 7));
                else
                    any_missing = true;
            }
            const DataType want =
                agg_output_type(sp.op, field_data_type(st, fi), sp.param);
            if (is_temporal_type(want.id)) {
                dstd::Vector<std::int64_t> t(static_cast<std::size_t>(ng));
                for (std::size_t g = 0; g < t.size(); ++g)
                    t[g] = fs_at(static_cast<std::int64_t>(g)).mean_int();
                out.columns.push_back(temporal_column(
                    want, t, any_missing ? valid.data() : nullptr));
            } else if (want.id == TypeId::Float32) {
                // pandas divides a float32 sum by a float32 count.
                out.columns.push_back(filled_column<float>(
                    TypeId::Float32, ng, any_missing ? valid.data() : nullptr,
                    [&](std::int64_t g) {
                        const FieldStat& f = fs_at(g);
                        return f.n == 0 ? 0.0F : float32_mean(f.total(), f.n);
                    }));
            } else {
                out.columns.push_back(Series::flat_f64(
                    v.data(), ng, any_missing ? valid.data() : nullptr));
            }
        }
    }

    if (st.has_dyn) {
        // Union of discovered argument names, sorted (std::set) so the dyn
        // column order is deterministic and matches the GroupMap path. Columns
        // are laid out name-outer, reduction-inner. A name of the layout this
        // state never saw still gets its (all-empty) columns.
        AggDynLayout own;
        if (!layout) {
            agg_dyn_layout_add(own, st);
            layout = &own;
        }
        for (const auto& [name, dom] : *layout) {
            const std::uint32_t id = st.dyn_id_of(name);
            const bool have = id != AggState::NO_DYN_ID;
            for (const AggDynSpec& d : st.dyn_specs) {
                out.names.push_back(dstd::SharedString{d.out_prefix + name});
                FieldStat cell;
                auto fs_of = [&](std::int64_t g) -> const FieldStat* {
                    if (!have) return nullptr;
                    if (st.dyn_light_on) {
                        const std::uint64_t* w = st.dyn_light_find(g, id);
                        if (w == nullptr) return nullptr;
                        cell = st.dyn_light_stat_of(g, id, w);
                        return &cell;
                    }
                    return dyn_find_cell(st.dyn_fs[static_cast<std::size_t>(g)],
                                         id);
                };
                if (d.op == AggOp::Pct) {
                    dstd::Vector<double> v(static_cast<std::size_t>(ng), 0.0);
                    for (std::int64_t g = 0; have && g < ng; ++g) {
                        if (const DDSketch* sk = dyn_find_sketch(
                                st.dyn_sketch[static_cast<std::size_t>(g)], id))
                            v[static_cast<std::size_t>(g)] =
                                sk->quantile(d.param);
                    }
                    out.columns.push_back(Series::flat_f64(v.data(), ng));
                } else if (d.op == AggOp::Count) {
                    dstd::Vector<std::int64_t> v(static_cast<std::size_t>(ng),
                                                 0);
                    for (std::int64_t g = 0; g < ng; ++g)
                        if (const FieldStat* f = fs_of(g))
                            v[static_cast<std::size_t>(g)] =
                                static_cast<std::int64_t>(f->n);
                    out.columns.push_back(Series::flat_i64(v.data(), ng));
                } else if ((d.op == AggOp::Sum || d.op == AggOp::Min ||
                            d.op == AggOp::Max) &&
                           dom != FieldStatDomain::F64) {
                    auto exact = [&](const FieldStat& f) -> std::int64_t {
                        return d.op == AggOp::Sum   ? f.esum
                               : d.op == AggOp::Min ? f.emin
                                                    : f.emax;
                    };
                    dstd::Vector<std::uint8_t> valid(
                        static_cast<std::size_t>((ng + 7) / 8), 0xFF);
                    const std::uint8_t* validity = nullptr;
                    if (d.op == AggOp::Sum)
                        for (std::int64_t g = 0; g < ng; ++g)
                            if (const FieldStat* f = fs_of(g);
                                f && !f->esum_fits()) {
                                valid[static_cast<std::size_t>(g >> 3)] &=
                                    static_cast<std::uint8_t>(~(1u << (g & 7)));
                                validity = valid.data();
                            }
                    if (dom == FieldStatDomain::U64) {
                        dstd::Vector<std::uint64_t> v(
                            static_cast<std::size_t>(ng), 0);
                        for (std::int64_t g = 0; g < ng; ++g)
                            if (const FieldStat* f = fs_of(g))
                                v[static_cast<std::size_t>(g)] =
                                    std::bit_cast<std::uint64_t>(exact(*f));
                        out.columns.push_back(Series::flat(
                            TypeId::Uint64, v.data(), ng, validity));
                    } else {
                        dstd::Vector<std::int64_t> v(
                            static_cast<std::size_t>(ng), 0);
                        for (std::int64_t g = 0; g < ng; ++g)
                            if (const FieldStat* f = fs_of(g))
                                v[static_cast<std::size_t>(g)] = exact(*f);
                        out.columns.push_back(
                            Series::flat_i64(v.data(), ng, validity));
                    }
                } else {
                    dstd::Vector<double> v(static_cast<std::size_t>(ng), 0.0);
                    for (std::int64_t g = 0; g < ng; ++g) {
                        const FieldStat* f = fs_of(g);
                        if (!f) continue;
                        double r = 0.0;
                        switch (d.op) {
                            case AggOp::Sum:
                                r = f->exact_sum();
                                break;
                            case AggOp::Min:
                                r = f->n ? f->min : 0.0;
                                break;
                            case AggOp::Max:
                                r = f->n ? f->max : 0.0;
                                break;
                            case AggOp::SumSq:
                                r = f->sumsq();
                                break;
                            case AggOp::Mean:
                                r = f->mean();
                                break;
                            case AggOp::Var:
                                r = f->variance(true);
                                break;
                            case AggOp::Std:
                                r = f->stddev(true);
                                break;
                            case AggOp::Skew:
                                r = f->skewness();
                                break;
                            case AggOp::Kurt:
                                r = f->kurtosis();
                                break;
                            case AggOp::SkewUnbiased:
                                r = f->skewness_unbiased();
                                break;
                            case AggOp::KurtUnbiased:
                                r = f->kurtosis_unbiased();
                                break;
                            default:
                                r = 0.0;
                        }
                        v[static_cast<std::size_t>(g)] = r;
                    }
                    out.columns.push_back(Series::flat_f64(v.data(), ng));
                }
            }
        }
    }
    return out;
}

void narrow_group_keys(dstd::Span<const TypeId> types, DataFrame& out) {
    for (std::size_t k = 0; k < types.size() && k < out.columns.size(); ++k) {
        const TypeId from = types[k];
        const TypeId got = out.columns[k].type();
        const bool widened =
            (got == TypeId::Int64 &&
             (from == TypeId::Int8 || from == TypeId::Int16 ||
              from == TypeId::Int32)) ||
            (got == TypeId::Uint64 &&
             (from == TypeId::Uint8 || from == TypeId::Uint16 ||
              from == TypeId::Uint32)) ||
            (got == TypeId::Float64 &&
             (from == TypeId::Float16 || from == TypeId::Float32));
        if (widened) out.columns[k] = out.columns[k].cast(from);
    }
}

static DataFrame finalize_impl(const AggState& st,
                               dstd::Span<const dstd::String> key_names,
                               bool with_keys,
                               const AggDynLayout* layout = nullptr) {
    DataFrame out = finalize_columns(st, key_names, with_keys, layout);
    if (with_keys)
        narrow_group_keys(
            dstd::Span<const TypeId>(st.key_type.data(),
                                     std::min(st.nkeys, st.key_type.size())),
            out);
    return out;
}

DataFrame agg_finalize(const AggState& st,
                       dstd::Span<const dstd::String> key_names) {
    return finalize_impl(st, key_names, true);
}

void agg_dyn_layout_add(AggDynLayout& layout, const AggState& in) {
    if (!in.has_dyn) return;
    const AggState& state = settled(in);
    for (std::int64_t g = 0; g < state.ngroups(); ++g)
        state.dyn_each_cell(g, [&](std::uint32_t id, const FieldStat&) {
            layout.emplace(dstd::String(state.dyn_name(id)),
                           id < state.dyn_domain.size() ? state.dyn_domain[id]
                                                        : FieldStatDomain::I64);
        });
}

DataFrame agg_finalize(const AggState& st,
                       dstd::Span<const dstd::String> key_names,
                       const AggDynLayout& layout) {
    return finalize_impl(st, key_names, true, &layout);
}

DataFrame agg_finalize_values(const AggState& st) {
    return finalize_impl(st, {}, false);
}

dstd::Result<void> agg_finalize_sorted(const AggState& st, std::size_t slot,
                                       std::size_t count, SortedValues next,
                                       dstd::Span<dstd::Optional<double>> row) {
    struct Read {
        std::size_t rank;
        std::size_t spec;
        bool upper;
    };
    struct Ends {
        double lower = 0.0, upper = 0.0;
    };
    dstd::Vector<Read> reads;
    dstd::Vector<Ends> ends(st.specs.size());
    for (std::size_t s = 0; s < st.specs.size(); ++s) {
        const AggSpec& sp = st.specs[s];
        if (st.spec_qv[s] != static_cast<int>(slot)) continue;
        row[s].reset();
        if (count == 0) continue;
        if (std::isnan(sp.param)) {
            row[s] = std::nan("");
            continue;
        }
        const QuantileSlot at =
            quantile_slot(count, sp.param, sp.interp, sp.form);
        reads.push_back({at.one.value_or(at.lo), s, false});
        if (!at.one) reads.push_back({std::min(at.lo + 1, count - 1), s, true});
    }
    std::sort(reads.begin(), reads.end(),
              [](const Read& x, const Read& y) { return x.rank < y.rank; });

    std::size_t seen = 0;
    auto read = reads.begin();
    for (;;) {
        const auto block = next();
        if (!block) return dstd::Unexpected(block.error());
        if (block->empty()) break;
        for (; read != reads.end() && read->rank - seen < block->size();
             ++read) {
            const double v = (*block)[read->rank - seen];
            // One NaN for all, as the in-memory ranks past the numbers give.
            (read->upper ? ends[read->spec].upper : ends[read->spec].lower) =
                std::isnan(v) ? std::nan("") : v;
        }
        seen += block->size();
    }
    if (seen != count)
        return dstd::Unexpected(
            dstd::Error::from_format<"group_by: read {} sorted values of a "
                                     "group that has {}">(
                dstd::Condition::Internal, seen, count));
    for (const Read& r : reads) {
        if (r.upper) continue;
        const AggSpec& sp = st.specs[r.spec];
        row[r.spec] = positive_zero(slot_value(
            quantile_slot(count, sp.param, sp.interp, sp.form),
            ends[r.spec].lower, ends[r.spec].upper, sp.interp, sp.form));
    }
    return {};
}

DataFrame agg_finalize(const AggState& st, dstd::StringView key_name) {
    const dstd::String name(key_name);
    return agg_finalize(st, dstd::Span<const dstd::String>(&name, 1));
}

}  // namespace dftracer::utils::dataframe
