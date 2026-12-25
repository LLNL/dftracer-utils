// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/internal/column_data.h>  // dftu_series
#include <dftracer/utils/dataframe/internal/column_read.h>  // read_i64/u64/f64
#include <dftracer/utils/dataframe/internal/decimal_text.h>
#include <dftracer/utils/dataframe/internal/float_key.h>
#include <dftracer/utils/dataframe/internal/numpy_types.h>
#include <dftracer/utils/dataframe/internal/string_reader.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dataframe/sketch.h>  // DDSketch, sketch_bucket_keys
#include <dftracer/utils/dstd/base64.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/function_ref.h>
#include <dftracer/utils/dstd/hash/hash.h>
#include <dftracer/utils/dstd/hash/xxh3.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <mutex>
#include <numeric>
#include <string>
#include <utility>

namespace dftracer::utils::dataframe {

// The value domain a column accumulates in - fixes both which FieldStat::add
// overload runs (keeping integers exact) and the finalized Sum/Min/Max column
// type. Derived once from the column type, never per row, so a group with no
// present rows still lands in the same output column as its populated peers.
// The column types ArgMaxPos/ArgMinPos order: the fixed-width numbers, bools
// and temporal types, each read exactly in its own domain.
namespace {
bool bw_supported(TypeId t) {
    return t == TypeId::Bool || is_signed_int_id(t) || is_unsigned_int_id(t);
}

// The type two bitwise parts meet in: the wider of one signedness, and of
// two signednesses a 64-bit one that finalize picks by the sign flags.
TypeId bw_type_meet(TypeId a, TypeId b, std::uint8_t& sign) {
    if (a == TypeId::Unknown || a == b) return b;
    if (b == TypeId::Unknown) return a;
    if (a == TypeId::Bool) return b;
    if (b == TypeId::Bool) return a;
    if (is_unsigned_int_id(a) != is_unsigned_int_id(b)) {
        sign |= BW_MIXED;
        return TypeId::Int64;
    }
    return byte_width(a).value_or(8) >= byte_width(b).value_or(8) ? a : b;
}

dstd::Error bw_refusal(AggOp op);

// Slot `slot` of `st` meets a part of type `t` with sign flags `sign`. A
// negative value and one past INT64_MAX meet as floats, which no bitwise op
// takes.
void bw_meet(AggState& st, std::size_t slot, TypeId t, std::uint8_t sign) {
    std::uint8_t& s = st.bw_sign[slot];
    s |= sign;
    st.bw_type[slot] = bw_type_meet(st.bw_type[slot], t, s);
    if ((s & (BW_NEG | BW_BIG)) == (BW_NEG | BW_BIG))
        st.udaf_note(bw_refusal(st.bw_op[slot]));
}

dstd::Error bw_refusal(AggOp op) {
    switch (op) {
        case AggOp::BitwiseAnd:
            return common::make_error<
                       "bitwise_and: the column must be an integer or a bool">(
                       common::ErrorCode::InvalidArgument)
                .error();
        case AggOp::BitwiseOr:
            return common::make_error<
                       "bitwise_or: the column must be an integer or a bool">(
                       common::ErrorCode::InvalidArgument)
                .error();
        default:
            return common::make_error<
                       "bitwise_xor: the column must be an integer or a bool">(
                       common::ErrorCode::InvalidArgument)
                .error();
    }
}

bool apos_supported(TypeId t) {
    return value_domain(t) == ValueDomain::Numeric;
}
}  // namespace

FieldStatDomain col_domain(TypeId t) {
    switch (t) {
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
            return FieldStatDomain::U64;
        case TypeId::Float16:
        case TypeId::Float32:
        case TypeId::Float64:
            return FieldStatDomain::F64;
        default:
            return FieldStatDomain::I64;
    }
}

// Types group_of can key on: String/Binary/LargeString/LargeBinary/
// FixedSizeBinary/Decimal128/Decimal256 via the bytes path (length-prefixed
// or fixed-width raw bytes into the key buffer), the rest read exactly by
// read_bits (Float16 through the F64 domain above, promoted to double so its
// key bits stay an injective function of the half bit pattern - see
// read_f64's exact Float16 decode). Anything else would key every row on the
// same zero and collapse the batch into one group. No default, so a new
// TypeId lands here.
static bool is_group_key_type(TypeId t) { return is_orderable_type(t); }

// A group key's byte-domain storage kind: which of skey_cols (bytes) /
// ikey_cols (int64 read_bits) it keys through.
bool is_bytes_key_type(TypeId t) {
    return value_domain(t) == ValueDomain::Bytes;
}

bool is_text_field_type(TypeId t) {
    const TypeId narrow = narrow_varwidth_type(t);
    return narrow == TypeId::String || narrow == TypeId::Binary;
}

// Raw value bits for a fixed-width cell, reinterpreted on finalize by the
// column's domain. Keeps first/last exact for every numeric type.
std::uint64_t read_bits(const Series& c, std::int64_t i, FieldStatDomain d) {
    switch (d) {
        case FieldStatDomain::F64:
            return std::bit_cast<std::uint64_t>(read_f64(c, i));
        case FieldStatDomain::U64:
            return read_u64(c, i);
        default:
            return std::bit_cast<std::uint64_t>(read_i64(c, i));
    }
}

namespace {

double read_as_double(const Series& c, std::int64_t i, FieldStatDomain d) {
    switch (d) {
        case FieldStatDomain::F64:
            return read_f64(c, i);
        case FieldStatDomain::U64:
            return static_cast<double>(read_u64(c, i));
        default:
            return static_cast<double>(read_i64(c, i));
    }
}

// Exact occupancy-endpoint read: an integer column keeps its raw u64/i64 so a
// timestamp above 2^53 stays exact; a Float64 column goes through double.
std::uint64_t read_u64_exact(const Series& c, std::int64_t i,
                             FieldStatDomain d) {
    switch (d) {
        case FieldStatDomain::F64:
            return static_cast<std::uint64_t>(read_f64(c, i));
        case FieldStatDomain::U64:
            return read_u64(c, i);
        default:
            return static_cast<std::uint64_t>(read_i64(c, i));
    }
}

void fs_add(FieldStat& fs, const Series& c, std::int64_t i, FieldStatDomain d) {
    switch (d) {
        case FieldStatDomain::F64:
            fs.add(read_f64(c, i));
            break;
        case FieldStatDomain::U64:
            fs.add(read_u64(c, i));
            break;
        default:
            fs.add(read_i64(c, i));
    }
}

// The type a text aggregate met as a non-null nested cell, set by cell_repr and
// read by agg_accumulate after its row loop, so the per-row path stays free of
// a result and a column that is all null or out of range is not refused.
thread_local TypeId t_nested_text_type = TypeId::Unknown;
thread_local bool t_has_nested_text = false;

// Generic string form of a cell, for ArgMax's repr and SetUnion's values:
// matches the View's to_str (std::to_string for numbers, the raw text for a
// String column) so the two engines agree on ArgMax/SetUnion output.
dstd::String cell_repr(const Series& c, std::int64_t i) {
    switch (c.type()) {
        case TypeId::String:
        case TypeId::LargeString:
        case TypeId::Binary:
        case TypeId::LargeBinary:
            return dstd::String(c.string_at(i));
        case TypeId::Decimal128: {
            dstd::String text;
            append_decimal128(text,
                              load_i128(c.data<std::uint8_t>() +
                                        static_cast<std::size_t>(i) * 16),
                              c.data_type().decimal_scale());
            return text;
        }
        // A nested cell has no integer to read; the integer reader would give
        // 0 for every row.
        case TypeId::List:
        case TypeId::LargeList:
        case TypeId::FixedSizeList:
        case TypeId::Struct:
            t_nested_text_type = c.type();
            t_has_nested_text = true;
            return {};
        default:
            break;
    }
    switch (col_domain(c.type())) {
        case FieldStatDomain::F64:
            return dstd::to_string(read_f64(c, i));
        case FieldStatDomain::U64:
            return dstd::to_string(read_u64(c, i));
        default:
            return dstd::to_string(read_i64(c, i));
    }
}

// SetUnion takes a String, Bool, number, date, timestamp or Decimal128 column,
// or a List of one of those, whose elements each join the group's set.
bool set_scalar_type(TypeId t) {
    return is_numeric(t) || t == TypeId::String || t == TypeId::LargeString ||
           t == TypeId::Bool || t == TypeId::Float16 || t == TypeId::Date32 ||
           t == TypeId::Date64 || t == TypeId::Timestamp ||
           t == TypeId::Decimal128;
}

// A date or timestamp joins only a typed set: its text would be a raw count
// of days or ticks.
bool set_takes(TypeId t, bool typed) {
    if (!set_scalar_type(t)) return false;
    return typed || (t != TypeId::Date32 && t != TypeId::Date64 &&
                     t != TypeId::Timestamp);
}

bool set_is_list(TypeId t) {
    return t == TypeId::List || t == TypeId::LargeList;
}

// Whether every value of `c` sits in a FLAT column, directly or in a chunk.
// The element readers in set_text index the data buffer of such a column.
bool leaves_flat(const dftu_series& c) {
    if (!c.is_chunked()) return c.encoding == Encoding::Flat;
    for (const dftu_nested& chunk : c.nested)
        if (!leaves_flat(*chunk.series)) return false;
    return true;
}

// One non-null element as set text: a float as the shortest text that parses
// back to the same value (never six fixed decimals), a string as itself. A
// typed Decimal128 keeps its 16 raw bytes, which finalize reads back.
dstd::String set_text(const Series& c, std::int64_t i, bool typed) {
    switch (c.type()) {
        case TypeId::String:
        case TypeId::LargeString:
            return dstd::String(c.string_at(i));
        case TypeId::Decimal128: {
            const dstd::StringView bytes = read_bytes(c, i);
            if (typed) return dstd::String(bytes);
            dstd::String text;
            append_decimal128(text, load_i128(bytes.data()),
                              c.data_type().decimal_scale());
            return text;
        }
        case TypeId::Float16:
            return dftracer::utils::dstd::double_text(read_f64(c, i));
        case TypeId::Float32:
            return dftracer::utils::dstd::float_text(
                static_cast<float>(read_f64(c, i)));
        case TypeId::Float64:
            return dftracer::utils::dstd::double_text(read_f64(c, i));
        default:
            return cell_repr(c, i);
    }
}

// False, with the value left out, for an untyped value that holds the
// separator; the caller reports it after the row loop.
bool set_insert(AggState::StringSet& set, dstd::String v, bool typed) {
    if (!typed && v.find(AGG_SET_SEP) != dstd::String::npos) return false;
    set.insert(std::move(v));
    return true;
}

// KMV element hash. XXH3 avalanches, which makes the bottom-k order (and the
// [0,1) normalization the estimator divides by) uniform.
std::uint64_t kmv_hash(dstd::StringView v) {
    return dftracer::utils::dstd::hash::xxh3_64(v);
}

}  // namespace

void AggStateDeleter::operator()(AggState* p) const noexcept { delete p; }

AggStatePtr agg_new(dstd::Vector<AggSpec> specs, dstd::Vector<AggDynSpec> dyn) {
    AggStatePtr s(new AggState());
    // The dyn finalize computes only these ops. Any other would come out as a
    // silent 0.0 in every group; agg_accumulate reports it.
    for (const AggDynSpec& d : dyn) {
        switch (d.op) {
            case AggOp::Count:
            case AggOp::Sum:
            case AggOp::Min:
            case AggOp::Max:
            case AggOp::SumSq:
            case AggOp::Mean:
            case AggOp::Var:
            case AggOp::Std:
            case AggOp::Skew:
            case AggOp::Kurt:
            case AggOp::Pct:
                break;
            default:
                if (s->init_error.empty())
                    s->init_error = dstd::fmt<
                        "group_by: dyn columns support count, sum, min, max, "
                        "sum_sq, mean, var, std, skew, kurt and pct; op {} "
                        "for prefix '{}' is not one of them">(
                        static_cast<int>(d.op), d.out_prefix);
        }
    }
    s->specs = std::move(specs);
    s->dyn_specs = std::move(dyn);
    s->init_layout();
    return s;
}

void agg_open_global_group(AggState& st) {
    if (st.nkeys == 0 && st.ngroups() == 0)
        st.find_or_add_group([](std::size_t) { return std::int64_t{0}; },
                             [](std::size_t) { return dstd::StringView{}; },
                             [](std::size_t) { return false; });
}

dstd::Result<void> agg_accumulate(AggState& st,
                                  dstd::Span<const Series* const> keys,
                                  dstd::Span<const Series* const> values,
                                  std::int64_t begin, std::int64_t end) {
    return agg_accumulate(st, keys, values, dstd::Vector<AggDynInput>{}, begin,
                          end);
}

namespace {

// A column as the plain loop reads it: one load per cell, widened to 8 bytes
// as read_bits widens it, the validity bitmap beside it.
struct Plain8 {
    const std::uint8_t* data = nullptr;
    const std::uint8_t* validity = nullptr;
    FieldStatDomain domain = FieldStatDomain::I64;
    std::uint8_t width = 8;  // bytes a cell: 1, 2 or 4 for an integer or f32
    bool f32 = false;        // a Float32 value cell, read as a double
    bool is_null(std::int64_t i) const {
        return validity && !((validity[i >> 3] >> (i & 7)) & 1);
    }
    std::uint64_t bits(std::int64_t i) const {
        const auto at = static_cast<std::size_t>(i);
        if (width == 8) [[likely]] {
            std::uint64_t v;
            std::memcpy(&v, data + at * 8, 8);
            return v;
        }
        return narrow_bits(at);
    }
    std::uint64_t narrow_bits(std::size_t at) const {
        if (f32) {
            float x;
            std::memcpy(&x, data + at * 4, 4);
            return std::bit_cast<std::uint64_t>(static_cast<double>(x));
        }
        const bool is_signed = domain == FieldStatDomain::I64;
        switch (width) {
            case 1:
                return is_signed ? static_cast<std::uint64_t>(
                                       static_cast<std::int8_t>(data[at]))
                                 : data[at];
            case 2: {
                std::uint16_t u;
                std::memcpy(&u, data + at * 2, 2);
                return is_signed ? static_cast<std::uint64_t>(
                                       static_cast<std::int16_t>(u))
                                 : u;
            }
            default: {
                std::uint32_t u;
                std::memcpy(&u, data + at * 4, 4);
                return is_signed ? static_cast<std::uint64_t>(
                                       static_cast<std::int32_t>(u))
                                 : u;
            }
        }
    }
    // The cell as a group key: a float's -0.0 and NaNs are one value each.
    std::uint64_t key_bits(std::int64_t i) const {
        const std::uint64_t v = bits(i);
        return domain == FieldStatDomain::F64 ? canonical_f64_bits(v) : v;
    }
};

// Whether a value of `c` in rows [begin, end) has the top bit of its integer
// domain: a negative signed value or an unsigned one past 2^63.
bool plain_top_bit(const Plain8& c, std::int64_t begin, std::int64_t end) {
    if (c.domain == FieldStatDomain::F64 ||
        (c.domain == FieldStatDomain::U64 && c.width < 8))
        return false;
    if (c.width == 8 && !c.validity) {
        std::uint64_t any = 0;
        for (std::int64_t i = begin; i < end; ++i) {
            std::uint64_t b;
            std::memcpy(&b, c.data + static_cast<std::size_t>(i) * 8, 8);
            any |= b;
        }
        return (any >> 63) != 0;
    }
    for (std::int64_t i = begin; i < end; ++i)
        if (!c.is_null(i) && (c.bits(i) >> 63) != 0) return true;
    return false;
}

bool plain8(const Series& c, Plain8& out) {
    out.f32 = false;
    const TypeId t = c.type();
    switch (t) {
        case TypeId::Int8:
        case TypeId::Uint8:
            out.width = 1;
            break;
        case TypeId::Int16:
        case TypeId::Uint16:
            out.width = 2;
            break;
        case TypeId::Int32:
        case TypeId::Uint32:
            out.width = 4;
            break;
        case TypeId::Int64:
        case TypeId::Uint64:
        case TypeId::Float64:
            out.width = 8;
            break;
        default:
            return false;
    }
    const dftu_series& h = *c.handle();
    if (h.encoding != Encoding::Flat || !h.data.block()) return false;
    out.data = h.data.data();
    out.validity = h.validity.block() ? h.validity.data() : nullptr;
    out.domain = col_domain(t);
    return true;
}

// A value column as plain8 reads it; a Float32 column too, widened to double.
bool plain_value(const Series& c, Plain8& out) {
    if (c.type() != TypeId::Float32) return plain8(c, out);
    const dftu_series& h = *c.handle();
    if (h.encoding != Encoding::Flat || !h.data.block()) return false;
    out.data = h.data.data();
    out.validity = h.validity.block() ? h.validity.data() : nullptr;
    out.domain = FieldStatDomain::F64;
    out.width = 4;
    out.f32 = true;
    return true;
}

// A key column as the plain loop reads it: a fixed-width cell, or a String's
// offsets and bytes (either width), the validity bitmap beside them.
struct PlainKey {
    Plain8 fixed;
    const std::int32_t* off32 = nullptr;
    const std::int64_t* off64 = nullptr;
    const char* text = nullptr;
    std::int64_t text_size = 0;
    // The code of row i is codes[i - first]. `dvals` holds the values of the
    // dictionary, or of the used entries alone when `row_codes` numbers them.
    const std::int32_t* codes = nullptr;
    std::int64_t first = 0;
    dstd::Vector<std::int32_t> row_codes;
    dstd::Vector<dstd::StringView> dvals;
    // One byte per value of `dvals`, 1 for a null one; empty when none is.
    dstd::Vector<std::uint8_t> null_entry;
    const std::uint8_t* views = nullptr;
    dstd::Vector<const char*> blob_data;
    bool is_str = false;
    bool has_nulls() const { return fixed.validity || !null_entry.empty(); }
    bool is_null(std::int64_t i) const {
        return fixed.is_null(i) ||
               (!null_entry.empty() &&
                null_entry[static_cast<std::size_t>(codes[i - first])]);
    }
    bool by_ref() const { return codes || views; }
    std::int64_t offset(std::int64_t i) const {
        return off64 ? off64[i] : off32[i];
    }
    dstd::StringView str(std::int64_t i) const {
        if (codes) return dvals[static_cast<std::size_t>(codes[i - first])];
        if (views) {
            const std::uint8_t* v = views + static_cast<std::size_t>(i) * 16;
            const auto decoded = decode_view(v);
            const auto n = static_cast<std::size_t>(decoded.size);
            if (decoded.size <= 12)
                return dstd::StringView(
                    reinterpret_cast<const char*>(decoded.inline_data), n);
            if (static_cast<std::size_t>(decoded.buffer_index) >=
                blob_data.size())
                return {};
            return dstd::StringView(
                blob_data[static_cast<std::size_t>(decoded.buffer_index)] +
                    decoded.offset,
                n);
        }
        if (off64)
            return dstd::StringView(
                text + off64[i],
                static_cast<std::size_t>(off64[i + 1] - off64[i]));
        return dstd::StringView(
            text + off32[i], static_cast<std::size_t>(off32[i + 1] - off32[i]));
    }
};

// The caller reads the rows [begin, end) of `out`.
bool plain_key(const Series& c, std::int64_t begin, std::int64_t end,
               PlainKey& out) {
    if (plain8(c, out.fixed)) return true;
    const dftu_series& h = *c.handle();
    const TypeId narrow = narrow_varwidth_type(h.type);
    if ((narrow != TypeId::String && narrow != TypeId::Binary) ||
        !h.data.block())
        return false;
    if (h.encoding == Encoding::Dictionary) {
        const dftu_series* child = h.child().get();
        if (!child) return false;
        out.is_str = true;
        out.fixed.validity = h.validity.block() ? h.validity.data() : nullptr;
        const bool few = few_dictionary_rows(end - begin, child->length);
        DictionaryEntries e =
            few ? used_entries(h, begin, end) : every_entry(h);
        if (e.missing) dstd::fatal("group key: a dictionary code has no entry");
        const auto size = static_cast<std::size_t>(e.size);
        out.dvals.resize(size);
        if (h.rowwise_nulls()) out.null_entry.assign(size + 1, 1);
        std::size_t present = 0;
        e.for_each_text(*child, 0, e.size,
                        [&](std::size_t j, dstd::StringView s) {
                            out.dvals[j] = s;
                            if (!out.null_entry.empty()) out.null_entry[j] = 0;
                            ++present;
                        });
        // Kept for few rows: with none, the column may still hold nulls.
        if (!few && present == size) out.null_entry.clear();
        out.codes = e.codes;
        if (few) out.first = begin;
        out.row_codes = std::move(e.places);
        return true;
    }
    if (h.encoding == Encoding::View) {
        out.views = h.data.data();
        if (h.blobs)
            for (const auto& b : *h.blobs)
                out.blob_data.push_back(
                    reinterpret_cast<const char*>(b.data()));
        out.is_str = true;
        out.fixed.validity = h.validity.block() ? h.validity.data() : nullptr;
        return true;
    }
    if (h.encoding != Encoding::Flat) return false;
    out.is_str = true;
    out.text = reinterpret_cast<const char*>(h.data.data());
    out.text_size = static_cast<std::int64_t>(h.data.size());
    out.fixed.validity = h.validity.block() ? h.validity.data() : nullptr;
    if (h.offsets.block() && h.wide_offsets())
        out.off64 = reinterpret_cast<const std::int64_t*>(h.offsets.data());
    else if (h.offsets.block())
        out.off32 = reinterpret_cast<const std::int32_t*>(h.offsets.data());
    else
        return false;
    return true;
}

// Whether the plain loop can run this state over the rows [begin, end) of these
// columns, and the column views it reads if so.
bool plain_shape(const AggState& st, dstd::Span<const Series* const> keys,
                 dstd::Span<const Series* const> values, std::int64_t begin,
                 std::int64_t end, dstd::Vector<PlainKey>& k,
                 dstd::Vector<Plain8>& v) {
    if (st.has_fl || st.has_arg || st.has_apos || st.has_bw || st.has_bitor ||
        st.has_prod || st.has_qv || st.has_msk || st.has_kmv || st.has_lst ||
        st.has_ss || st.has_co || st.has_set || st.has_occ || st.has_dyn ||
        st.has_udaf)
        return false;
    k.resize(keys.size());
    for (std::size_t j = 0; j < keys.size(); ++j)
        if (!plain_key(*keys[j], begin, end, k[j])) return false;
    v.resize(st.nf);
    for (std::size_t fj = 0; fj < st.nf; ++fj) {
        if (st.field_is_str[fj]) return false;
        if (!plain_value(*values[static_cast<std::size_t>(st.field_vc[fj])],
                         v[fj]))
            return false;
    }
    return true;
}

// The word table (AggState::fast_*): a key row as words, a fixed-width cell one
// word, a string of up to 16 bytes its length and two words.
constexpr std::uint64_t FAST_TAG = 0xFFFFFFFF00000000ULL;

std::size_t key_word_count(dstd::Span<const PlainKey> k) {
    std::size_t w = 0;
    for (const PlainKey& kk : k) w += kk.is_str ? 3 : 1;
    return w;
}

// Whether a key column is a float, so its cells need canonical bits.
bool any_float_key(dstd::Span<const PlainKey> k) {
    for (const PlainKey& kk : k)
        if (!kk.is_str && kk.fixed.domain == FieldStatDomain::F64) return true;
    return false;
}

// A cell's bits as a key: a float cell goes through canonical_f64_bits.
std::uint64_t canonical_key(const Plain8& c, std::uint64_t b) {
    return c.domain == FieldStatDomain::F64 ? canonical_f64_bits(b) : b;
}

// A string key cell as three words (length and two words of bytes); false
// for a string longer than 16 bytes.
DFTRACER_UTILS_ALWAYS_INLINE inline bool str_words(const PlainKey& kk,
                                                   std::int64_t i,
                                                   std::uint64_t* w) {
    if (kk.views) {
        // A view of up to 12 bytes holds them inline after its length: one
        // 16-byte load gives the words, with no read of a data buffer.
        const DecodedView d =
            decode_view<false>(kk.views + static_cast<std::size_t>(i) * 16);
        const auto len = static_cast<std::uint32_t>(d.size);
        if (len <= SHORT_VIEW_BYTES) {
            std::uint64_t a;
            std::uint32_t b;
            std::memcpy(&a, d.inline_data, 8);
            std::memcpy(&b, d.inline_data + 8, 4);
            if (len < 8) {
                a = len == 0 ? 0 : a & (~std::uint64_t{0} >> (64 - 8 * len));
                b = 0;
            } else if (len < 12) {
                b = len == 8 ? 0 : b & (~std::uint32_t{0} >> (96 - 8 * len));
            }
            w[0] = len;
            w[1] = a;
            w[2] = b;
            return true;
        }
    }
    if (kk.by_ref()) {
        const dstd::StringView sv = kk.str(i);
        const std::size_t n = sv.size();
        if (n > SHORT_TEXT_BYTES) return false;
        std::uint64_t a = 0, b = 0;
        if (n >= 8) {
            // Fixed loads, not a call: the second ends at the last byte and
            // shifts out the bytes the first holds.
            std::memcpy(&a, sv.data(), 8);
            if (n > 8) {
                std::memcpy(&b, sv.data() + n - 8, 8);
                b >>= 8 * (16 - n);
            }
        } else if (n > 0) {
            std::memcpy(&a, sv.data(), n);
        }
        w[0] = static_cast<std::uint64_t>(n);
        w[1] = a;
        w[2] = b;
        return true;
    }
    std::int64_t off, len;
    if (kk.off32) {
        off = kk.off32[i];
        len = kk.off32[i + 1] - off;
    } else {
        off = kk.off64[i];
        len = kk.off64[i + 1] - off;
    }
    if (len > SHORT_TEXT_BYTES) return false;
    std::uint64_t a = 0, b = 0;
    if (off + 16 <= kk.text_size) {
        std::memcpy(&a, kk.text + off, 8);
        std::memcpy(&b, kk.text + off + 8, 8);
        if (len < 8) {
            a = len == 0 ? 0 : a & (~std::uint64_t{0} >> (64 - 8 * len));
            b = 0;
        } else if (len < 16) {
            b = len == 8 ? 0 : b & (~std::uint64_t{0} >> (128 - 8 * len));
        }
    } else {
        std::memcpy(&a, kk.text + off,
                    static_cast<std::size_t>(std::min<std::int64_t>(len, 8)));
        if (len > 8)
            std::memcpy(&b, kk.text + off + 8,
                        static_cast<std::size_t>(len - 8));
    }
    w[0] = static_cast<std::uint64_t>(len);
    w[1] = a;
    w[2] = b;
    return true;
}

// Row i's key words; false for a string longer than 16 bytes.
DFTRACER_UTILS_ALWAYS_INLINE inline bool key_words(dstd::Span<const PlainKey> k,
                                                   bool any_float,
                                                   std::int64_t i,
                                                   std::uint64_t* w) {
    for (const PlainKey& kk : k) {
        if (!kk.is_str) {
            *w++ = any_float ? kk.fixed.key_bits(i) : kk.fixed.bits(i);
            continue;
        }
        if (!str_words(kk, i, w)) return false;
        w += 3;
    }
    return true;
}

// Independent products summed, so the words hash in parallel, then one mix.
DFTRACER_UTILS_ALWAYS_INLINE inline std::uint64_t hash_words(
    const std::uint64_t* w, std::size_t W) {
    std::uint64_t h = 0;
    constexpr std::uint64_t K = dftracer::utils::dstd::hash::GOLDEN_RATIO;
    std::uint64_t m = K;
    for (std::size_t j = 0; j < W; ++j, m += 2 * K) h += w[j] * m;
    return dftracer::utils::dstd::hash::splitmix64(h);
}

// The group in the word table with these words, or -1.
std::int64_t fast_lookup(const AggState& st, std::uint64_t h,
                         const std::uint64_t* w) {
    const std::size_t W = st.fast_stride;
    const std::size_t mask = st.fast_slots.size() - 1;
    const std::uint64_t tag = h & FAST_TAG;
    for (std::size_t s = static_cast<std::size_t>(h) & mask;;
         s = (s + 1) & mask) {
        const std::uint64_t e = st.fast_slots[s];
        if (e == AggState::FAST_NONE) return -1;
        if ((e & FAST_TAG) != tag) continue;
        const auto g = static_cast<std::size_t>(e & ~FAST_TAG);
        const std::uint64_t* gw = st.fast_words.data() + g * W;
        bool same = true;
        for (std::size_t j = 0; j < W; ++j) same &= gw[j] == w[j];
        if (same) return static_cast<std::int64_t>(g);
    }
}

void fast_place(AggState& st, std::uint64_t h, std::uint64_t g) {
    const std::size_t mask = st.fast_slots.size() - 1;
    std::size_t s = static_cast<std::size_t>(h) & mask;
    while (st.fast_slots[s] != AggState::FAST_NONE) s = (s + 1) & mask;
    st.fast_slots[s] = (h & FAST_TAG) | g;
}

// Record the newest group's words (null: not representable) in the table,
// growing it to stay under half full.
void fast_add(AggState& st, std::uint64_t h, const std::uint64_t* w) {
    const std::size_t W = st.fast_stride;
    const auto g = static_cast<std::uint64_t>(st.fast_hash.size());
    if (!w) {
        st.fast_hash.push_back(AggState::FAST_NONE);
        st.fast_words.insert(st.fast_words.end(), W, AggState::FAST_NONE);
        return;
    }
    if ((st.fast_hash.size() + 1) * 2 > st.fast_slots.size()) {
        st.fast_slots.assign(st.fast_slots.size() * 2, AggState::FAST_NONE);
        for (std::size_t o = 0; o < st.fast_hash.size(); ++o)
            if (st.fast_hash[o] != AggState::FAST_NONE)
                fast_place(st, st.fast_hash[o], o);
    }
    st.fast_hash.push_back(h);
    st.fast_words.insert(st.fast_words.end(), w, w + W);
    fast_place(st, h, g);
}

// Whether the word table takes this state over these keys (string keys,
// no nulls, every group so far seen through it), opening it on first use.
bool fast_open(AggState& st, dstd::Span<const PlainKey> k,
               bool any_keys = false) {
    if (st.fast_refused) return false;
    bool fast = any_keys;
    for (const PlainKey& kk : k) {
        fast |= kk.is_str;
        if (kk.has_nulls()) return false;
    }
    if (!fast) return false;
    if (st.fast_hash.size() != static_cast<std::size_t>(st.ngroups()) ||
        st.ngroups() >= (std::int64_t{1} << 30)) {
        st.fast_refused = true;
        return false;
    }
    if (st.fast_stride == 0) {
        st.fast_stride = key_word_count(k);
        st.fast_slots.assign(1024, AggState::FAST_NONE);
    }
    return true;
}

// The Welford step (cited at FieldStat) of FieldStat::add_double for the moment
// words (shift, cmean, cm2) of a light cell, in the same operations in the same
// order so a std column's bits equal the FieldStat route's. `n_prev` is the
// count before this value and `sum` the field's sum word before it, or null
// when the aggregates do not keep one (then a state whose moment words are all
// zero was built from zeros, so it is centred on 0, as FieldStat centres it on
// sum / n).
__attribute__((always_inline)) inline void light_moments(
    std::uint64_t* mom, const std::uint64_t* sum, std::uint64_t n_prev,
    FieldStatDomain domain, std::uint64_t bits) {
    double x;
    switch (domain) {
        case FieldStatDomain::F64:
            x = std::bit_cast<double>(bits);
            break;
        case FieldStatDomain::U64:
            x = static_cast<double>(bits);
            break;
        default:
            x = static_cast<double>(std::bit_cast<std::int64_t>(bits));
    }
    if (n_prev == 0) {  // the first value is the shift
        mom[0] = std::bit_cast<std::uint64_t>(x);
        mom[1] = 0;
        mom[2] = 0;
        return;
    }
    const double shift = std::bit_cast<double>(mom[0]);
    const double cmean = std::bit_cast<double>(mom[1]);
    const double cm2 = std::bit_cast<double>(mom[2]);
    double hi = shift, lo = cmean;
    if (shift == 0.0 && cmean == 0.0 && cm2 == 0.0) {  // FieldStat::centre
        double s = 0.0;
        if (sum) {
            switch (domain) {
                case FieldStatDomain::F64:
                    s = std::bit_cast<double>(*sum);
                    break;
                case FieldStatDomain::U64:
                    s = static_cast<double>(*sum);
                    break;
                default:
                    s = static_cast<double>(std::bit_cast<std::int64_t>(*sum));
            }
        }
        hi = s / static_cast<double>(n_prev);
        lo = 0.0;
    }
    const double n1 = static_cast<double>(n_prev);
    const double nn = n1 + 1.0;
    const double delta = (x - hi) - lo;  // x - mean, without losing digits
    const double dn = delta / nn;
    const double term1 = delta * dn * n1;
    mom[0] = std::bit_cast<std::uint64_t>(hi);
    mom[1] = std::bit_cast<std::uint64_t>(lo + dn);
    mom[2] = std::bit_cast<std::uint64_t>(cm2 + term1);
}

// One cell into field `f` of a light group row (the presence word, then the
// cells each field's `mask` names), in the cell's domain. Returns the wrap of
// an integer sum (+1 up, -1 down, 0 none) for AggState::light_carry.
__attribute__((always_inline)) inline int light_add(
    std::uint64_t* row, std::uint32_t off, std::uint8_t mask, std::size_t f,
    FieldStatDomain domain, std::uint64_t bits) {
    constexpr std::uint8_t SUM = AggState::LIGHT_SUM;
    constexpr std::uint8_t MIN = AggState::LIGHT_MIN;
    constexpr std::uint8_t MAX = AggState::LIGHT_MAX;
    constexpr std::uint8_t CNT = AggState::LIGHT_N;
    constexpr std::uint8_t MOM = AggState::LIGHT_MOM;
    std::uint64_t* c = row + off;
    bool empty;
    std::uint64_t n_prev = 0;
    if (mask & CNT) {
        n_prev = c[0];
        empty = n_prev == 0;
        ++c[0];
        ++c;
    } else {
        const std::uint64_t bit = std::uint64_t{1} << f;
        empty = (row[0] & bit) == 0;
        row[0] |= bit;
    }
    std::uint64_t* sum = (mask & SUM) ? c : nullptr;
    std::uint64_t* lo = (mask & MIN) ? c + ((mask & SUM) ? 1 : 0) : nullptr;
    std::uint64_t* hi =
        (mask & MAX) ? c + ((mask & SUM) ? 1 : 0) + ((mask & MIN) ? 1 : 0)
                     : nullptr;
    if (mask & MOM)  // before the sum word changes: the centre may read it
        light_moments(c + ((mask & SUM) ? 1 : 0) + ((mask & MIN) ? 1 : 0) +
                          ((mask & MAX) ? 1 : 0),
                      sum, n_prev, domain, bits);
    int wrap = 0;
    if (empty) {
        if (sum)  // a float sum starts from 0.0: the sum of -0.0 is 0.0
            *sum = domain == FieldStatDomain::F64
                       ? std::bit_cast<std::uint64_t>(
                             0.0 + std::bit_cast<double>(bits))
                       : bits;
        if (lo) *lo = bits;
        if (hi) *hi = bits;
    } else {
        switch (domain) {
            case FieldStatDomain::F64: {
                const double x = std::bit_cast<double>(bits);
                if (sum)
                    *sum = std::bit_cast<std::uint64_t>(
                        std::bit_cast<double>(*sum) + x);
                if (lo) {
                    double m = std::bit_cast<double>(*lo);
                    fold_min(m, x);
                    *lo = std::bit_cast<std::uint64_t>(m);
                }
                if (hi) {
                    double m = std::bit_cast<double>(*hi);
                    fold_max(m, x);
                    *hi = std::bit_cast<std::uint64_t>(m);
                }
                break;
            }
            case FieldStatDomain::I64: {
                const auto x = std::bit_cast<std::int64_t>(bits);
                if (sum) {
                    std::int64_t s = 0;
                    if (dstd::bits::add_overflow(
                            std::bit_cast<std::int64_t>(*sum), x, &s))
                        [[unlikely]]
                        wrap = x < 0 ? -1 : 1;
                    *sum = std::bit_cast<std::uint64_t>(s);
                }
                if (lo && x < std::bit_cast<std::int64_t>(*lo)) *lo = bits;
                if (hi && x > std::bit_cast<std::int64_t>(*hi)) *hi = bits;
                break;
            }
            case FieldStatDomain::U64:
                if (sum && dstd::bits::add_overflow(*sum, bits, sum))
                    [[unlikely]]
                    wrap = 1;
                if (lo && bits < *lo) *lo = bits;
                if (hi && bits > *hi) *hi = bits;
                break;
        }
    }
    return wrap;
}

// Out of line so the per-row loops that call it stay small enough to inline.
__attribute__((noinline, cold)) void add_carry(AggState& st, std::size_t slot,
                                               int wrap) {
    st.light_carry[slot] += wrap;
}

// find_or_add_group over a row's key words.
std::int64_t slow_group_words(AggState& st, dstd::Span<const PlainKey> k,
                              const std::uint64_t* w) {
    std::size_t at[64];
    for (std::size_t j = 0, p = 0; j < k.size(); ++j) {
        at[j] = p;
        p += k[j].is_str ? 3 : 1;
    }
    return st.find_or_add_group(
        [&](std::size_t j) { return static_cast<std::int64_t>(w[at[j]]); },
        [&](std::size_t j) -> dstd::StringView {
            return dstd::StringView(
                reinterpret_cast<const char*>(w + at[j] + 1),
                static_cast<std::size_t>(w[at[j]]));
        },
        [](std::size_t) { return false; });
}

bool light_reducers(const AggState& st) {
    for (const AggSpec& sp : st.specs)
        if (sp.op != AggOp::Count && sp.op != AggOp::CountValid &&
            sp.op != AggOp::Sum && sp.op != AggOp::Mean &&
            sp.op != AggOp::Min && sp.op != AggOp::Max)
            return false;
    return true;
}

// Every reducer reads only what a light row keeps: count, sum, mean, min and
// max, and a variance or standard deviation through the moment words.
bool light_cells(const AggState& st) {
    for (const AggSpec& sp : st.specs)
        if (sp.op != AggOp::Count && sp.op != AggOp::CountValid &&
            sp.op != AggOp::Sum && sp.op != AggOp::Mean &&
            sp.op != AggOp::Min && sp.op != AggOp::Max && sp.op != AggOp::Var &&
            sp.op != AggOp::Std)
            return false;
    return true;
}

// The tables of one summed column as a row loop reads them: the loop takes
// them once, and again after a group is added, since a load of one that a
// store may change is a load on every row.
struct SumCols {
    std::uint64_t* light;
    std::uint64_t* counts;
    std::size_t stride, word;
    std::size_t nf, field;
};

// Adds the cell `bits` to group g of summed column `t.field`, as light_add
// does; Counted keeps the count word of a mean before the sum. The row's own
// count is the caller's.
template <bool IsFloat, bool Counted>
DFTRACER_UTILS_ALWAYS_INLINE inline void sum_cell(AggState& st,
                                                  const SumCols& t,
                                                  std::size_t g,
                                                  std::uint64_t bits) {
    std::uint64_t* row = t.light + g * t.stride;
    std::uint64_t* sum = row + t.word;
    bool empty;
    if constexpr (Counted) {
        empty = sum[0] == 0;
        ++sum[0];
        ++sum;
    } else {
        const std::uint64_t flag = std::uint64_t{1} << t.field;
        empty = (row[0] & flag) == 0;
        row[0] |= flag;
    }
    if (empty) {
        *sum = IsFloat ? std::bit_cast<std::uint64_t>(
                             0.0 + std::bit_cast<double>(bits))
                       : bits;
    } else if constexpr (IsFloat) {
        *sum = std::bit_cast<std::uint64_t>(std::bit_cast<double>(*sum) +
                                            std::bit_cast<double>(bits));
    } else {
        const auto x = std::bit_cast<std::int64_t>(bits);
        std::int64_t r = 0;
        if (dstd::bits::add_overflow(std::bit_cast<std::int64_t>(*sum), x, &r))
            [[unlikely]]
            add_carry(st, g * t.nf + t.field, x < 0 ? -1 : 1);
        *sum = std::bit_cast<std::uint64_t>(r);
    }
}

std::atomic<std::uint64_t> group_lookups{0};

bool accumulate_plain(AggState& st, dstd::Span<const Series* const> keys,
                      dstd::Span<const Series* const> values,
                      std::int64_t begin, std::int64_t end) {
    dstd::Vector<PlainKey> k;
    dstd::Vector<Plain8> v;
    if (!plain_shape(st, keys, values, begin, end, k, v)) return false;
    const std::size_t nf = st.nf;
    // The higher moments are computed only when a reducer reads them; with
    // none, a fresh state takes the light accumulators.
    if (light_cells(st) && st.ngroups() == 0 && st.fstats.empty() &&
        !st.has_sketch) {
        st.light_on = true;
        st.init_light();
    }
    if (st.light_on)
        for (std::size_t fj = 0; fj < nf; ++fj)
            if (st.light_top[fj] == 0 && st.light_hides_top(fj) &&
                plain_top_bit(v[fj], begin, end))
                st.light_top[fj] = 1;
    // A light state keeps its moments in its own words; the field stats of a
    // state that is not light keep them only when a reducer reads them.
    const bool moments = st.light_on ? false : !light_reducers(st);
    // A quantile field's sketch keys for the chunk, one SIMD pass per field.
    dstd::Vector<dstd::Vector<std::int32_t>> sketch_keys;
    dstd::Vector<dstd::Vector<double>> sketch_vals;
    if (st.has_sketch) {
        const double lg = DDSketch{}.log_gamma();
        const auto clen = static_cast<std::size_t>(end - begin);
        sketch_keys.assign(st.n_sketch, {});
        sketch_vals.assign(st.n_sketch, {});
        for (std::size_t fj = 0; fj < nf; ++fj) {
            const int sk = st.field_sketch[fj];
            if (sk < 0) continue;
            dstd::Vector<double>& vals =
                sketch_vals[static_cast<std::size_t>(sk)];
            vals.resize(clen);
            for (std::size_t r = 0; r < clen; ++r) {
                const std::uint64_t bits =
                    v[fj].bits(begin + static_cast<std::int64_t>(r));
                switch (v[fj].domain) {
                    case FieldStatDomain::F64:
                        vals[r] = std::bit_cast<double>(bits);
                        break;
                    case FieldStatDomain::U64:
                        vals[r] = static_cast<double>(bits);
                        break;
                    case FieldStatDomain::I64:
                        vals[r] = static_cast<double>(
                            std::bit_cast<std::int64_t>(bits));
                        break;
                }
            }
            dstd::Vector<std::int32_t>& ks =
                sketch_keys[static_cast<std::size_t>(sk)];
            ks.resize(clen);
            sketch_bucket_keys(vals.data(), static_cast<std::int64_t>(clen), lg,
                               ks.data());
        }
    }

    // Up to three fixed-width keys over dense ranges: a direct table in front
    // of the hash map, indexed by the keys packed as mixed-radix digits, so the
    // common row is one load, one compare, no hash. A cache: a miss goes to
    // find_or_add_group and is written back; a chunk that widens a range
    // rebuilds the table empty, and one that widens it past the limit
    // switches the cache off until a call with more rows has a limit it fits.
    const std::int64_t* direct = nullptr;
    std::uint64_t span = 0;
    std::uint64_t lo_k[3] = {0, 0, 0}, stride[3] = {1, 1, 1};
    const std::size_t nk = k.size();
    bool all_fixed = nk >= 1 && nk <= 3;
    for (const PlainKey& kk : k) all_fixed &= !kk.is_str;
    const bool any_float = any_float_key(k);
    constexpr std::uint64_t MOST_SPAN = std::uint64_t{1} << 26;
    const std::uint64_t limit =
        std::min(static_cast<std::uint64_t>(
                     std::max<std::int64_t>(end - begin, st.rows_hint)) *
                         4 +
                     1024,
                 MOST_SPAN);
    if (all_fixed && st.direct_refused <= limit && end > begin) {
        std::uint64_t lo[3], hi[3];
        bool any = false;
        for (std::size_t j = 0; j < nk; ++j) {
            lo[j] = ~std::uint64_t{0};
            hi[j] = 0;
        }
        // One key, no nulls, is the common shape and gets a plain loop.
        if (nk == 1 && !k[0].fixed.validity && k[0].fixed.width == 8) {
            const std::uint8_t* d = k[0].fixed.data;
            if (k[0].fixed.domain == FieldStatDomain::F64) {
                for (std::int64_t i = begin; i < end; ++i) {
                    std::uint64_t b;
                    std::memcpy(&b, d + static_cast<std::size_t>(i) * 8, 8);
                    b = canonical_f64_bits(b);
                    lo[0] = std::min(lo[0], b);
                    hi[0] = std::max(hi[0], b);
                }
            } else {
                for (std::int64_t i = begin; i < end; ++i) {
                    std::uint64_t b;
                    std::memcpy(&b, d + static_cast<std::size_t>(i) * 8, 8);
                    lo[0] = std::min(lo[0], b);
                    hi[0] = std::max(hi[0], b);
                }
            }
            any = end > begin;
        } else {
            for (std::int64_t i = begin; i < end; ++i) {
                bool null = false;
                for (std::size_t j = 0; j < nk && !null; ++j)
                    null = k[j].is_null(i);
                if (null) continue;
                any = true;
                for (std::size_t j = 0; j < nk; ++j) {
                    const std::uint64_t b = k[j].fixed.key_bits(i);
                    lo[j] = std::min(lo[j], b);
                    hi[j] = std::max(hi[j], b);
                }
            }
        }
        if (any) {
            // Union with the ranges the table already covers.
            if (!st.direct_groups.empty())
                for (std::size_t j = 0; j < nk; ++j) {
                    lo[j] = std::min(lo[j], st.direct_lo[j]);
                    hi[j] = std::max(hi[j],
                                     st.direct_lo[j] + st.direct_span[j] - 1);
                }
            std::uint64_t total = 1;
            bool fits = true;
            for (std::size_t j = 0; j < nk && fits; ++j) {
                const std::uint64_t w = hi[j] - lo[j] + 1;
                fits = w != 0 && total <= MOST_SPAN / w;
                total *= w;
            }
            if (fits && total <= limit) {
                bool same = !st.direct_groups.empty();
                for (std::size_t j = 0; j < nk && same; ++j)
                    same = st.direct_lo[j] == lo[j] &&
                           st.direct_span[j] == hi[j] - lo[j] + 1;
                if (!same) {
                    st.direct_groups.assign(static_cast<std::size_t>(total),
                                            -1);
                    for (std::size_t j = 0; j < nk; ++j) {
                        st.direct_lo[j] = lo[j];
                        st.direct_span[j] = hi[j] - lo[j] + 1;
                    }
                }
                direct = st.direct_groups.data();
                span = st.direct_groups.size();
                std::uint64_t s = 1;
                for (std::size_t j = 0; j < nk; ++j) {
                    lo_k[j] = st.direct_lo[j];
                    stride[j] = s;
                    s *= st.direct_span[j];
                }
            } else {
                st.direct_refused = fits ? total : AggState::NO_DIRECT;
                st.direct_groups.clear();
            }
        }
    }

    // One 8-byte value column summed, or summed and counted (a mean), the
    // most common shapes: its cells go straight into the light rows, with the
    // same bits light_add gives.
    const bool sum_one =
        st.light_on && nf == 1 && v[0].width == 8 &&
        (st.light_mask[0] == AggState::LIGHT_SUM ||
         st.light_mask[0] == (AggState::LIGHT_SUM | AggState::LIGHT_N)) &&
        (v[0].domain == FieldStatDomain::I64 ||
         v[0].domain == FieldStatDomain::F64);
    const bool sum_float = sum_one && v[0].domain == FieldStatDomain::F64;
    const bool sum_counted =
        sum_one && (st.light_mask[0] & AggState::LIGHT_N) != 0;
    // Two or more columns, each only summed or averaged, as integers or
    // doubles: one key lookup a row, then each column's cell.
    constexpr std::size_t SUM_COLS_MAX = 16;
    bool sum_many = st.light_on && nf >= 2 && nf <= SUM_COLS_MAX;
    for (std::size_t fj = 0; sum_many && fj < nf; ++fj) {
        const std::uint8_t m = st.light_mask[fj];
        sum_many = (m == AggState::LIGHT_SUM ||
                    m == (AggState::LIGHT_SUM | AggState::LIGHT_N)) &&
                   (v[fj].domain == FieldStatDomain::F64
                        ? true
                        : v[fj].domain == FieldStatDomain::I64);
    }
    auto sum_tables = [&](std::size_t fj = 0) {
        return SumCols{st.light.data(),
                       st.counts.data(),
                       st.light_stride,
                       st.light_off[fj],
                       nf,
                       fj};
    };
    auto sum_row = [&]<bool IsFloat, bool Counted>(
                       const SumCols& t, std::size_t g,
                       std::int64_t i) DFTRACER_UTILS_ALWAYS_INLINE {
        if (g == st.group_first_row.size())
            st.group_first_row.push_back(st.row_of(i));
        else if (st.row_ids && st.row_ids[i] < st.group_first_row[g])
            st.group_first_row[g] = st.row_ids[i];
        std::uint64_t bits;
        std::memcpy(&bits, v[0].data + static_cast<std::size_t>(i) * 8, 8);
        t.counts[g]++;
        sum_cell<IsFloat, Counted>(st, t, g, bits);
    };

    // The layout of each column's light cells, copied once: a byte read from
    // the state is read again after every store of a cell, which may alias it.
    struct LightCol {
        std::uint32_t off;
        std::uint8_t mask;
        FieldStatDomain domain;
    };
    constexpr std::size_t LIGHT_COLS_MAX = 16;
    LightCol lcols[LIGHT_COLS_MAX];
    const bool lcols_ok = st.light_on && nf <= LIGHT_COLS_MAX;
    if (lcols_ok)
        for (std::size_t fj = 0; fj < nf; ++fj)
            lcols[fj] = {st.light_off[fj], st.light_mask[fj], v[fj].domain};

    // Add row i to group g.
    auto add_row = [&]<bool Moments, bool Nulls>(
                       std::int64_t g,
                       std::int64_t i) DFTRACER_UTILS_ALWAYS_INLINE {
        if (static_cast<std::size_t>(g) == st.group_first_row.size())
            st.group_first_row.push_back(st.row_of(i));
        else if (st.row_ids && st.row_ids[i] < st.group_first_row[g])
            st.group_first_row[g] = st.row_ids[i];  // gathered rows: any order
        st.counts[static_cast<std::size_t>(g)]++;
        if constexpr (!Moments) {
            if (st.light_on) {
                std::uint64_t* lr =
                    st.light.data() +
                    static_cast<std::size_t>(g) * st.light_stride;
                if (lcols_ok) {
                    for (std::size_t fj = 0; fj < nf; ++fj) {
                        const Plain8& c = v[fj];
                        if (Nulls && c.is_null(i)) continue;
                        if (const int wr = light_add(
                                lr, lcols[fj].off, lcols[fj].mask, fj,
                                lcols[fj].domain, c.bits(i))) [[unlikely]]
                            add_carry(st, static_cast<std::size_t>(g) * nf + fj,
                                      wr);
                    }
                    return;
                }
                for (std::size_t fj = 0; fj < nf; ++fj) {
                    const Plain8& c = v[fj];
                    if (Nulls && c.is_null(i)) continue;
                    if (const int wr =
                            light_add(lr, st.light_off[fj], st.light_mask[fj],
                                      fj, c.domain, c.bits(i))) [[unlikely]]
                        add_carry(st, static_cast<std::size_t>(g) * nf + fj,
                                  wr);
                }
                return;
            }
        }
        FieldStat* fs = st.fstats.data() + static_cast<std::size_t>(g) * nf;
        for (std::size_t fj = 0; fj < nf; ++fj) {
            const Plain8& c = v[fj];
            if (Nulls && c.is_null(i)) continue;
            const std::uint64_t bits = c.bits(i);
            if (st.has_sketch && st.field_sketch[fj] >= 0) {
                const auto sk = static_cast<std::size_t>(st.field_sketch[fj]);
                const auto r = static_cast<std::size_t>(i - begin);
                st.sketches[static_cast<std::size_t>(g) * st.n_sketch + sk]
                    .add_key(sketch_keys[sk][r], sketch_vals[sk][r]);
            }
            switch (c.domain) {
                case FieldStatDomain::F64:
                    fs[fj].add_with<Moments>(std::bit_cast<double>(bits));
                    break;
                case FieldStatDomain::U64:
                    fs[fj].add_with<Moments>(bits);
                    break;
                case FieldStatDomain::I64:
                    fs[fj].add_with<Moments>(std::bit_cast<std::int64_t>(bits));
                    break;
            }
        }
    };
    // Runs `loop` with the cheapest way to add a row: one summed column goes
    // straight into its light row, any other shape through add_row. The choice
    // is made once, so a loop of another shape carries no test of it.
    auto add_rows = [&]<bool Moments, bool Nulls>(auto&& loop) {
        if constexpr (!Moments && !Nulls) {
            if (sum_one) {
                auto sum = [&]<bool IsFloat, bool Counted>() {
                    loop([&](std::int64_t g, std::int64_t i) {
                        sum_row.template operator()<IsFloat, Counted>(
                            sum_tables(), static_cast<std::size_t>(g), i);
                    });
                };
                if (sum_float) {
                    if (sum_counted)
                        sum.template operator()<true, true>();
                    else
                        sum.template operator()<true, false>();
                } else {
                    if (sum_counted)
                        sum.template operator()<false, true>();
                    else
                        sum.template operator()<false, false>();
                }
                return;
            }
        }
        loop([&](std::int64_t g, std::int64_t i) {
            add_row.template operator()<Moments, Nulls>(g, i);
        });
    };
    std::uint64_t lookups = 0;
    auto slow_group = [&](std::int64_t i) {
        ++lookups;
        return st.find_or_add_group(
            [&](std::size_t j) {
                return static_cast<std::int64_t>(k[j].fixed.key_bits(i));
            },
            [&](std::size_t j) -> dstd::StringView { return k[j].str(i); },
            [&](std::size_t j) { return k[j].is_null(i); });
    };

    // A batch of rows resolves its groups first and adds them after, each
    // pass touching the table's lines for rows ahead, so the loads a row
    // depends on overlap instead of stalling one after another.
    constexpr std::int64_t BATCH = 1024;
    constexpr std::int64_t AHEAD = 16;
    dstd::Vector<std::int64_t> groups(static_cast<std::size_t>(BATCH));
    auto sum_batch = [&]<bool IsFloat, bool Counted>(std::int64_t b0,
                                                     std::int64_t m) {
        const SumCols t = sum_tables();
        for (std::int64_t r = 0; r < m; ++r) {
            if (r + AHEAD < m) {
                const auto ga = static_cast<std::size_t>(
                    groups[static_cast<std::size_t>(r + AHEAD)]);
                dstd::bits::prefetch_write(t.light + ga * t.stride);
                dstd::bits::prefetch_write(t.counts + ga);
            }
            sum_row.template operator()<IsFloat, Counted>(
                t,
                static_cast<std::size_t>(groups[static_cast<std::size_t>(r)]),
                b0 + r);
        }
    };
    auto add_batch = [&]<bool Moments, bool Nulls>(std::int64_t b0,
                                                   std::int64_t m) {
        if constexpr (!Moments && !Nulls) {
            if (sum_one) {
                if (sum_float) {
                    if (sum_counted)
                        sum_batch.template operator()<true, true>(b0, m);
                    else
                        sum_batch.template operator()<true, false>(b0, m);
                } else {
                    if (sum_counted)
                        sum_batch.template operator()<false, true>(b0, m);
                    else
                        sum_batch.template operator()<false, false>(b0, m);
                }
                return;
            }
        }
        for (std::int64_t r = 0; r < m; ++r) {
            // No prefetch of an empty stats array: a prefetch of address
            // zero walks the page tables for nothing.
            if (r + AHEAD < m) {
                const auto ga = static_cast<std::size_t>(
                    groups[static_cast<std::size_t>(r + AHEAD)]);
                if (nf > 0) {
                    if (st.light_on)
                        dstd::bits::prefetch_write(st.light.data() +
                                                   ga * st.light_stride);
                    else
                        dstd::bits::prefetch_write(st.fstats.data() + ga * nf);
                }
                dstd::bits::prefetch_write(st.counts.data() + ga);
            }
            add_row.template operator()<Moments, Nulls>(
                groups[static_cast<std::size_t>(r)], b0 + r);
        }
    };

    // The row loop, instantiated once per (moments, nulls-anywhere) so
    // neither test sits inside it.
    auto run = [&]<bool Moments, bool Nulls, std::size_t NK, bool Float>() {
        // NK is the key count the packing unrolls over; 0 leaves the cache
        // off (a string key, or more keys than it covers). Float says a key
        // is a float, so an integer key pays no test per row.
        auto packed = [&](std::int64_t i) {
            std::uint64_t at = 0;
            for (std::size_t j = 0; j < NK; ++j) {
                const std::uint64_t b = k[j].fixed.bits(i);
                if constexpr (Float)
                    at += (canonical_key(k[j].fixed, b) - lo_k[j]) * stride[j];
                else
                    at += (b - lo_k[j]) * stride[j];
            }
            return at;
        };
        auto key_null = [&](std::int64_t i) {
            for (std::size_t j = 0; j < NK; ++j)
                if (k[j].is_null(i)) return true;
            return false;
        };
        // No key: the one group, made on the first row.
        if (nk == 0) {
            add_rows.template operator()<Moments, Nulls>([&](auto&& add) {
                for (std::int64_t i = begin; i < end; ++i)
                    add(i == begin ? slow_group(i) : 0, i);
            });
            return;
        }
        // The rows of a direct table, keys with no nulls, each as cell(g, i).
        // The loop keeps what it reads in locals, and only after a group is
        // added does reload() take the state's tables again.
        auto direct_rows = [&](auto&& reload,
                               auto&& cell) DFTRACER_UTILS_ALWAYS_INLINE {
            constexpr std::size_t KEYS = NK > 0 ? NK : 1;
            Plain8 kc[KEYS];
            std::uint64_t lo_l[KEYS], stride_l[KEYS];
            for (std::size_t j = 0; j < KEYS; ++j) {
                kc[j] = k[j].fixed;
                lo_l[j] = lo_k[j];
                stride_l[j] = stride[j];
            }
            const std::int64_t* const dir = direct;
            const std::uint64_t room = span;
            const std::int64_t* const rid = st.row_ids;
            const std::int64_t last = end;
            std::int64_t* first = st.group_first_row.data();
            for (std::int64_t i = begin; i < last; ++i) {
                std::uint64_t at = 0;
                for (std::size_t j = 0; j < KEYS; ++j) {
                    const std::uint64_t b = kc[j].bits(i);
                    if constexpr (Float)
                        at += (canonical_key(kc[j], b) - lo_l[j]) * stride_l[j];
                    else
                        at += (b - lo_l[j]) * stride_l[j];
                }
                std::int64_t g = at < room ? dir[at] : -1;
                if (g < 0) [[unlikely]] {
                    g = slow_group(i);
                    if (at < room)
                        st.direct_groups[static_cast<std::size_t>(at)] = g;
                    if (static_cast<std::size_t>(g) ==
                        st.group_first_row.size())
                        st.group_first_row.push_back(st.row_of(i));
                    else if (rid && rid[i] < st.group_first_row[g])
                        st.group_first_row[g] = rid[i];
                    reload();
                    first = st.group_first_row.data();
                } else if (rid && rid[i] < first[g]) {
                    first[g] = rid[i];
                }
                cell(static_cast<std::size_t>(g), i);
            }
        };
        // One summed column.
        auto sum_loop = [&]<bool IsFloat, bool Counted>() {
            const Plain8 vc = v[0];
            SumCols t = sum_tables();
            direct_rows(
                [&]() DFTRACER_UTILS_ALWAYS_INLINE { t = sum_tables(); },
                [&](std::size_t g, std::int64_t i)
                    DFTRACER_UTILS_ALWAYS_INLINE {
                        t.counts[g]++;
                        sum_cell<IsFloat, Counted>(st, t, g, vc.bits(i));
                    });
        };
        auto sum_cols = [&]() {
            Plain8 vc[SUM_COLS_MAX];
            SumCols t[SUM_COLS_MAX];
            std::uint8_t kind[SUM_COLS_MAX];
            for (std::size_t fj = 0; fj < nf; ++fj) {
                vc[fj] = v[fj];
                kind[fj] = static_cast<std::uint8_t>(
                    (v[fj].domain == FieldStatDomain::F64 ? 1 : 0) |
                    ((st.light_mask[fj] & AggState::LIGHT_N) != 0 ? 2 : 0));
            }
            auto tables = [&] {
                for (std::size_t fj = 0; fj < nf; ++fj) t[fj] = sum_tables(fj);
            };
            tables();
            direct_rows(
                tables, [&](std::size_t g,
                            std::int64_t i) DFTRACER_UTILS_ALWAYS_INLINE {
                    t[0].counts[g]++;
                    for (std::size_t fj = 0; fj < nf; ++fj) {
                        const std::uint64_t bits = vc[fj].bits(i);
                        switch (kind[fj]) {
                            case 0:
                                sum_cell<false, false>(st, t[fj], g, bits);
                                break;
                            case 1:
                                sum_cell<true, false>(st, t[fj], g, bits);
                                break;
                            case 2:
                                sum_cell<false, true>(st, t[fj], g, bits);
                                break;
                            default:
                                sum_cell<true, true>(st, t[fj], g, bits);
                        }
                    }
                });
        };
        // Light columns of any other mix of reducers, each cell through
        // light_add.
        auto light_cols = [&]() {
            Plain8 vc[LIGHT_COLS_MAX];
            LightCol lc[LIGHT_COLS_MAX];
            for (std::size_t fj = 0; fj < nf; ++fj) {
                vc[fj] = v[fj];
                lc[fj] = lcols[fj];
            }
            const std::size_t words = st.light_stride;
            std::uint64_t* light = st.light.data();
            auto* counts = st.counts.data();
            direct_rows(
                [&]() DFTRACER_UTILS_ALWAYS_INLINE {
                    light = st.light.data();
                    counts = st.counts.data();
                },
                [&](std::size_t g, std::int64_t i)
                    DFTRACER_UTILS_ALWAYS_INLINE {
                        counts[g]++;
                        std::uint64_t* lr = light + g * words;
                        for (std::size_t fj = 0; fj < nf; ++fj)
                            if (const int wr = light_add(
                                    lr, lc[fj].off, lc[fj].mask, fj,
                                    lc[fj].domain, vc[fj].bits(i))) [[unlikely]]
                                add_carry(st, g * nf + fj, wr);
                    });
        };
        if constexpr (!Moments && !Nulls && NK > 0) {
            if (sum_many && direct != nullptr) {
                sum_cols();
                return;
            }
            if (sum_one && direct != nullptr) {
                if (sum_float) {
                    if (sum_counted)
                        sum_loop.template operator()<true, true>();
                    else
                        sum_loop.template operator()<true, false>();
                } else {
                    if (sum_counted)
                        sum_loop.template operator()<false, true>();
                    else
                        sum_loop.template operator()<false, false>();
                }
                return;
            }
            if (lcols_ok && direct != nullptr) {
                light_cols();
                return;
            }
        }
        add_rows.template operator()<Moments, Nulls>([&](auto&& add) {
            for (std::int64_t i = begin; i < end; ++i) {
                std::int64_t g = -1;
                std::uint64_t at = 0;
                const bool cached =
                    NK > 0 && direct && (!Nulls || !key_null(i));
                if (cached) {
                    at = packed(i);
                    g = at < span ? direct[at] : -1;
                }
                if (g < 0) {
                    g = slow_group(i);
                    if (cached && at < span)
                        st.direct_groups[static_cast<std::size_t>(at)] = g;
                }
                add(g, i);
            }
        });
    };

    // The string-keyed row loop over the word table, a batch at a time: the
    // key words and hashes; a slot read per row with the slots ahead on
    // their way, which names a candidate group and starts its words and
    // stats loading; the words compared; the rows added. A row whose
    // candidate is wrong or missing takes the scalar path.
    // ONE_STR: the key is one text column, three words a row, so the word
    // loops below unroll.
    auto run_fast = [&]<bool Moments, bool Nulls, bool ONE_STR>() {
        const std::size_t W = ONE_STR ? 3 : st.fast_stride;
        dstd::Vector<std::uint64_t> words(static_cast<std::size_t>(BATCH) * W);
        dstd::Vector<std::uint64_t> hashes(static_cast<std::size_t>(BATCH));
        dstd::Vector<std::uint8_t> packable(static_cast<std::size_t>(BATCH));
        dstd::Vector<std::int64_t> cand(static_cast<std::size_t>(BATCH));
        for (std::int64_t b0 = begin; b0 < end; b0 += BATCH) {
            const std::int64_t m = std::min(BATCH, end - b0);
            for (std::int64_t r = 0; r < m; ++r) {
                std::uint64_t* w =
                    words.data() + static_cast<std::size_t>(r) * W;
                bool ok;
                if constexpr (ONE_STR)
                    ok = str_words(k[0], b0 + r, w);
                else
                    ok = key_words(k, any_float, b0 + r, w);
                packable[static_cast<std::size_t>(r)] = ok;
                hashes[static_cast<std::size_t>(r)] = ok ? hash_words(w, W) : 0;
            }
            const std::size_t mask = st.fast_slots.size() - 1;
            for (std::int64_t r = 0; r < std::min(m, AHEAD); ++r)
                dstd::bits::prefetch_read(
                    st.fast_slots.data() +
                    (static_cast<std::size_t>(
                         hashes[static_cast<std::size_t>(r)]) &
                     mask));
            for (std::int64_t r = 0; r < m; ++r) {
                if (r + AHEAD < m)
                    dstd::bits::prefetch_read(
                        st.fast_slots.data() +
                        (static_cast<std::size_t>(
                             hashes[static_cast<std::size_t>(r + AHEAD)]) &
                         mask));
                const std::uint64_t h = hashes[static_cast<std::size_t>(r)];
                const std::uint64_t e =
                    st.fast_slots[static_cast<std::size_t>(h) & mask];
                std::int64_t g = -1;
                if (packable[static_cast<std::size_t>(r)] &&
                    e != AggState::FAST_NONE &&
                    (e & FAST_TAG) == (h & FAST_TAG)) {
                    g = static_cast<std::int64_t>(e & ~FAST_TAG);
                    const auto gi = static_cast<std::size_t>(g);
                    dstd::bits::prefetch_read(st.fast_words.data() + gi * W);
                    if (nf > 0) {
                        if (st.light_on)
                            dstd::bits::prefetch_write(st.light.data() +
                                                       gi * st.light_stride);
                        else
                            dstd::bits::prefetch_write(st.fstats.data() +
                                                       gi * nf);
                    }
                    dstd::bits::prefetch_write(st.counts.data() + gi);
                }
                cand[static_cast<std::size_t>(r)] = g;
            }
            for (std::int64_t r = 0; r < m; ++r) {
                const std::int64_t i = b0 + r;
                const std::uint64_t* w =
                    words.data() + static_cast<std::size_t>(r) * W;
                std::int64_t g = cand[static_cast<std::size_t>(r)];
                if (g >= 0) {
                    const std::uint64_t* gw =
                        st.fast_words.data() + static_cast<std::size_t>(g) * W;
                    bool same = true;
                    for (std::size_t j = 0; j < W; ++j) same &= gw[j] == w[j];
                    if (!same) g = -1;
                }
                if (g < 0) {
                    if (packable[static_cast<std::size_t>(r)]) {
                        const std::uint64_t h =
                            hashes[static_cast<std::size_t>(r)];
                        g = fast_lookup(st, h, w);
                        if (g < 0) {
                            g = slow_group(i);
                            if (static_cast<std::size_t>(g) ==
                                st.fast_hash.size())
                                fast_add(st, h, w);
                        }
                    } else {
                        g = slow_group(i);
                        if (static_cast<std::size_t>(g) == st.fast_hash.size())
                            fast_add(st, 0, nullptr);
                    }
                }
                groups[static_cast<std::size_t>(r)] = g;
            }
            add_batch.template operator()<Moments, Nulls>(b0, m);
        }
    };
    // One dictionary key: each distinct value finds its group once, the first
    // time a row shows it, so the groups appear in first-seen row order and the
    // later rows are one table load. The word table, if open, is kept in step.
    auto run_dict = [&]<bool Moments, bool Nulls>(bool fast) {
        const PlainKey& kk = k[0];
        dstd::Vector<std::int32_t> code_group(kk.dvals.size(), -1);
        std::uint64_t w[3];
        add_rows.template operator()<Moments, Nulls>([&](auto&& add) {
            for (std::int64_t i = begin; i < end; ++i) {
                std::int64_t g;
                if (kk.is_null(i)) {
                    g = slow_group(i);
                } else {
                    std::int32_t& cg = code_group[static_cast<std::size_t>(
                        kk.codes[i - kk.first])];
                    if (cg < 0) {
                        cg = static_cast<std::int32_t>(slow_group(i));
                        if (fast && static_cast<std::size_t>(cg) ==
                                        st.fast_hash.size()) {
                            if (key_words(k, any_float, i, w))
                                fast_add(st, hash_words(w, 3), w);
                            else
                                fast_add(st, 0, nullptr);
                        }
                    }
                    g = cg;
                }
                add(g, i);
            }
        });
    };
    bool nulls = false;
    for (const PlainKey& kk : k) nulls |= kk.has_nulls();
    for (const Plain8& c : v) nulls |= c.validity != nullptr;
    const bool fast = fast_open(st, k);
    const bool dict_key = k.size() == 1 && k[0].codes != nullptr;
    const std::size_t dk = direct ? nk : 0;
    auto dispatch = [&]<bool Moments, bool Nulls>() {
        if (dict_key) {
            run_dict.template operator()<Moments, Nulls>(fast);
            return;
        }
        if (fast) {
            if (k.size() == 1 && k[0].is_str)
                run_fast.template operator()<Moments, Nulls, true>();
            else
                run_fast.template operator()<Moments, Nulls, false>();
            return;
        }
        switch (dk) {
            case 1:
                if (any_float)
                    run.template operator()<Moments, Nulls, 1, true>();
                else
                    run.template operator()<Moments, Nulls, 1, false>();
                break;
            case 2:
                if (any_float)
                    run.template operator()<Moments, Nulls, 2, true>();
                else
                    run.template operator()<Moments, Nulls, 2, false>();
                break;
            case 3:
                if (any_float)
                    run.template operator()<Moments, Nulls, 3, true>();
                else
                    run.template operator()<Moments, Nulls, 3, false>();
                break;
            default:
                run.template operator()<Moments, Nulls, 0, false>();
        }
    };
    if (moments) {
        if (nulls)
            dispatch.template operator()<true, true>();
        else
            dispatch.template operator()<true, false>();
    } else {
        if (nulls)
            dispatch.template operator()<false, true>();
        else
            dispatch.template operator()<false, false>();
    }
    group_lookups.fetch_add(lookups, std::memory_order_relaxed);
    return true;
}

// How a key or a field of a state changes to take a column of another type.
// A trace scan infers a column's type per batch, so one column can be an
// integer in one batch and a float or text in the next.
enum class Widen : std::uint8_t { None, Float, Json, Clash };

// A type to_json_series writes as JSON text.
bool json_text_type(TypeId t) {
    return t == TypeId::String || t == TypeId::Bool || is_numeric(t);
}

// Key k of `st` against a column of type `t`: an integer and a float meet as
// floats, as a concat promotes them; text with a number or a bool meets as
// JSON text, so each key keeps its JSON type, as an indexed scan gives it.
// Whether key k of `st` holds JSON text; a state may keep no flags.
bool json_key(const AggState& st, std::size_t k) {
    return k < st.key_json.size() && st.key_json[k] != 0;
}

// Whether key k of `st` has a type its cells are kept as. A seeded state
// keeps text keys under a placeholder type.
bool key_typed(const AggState& st, std::size_t k) {
    const TypeId t = st.key_type[k];
    return t != TypeId::Unknown &&
           (st.key_is_bytes[k] != 0) == is_bytes_key_type(t);
}

Widen key_widen(const AggState& st, std::size_t k, TypeId t, bool json) {
    const TypeId s = st.key_type[k];
    const bool sj = json_key(st, k);
    if ((s == t && sj == json) || t == TypeId::Unknown || !key_typed(st, k))
        return Widen::None;
    const bool sb = st.key_is_bytes[k] != 0;
    const bool tb = is_bytes_key_type(t);
    if (!sb && !tb)
        return is_numeric(s) && is_numeric(t) &&
                       col_domain(t) != st.key_domain[k]
                   ? Widen::Float
                   : Widen::None;
    if (sb && tb && sj == json) return Widen::None;
    return (sj || json_text_type(s)) && (json || json_text_type(t))
               ? Widen::Json
               : Widen::Clash;
}

// Field fj of `st` against a value column of type `t`.
Widen field_widen(const AggState& st, std::size_t fj, TypeId t) {
    const TypeId s = st.field_type[fj];
    if (s == t || s == TypeId::Unknown || t == TypeId::Unknown ||
        fj >= st.field_is_str.size() || fj >= st.field_domain.size())
        return Widen::None;
    const TypeId n = narrow_varwidth_type(t);
    const bool text = n == TypeId::String || n == TypeId::Binary;
    if (text != (st.field_is_str[fj] != 0)) return Widen::Clash;
    return is_numeric(s) && is_numeric(t) &&
                   col_domain(t) != st.field_domain[fj]
               ? Widen::Float
               : Widen::None;
}

dstd::Result<void> key_clash(const AggState& st, std::size_t k, TypeId t) {
    return common::make_error<
        "group_by: key column {} is {} in one part and {} in another, which "
        "share no key type">(common::ErrorCode::InvalidArgument, k,
                             type_name(st.key_type[k]), type_name(t));
}

bool reads_text(AggOp op) {
    return op == AggOp::CountValid || op == AggOp::First || op == AggOp::Last;
}

// The error for an aggregate that reads a text column as numbers.
dstd::Result<void> text_reduced(const AggSpec& s) {
    return common::make_error<
        "group_by: aggregate '{}' reduces a String column numerically; only "
        "count_valid, first and last apply to strings">(
        common::ErrorCode::InvalidArgument, s.out);
}

dstd::Result<void> field_clash(const AggState& st, std::size_t fj) {
    for (std::size_t s = 0; s < st.specs.size(); ++s) {
        if (st.spec_field[s] != static_cast<int>(fj)) continue;
        if (!reads_text(st.specs[s].op)) return text_reduced(st.specs[s]);
        return common::make_error<
            "group_by: aggregate '{}' reads a column that holds text in one "
            "part and numbers in another">(common::ErrorCode::InvalidArgument,
                                           st.specs[s].out);
    }
    return common::make_error<
        "group_by: a value column holds text in one part and numbers in "
        "another">(common::ErrorCode::InvalidArgument);
}

// The buckets rebuilt from the key columns after a key changed form, and the
// caches in front of them dropped.
void rekey(AggState& st) {
    st.rebuild_key_buckets(st.ngroups());
    st.direct_refused = AggState::NO_DIRECT;
    st.direct_groups.clear();
    st.fast_refused = true;
    st.fast_slots.clear();
    st.fast_words.clear();
    st.fast_hash.clear();
}

// Key k of `st` as floats, each integer rounded to its nearest float as a
// reader rounds a column of both. Two groups that would round to one key need
// a merge of their cells, so that is refused before anything changes.
dstd::Result<void> key_to_f64(AggState& st, std::size_t k) {
    const FieldStatDomain d = st.key_domain[k];
    if (d == FieldStatDomain::F64) return {};
    const auto as_double = [d](std::int64_t v) {
        return d == FieldStatDomain::U64
                   ? static_cast<double>(std::bit_cast<std::uint64_t>(v))
                   : static_cast<double>(v);
    };
    // Whether `v` reads back from its float: a rounded one can meet another.
    const auto exact = [d](std::int64_t v, double x) {
        if (d == FieldStatDomain::U64)
            return x < 18446744073709551616.0 &&
                   static_cast<std::uint64_t>(x) ==
                       std::bit_cast<std::uint64_t>(v);
        return x < 9223372036854775808.0 && static_cast<std::int64_t>(x) == v;
    };
    dstd::Vector<std::int64_t>& keys = st.ikey_cols[k];
    bool rounded = false;
    for (std::size_t g = 0; g < keys.size() && !rounded; ++g)
        if (st.nkey_cols[k][g] == 0 && !exact(keys[g], as_double(keys[g])))
            rounded = true;
    dstd::Vector<std::int64_t> before;
    if (rounded) before = keys;
    for (std::size_t g = 0; g < keys.size(); ++g)
        if (st.nkey_cols[k][g] == 0)
            keys[g] = std::bit_cast<std::int64_t>(canonical_f64_bits(
                std::bit_cast<std::uint64_t>(as_double(keys[g]))));
    if (rounded) {
        dstd::Vector<std::int64_t> order(keys.size());
        std::iota(order.begin(), order.end(), 0);
        std::sort(order.begin(), order.end(),
                  [&](std::int64_t a, std::int64_t b) {
                      return agg_key_cmp(st, a, st, b) < 0;
                  });
        for (std::size_t i = 1; i < order.size(); ++i)
            if (agg_key_cmp(st, order[i - 1], st, order[i]) == 0) {
                keys.swap(before);
                return common::make_error<
                    "group_by: key column {} holds floats and two integers "
                    "past 2^53 that round to one float">(
                    common::ErrorCode::InvalidArgument, k);
            }
    }
    st.key_domain[k] = FieldStatDomain::F64;
    st.key_type[k] = TypeId::Float64;
    rekey(st);
    return {};
}

// Key k of `st` as JSON text, written as to_json_series writes a batch's.
void key_to_json(AggState& st, std::size_t k) {
    if (st.key_is_bytes[k] != 0 && json_key(st, k)) return;
    if (st.key_json.size() < st.nkeys) st.key_json.resize(st.nkeys, 0);
    if (st.key_byte_width.size() < st.nkeys)
        st.key_byte_width.resize(st.nkeys, 0);
    const std::size_t ng = static_cast<std::size_t>(st.ngroups());
    dstd::Vector<std::uint8_t> valid((ng + 7) / 8, 0);
    for (std::size_t g = 0; g < ng; ++g)
        if (st.nkey_cols[k][g] == 0)
            valid[g >> 3] |= static_cast<std::uint8_t>(1u << (g & 7));
    Series cells;
    if (st.key_is_bytes[k] != 0) {
        const dstd::Vector<dstd::StringView> views(st.skey_cols[k].begin(),
                                                   st.skey_cols[k].end());
        cells = Series::strings(views, valid.data());
    } else if (st.key_type[k] == TypeId::Bool) {
        const dstd::Vector<dstd::StringView> words(ng,
                                                   dstd::StringView("false"));
        dstd::Vector<dstd::StringView> views(words);
        for (std::size_t g = 0; g < ng; ++g)
            if (st.ikey_cols[k][g] != 0) views[g] = "true";
        cells = Series::strings(views, valid.data()).as_json();
    } else {
        const TypeId t =
            st.key_domain[k] == FieldStatDomain::F64   ? TypeId::Float64
            : st.key_domain[k] == FieldStatDomain::U64 ? TypeId::Uint64
                                                       : TypeId::Int64;
        cells = Series::flat(t, st.ikey_cols[k].data(),
                             static_cast<std::int64_t>(ng), valid.data());
    }
    const Series text = to_json_series(cells);
    dstd::Vector<dstd::String> out(ng);
    for (std::size_t g = 0; g < ng; ++g) {
        const auto i = static_cast<std::int64_t>(g);
        // NaN and infinities have no JSON form, so they key as null, as
        // to_json_series makes them in a batch.
        if (text.is_null(i))
            st.nkey_cols[k][g] = 1;
        else
            out[g] = dstd::String(text.string_at(i));
    }
    st.skey_cols[k] = std::move(out);
    st.ikey_cols[k].clear();
    st.key_is_bytes[k] = 1;
    st.key_json[k] = 1;
    st.key_type[k] = TypeId::String;
    st.key_byte_width[k] = 0;
    rekey(st);
}

// Whether key k is text of a seeded state on one side and numbers on the
// other. A seeded key keeps a placeholder type, so the types do not tell.
bool seeded_key_differs(const AggState& a, const AggState& b, std::size_t k) {
    return (a.key_is_bytes[k] != 0) != (b.key_is_bytes[k] != 0) &&
           (!key_typed(a, k) || !key_typed(b, k));
}

// Key k of `st` as the plain text a seeded state holds. The type stays a
// placeholder, as in a seeded state, so a later merge still reads plain text.
void key_to_text(AggState& st, std::size_t k) {
    if (st.key_is_bytes[k] != 0) return;
    const auto ng = static_cast<std::size_t>(st.ngroups());
    dstd::Vector<dstd::String> out(ng);
    for (std::size_t g = 0; g < ng; ++g) {
        if (st.nkey_cols[k][g] != 0) continue;
        const std::int64_t bits = st.ikey_cols[k][g];
        switch (st.key_domain[k]) {
            case FieldStatDomain::I64:
                out[g] = dstd::to_string(bits);
                break;
            case FieldStatDomain::U64:
                out[g] = dstd::to_string(std::bit_cast<std::uint64_t>(bits));
                break;
            case FieldStatDomain::F64:
                out[g] = dstd::double_text(std::bit_cast<double>(bits));
                break;
        }
    }
    st.skey_cols[k] = std::move(out);
    st.ikey_cols[k].clear();
    st.key_is_bytes[k] = 1;
    st.key_domain[k] = FieldStatDomain::I64;
    st.key_type[k] = TypeId::Int64;
    rekey(st);
}

// Field fj of `st` as floats: each group's double sum, min and max stand,
// and a first or last value turns into its double.
void field_to_f64(AggState& st, std::size_t fj) {
    const FieldStatDomain d = st.field_domain[fj];
    if (d == FieldStatDomain::F64) return;
    st.settle_light();
    const auto as_double = [d](std::uint64_t b) {
        return std::bit_cast<std::uint64_t>(
            d == FieldStatDomain::U64
                ? static_cast<double>(b)
                : static_cast<double>(std::bit_cast<std::int64_t>(b)));
    };
    for (std::size_t i = fj; i < st.fstats.size(); i += st.nf) {
        FieldStat& f = st.fstats[i];
        if (f.n != 0 && f.domain != FieldStatDomain::F64)
            f.sum = static_cast<double>(f.exact_sum128());
        f.domain = FieldStatDomain::F64;
        f.ecarry = 0;
    }
    if (st.has_fl)
        for (std::size_t i = fj; i < st.fl_first.size(); i += st.nf) {
            if (st.fl_first_idx[i] >= 0)
                st.fl_first[i] = as_double(st.fl_first[i]);
            if (st.fl_last_idx[i] >= 0)
                st.fl_last[i] = as_double(st.fl_last[i]);
        }
    st.field_domain[fj] = FieldStatDomain::F64;
    st.field_type[fj] = TypeId::Float64;
}

bool is_timed_type(TypeId t) {
    return t == TypeId::Timestamp || t == TypeId::Time32 ||
           t == TypeId::Time64 || t == TypeId::Duration;
}

dstd::Result<void> widen_key(AggState& st, std::size_t k, Widen w, TypeId t) {
    switch (w) {
        case Widen::None:
            return {};
        case Widen::Float:
            return key_to_f64(st, k);
        case Widen::Json:
            key_to_json(st, k);
            return {};
        case Widen::Clash:
            return key_clash(st, k, t);
    }
    return {};
}

// An integer type of the I64 or U64 domain. Bool and temporal types also
// read as I64, but they are no integers to meet another in.
bool int_type(TypeId t) {
    return is_numeric(t) && col_domain(t) != FieldStatDomain::F64;
}

// The domain an Int64 side and a UInt64 side meet in: UInt64 while no value
// is negative, Int64 while every value fits it, else floats. The one-file
// route infers the same, so the answer does not hang on how rows split.
FieldStatDomain int_meet(bool negative, bool past_i64) {
    if (!negative) return FieldStatDomain::U64;
    if (!past_i64) return FieldStatDomain::I64;
    return FieldStatDomain::F64;
}

TypeId int_of(FieldStatDomain d) {
    return d == FieldStatDomain::U64 ? TypeId::Uint64 : TypeId::Int64;
}

// Whether a value of integer column `c` has its top bit set as a 64-bit
// value of its domain: a negative Int64, or a UInt64 past INT64_MAX.
bool col_top_bit(const Series& c) {
    Series w = c.cast(int_of(col_domain(c.type())));
    if (w.encoding() != Encoding::Flat) w = w.materialize();
    const std::int64_t* d = w.data<std::int64_t>();
    for (std::int64_t i = 0; i < w.length(); ++i)
        if (d[i] < 0 && !w.is_null(i)) return true;
    return false;
}

template <class T>
bool flat_top_bit(const Series& c) {
    const T* d = c.data<T>();
    const std::int64_t n = c.length();
    if (c.null_count() == 0) {
        T acc = 0;
        for (std::int64_t i = 0; i < n; ++i) acc |= d[i];
        return static_cast<std::make_signed_t<T>>(acc) < 0;
    }
    for (std::int64_t i = 0; i < n; ++i)
        if (static_cast<std::make_signed_t<T>>(d[i]) < 0 && !c.is_null(i))
            return true;
    return false;
}

// col_top_bit with no copy for a flat column.
bool int_top_bit(const Series& c) {
    const TypeId t = c.type();
    if (t == TypeId::Uint8 || t == TypeId::Uint16 || t == TypeId::Uint32 ||
        t == TypeId::Bool)
        return false;
    if (c.encoding() != Encoding::Flat) return col_top_bit(c);
    switch (t) {
        case TypeId::Int8:
            return flat_top_bit<std::int8_t>(c);
        case TypeId::Int16:
            return flat_top_bit<std::int16_t>(c);
        case TypeId::Int32:
            return flat_top_bit<std::int32_t>(c);
        case TypeId::Int64:
            return flat_top_bit<std::int64_t>(c);
        case TypeId::Uint64:
            return flat_top_bit<std::uint64_t>(c);
        default:
            return col_top_bit(c);
    }
}

bool key_top_bit(const AggState& st, std::size_t k) {
    const dstd::Vector<std::int64_t>& keys = st.ikey_cols[k];
    for (std::size_t g = 0; g < keys.size(); ++g)
        if (keys[g] < 0 && st.nkey_cols[k][g] == 0) return true;
    return false;
}

// A group's stat in another domain than the field's is read as set, so the
// field goes to floats. So is a field whose light cells keep no min (Int64)
// or max (UInt64), as the sign of its values is then not known.
bool field_top_bit(const AggState& st, std::size_t fj) {
    const FieldStatDomain d = st.field_domain[fj];
    for (std::size_t i = fj; i < static_cast<std::size_t>(st.ngroups()) * st.nf;
         i += st.nf) {
        const FieldStat f = st.field_stat(i);
        if (f.n == 0) continue;
        if (f.domain != d || f.emin < 0 || f.emax < 0) return true;
    }
    return false;
}

void key_to_int(AggState& st, std::size_t k, FieldStatDomain d) {
    st.key_domain[k] = d;
    st.key_type[k] = int_of(d);
    rekey(st);
}

// Field fj of `st` in integer domain `d`. Every value fits both domains, so
// each value's bits stand and only the sum's carry is counted again.
void field_to_int(AggState& st, std::size_t fj, FieldStatDomain d) {
    st.settle_light();
    for (std::size_t i = fj; i < st.fstats.size(); i += st.nf) {
        FieldStat& f = st.fstats[i];
        if (f.n == 0 || f.domain == FieldStatDomain::F64) {
            f.domain = d;
            continue;
        }
        const dstd::int128_t sum = f.exact_sum128();
        f.domain = d;
        f.esum = static_cast<std::int64_t>(static_cast<std::uint64_t>(sum));
        const dstd::int128_t low =
            d == FieldStatDomain::U64
                ? static_cast<dstd::int128_t>(
                      std::bit_cast<std::uint64_t>(f.esum))
                : static_cast<dstd::int128_t>(f.esum);
        f.ecarry = static_cast<std::int64_t>((sum - low) >> 64);
    }
    st.field_domain[fj] = d;
    if (st.field_type[fj] != TypeId::Unknown) st.field_type[fj] = int_of(d);
}

// Whether no group holds a value of key k.
bool key_blank(const AggState& st, std::size_t k) {
    for (const std::uint8_t null : st.nkey_cols[k])
        if (null == 0) return false;
    return true;
}

bool field_blank(const AggState& st, std::size_t fj) {
    for (std::size_t i = fj; i < static_cast<std::size_t>(st.ngroups()) * st.nf;
         i += st.nf)
        if (st.field_stat(i).n != 0) return false;
    return true;
}

// The per-key form vectors at full length; an older state may keep some
// shorter.
void size_key_forms(AggState& st) {
    st.key_json.resize(st.nkeys, 0);
    st.key_time_unit.resize(st.nkeys);
    st.key_timezone.resize(st.nkeys);
    st.key_byte_width.resize(st.nkeys, 0);
    st.key_decimal_precision.resize(st.nkeys);
    st.key_decimal_scale.resize(st.nkeys);
}

// Key k of `st` in the form a column of `c`'s type gives it.
dstd::Result<void> set_key_form(AggState& st, std::size_t k, const Series& c) {
    const TypeId kt = c.type();
    if (!is_group_key_type(kt))
        return common::make_error<
            "group_by: key column type '{}' is not supported as a group key "
            "(no int64/double domain to hash it in)">(
            common::ErrorCode::InvalidArgument, type_name(kt));
    st.key_is_bytes[k] = is_bytes_key_type(kt) ? 1 : 0;
    st.key_domain[k] = col_domain(kt);
    st.key_type[k] = kt;
    st.key_json[k] = c.is_json() ? 1 : 0;
    st.key_time_unit[k] = TimeUnit{};
    st.key_timezone[k].clear();
    st.key_byte_width[k] = 0;
    st.key_decimal_precision[k] = 0;
    st.key_decimal_scale[k] = 0;
    if (is_timed_type(kt)) {
        const DataType dt = c.data_type();
        st.key_time_unit[k] = dt.time_unit();
        st.key_timezone[k] = dt.timezone();
    } else if (kt == TypeId::FixedSizeBinary || kt == TypeId::Decimal128 ||
               kt == TypeId::Decimal256) {
        const DataType dt = c.data_type();
        st.key_byte_width[k] = static_cast<std::int32_t>(
            byte_width(kt, dt.fixed_size()).value_or(0));
        st.key_decimal_precision[k] = dt.decimal_precision();
        st.key_decimal_scale[k] = dt.decimal_scale();
    }
    return {};
}

// Key k of `st`, whose groups all hold null, laid out for its new form.
void reform_blank_key(AggState& st, std::size_t k) {
    const std::size_t ng = st.nkey_cols[k].size();
    if (st.key_is_bytes[k] != 0) {
        st.skey_cols[k].assign(ng, dstd::String());
        st.ikey_cols[k].clear();
    } else {
        st.ikey_cols[k].assign(ng, 0);
        st.skey_cols[k].clear();
    }
    rekey(st);
}

// Key k of `to`, which holds no value, in the form of key k of `from`.
void take_key_form(AggState& to, const AggState& from, std::size_t k) {
    size_key_forms(to);
    to.key_is_bytes[k] = from.key_is_bytes[k];
    to.key_domain[k] = from.key_domain[k];
    to.key_type[k] = from.key_type[k];
    to.key_json[k] = json_key(from, k) ? 1 : 0;
    const auto at = [k](const auto& v, auto none) {
        return k < v.size() ? v[k] : none;
    };
    to.key_time_unit[k] = at(from.key_time_unit, TimeUnit{});
    to.key_timezone[k] = at(from.key_timezone, dstd::String());
    to.key_byte_width[k] = at(from.key_byte_width, std::int32_t{0});
    to.key_decimal_precision[k] =
        at(from.key_decimal_precision, std::int32_t{0});
    to.key_decimal_scale[k] = at(from.key_decimal_scale, std::int32_t{0});
    reform_blank_key(to, k);
}

// The error for a string field read by a numeric aggregate, if one is.
dstd::Result<void> string_field_ops(const AggState& st, std::size_t fj) {
    if (st.field_is_str[fj] == 0) return {};
    for (std::size_t s = 0; s < st.specs.size(); ++s) {
        if (st.spec_field[s] == static_cast<int>(fj) &&
            !reads_text(st.specs[s].op))
            return text_reduced(st.specs[s]);
    }
    return {};
}

// Field fj of `st` in the form a value column of `c`'s type gives it.
void set_field_form(AggState& st, std::size_t fj, const Series& c) {
    const TypeId t = c.type();
    st.field_domain[fj] = col_domain(t);
    st.field_type[fj] = t;
    st.field_time_unit[fj] = TimeUnit::Micro;
    st.field_timezone[fj].clear();
    if (is_timed_type(t)) {
        const DataType dt = c.data_type();
        st.field_time_unit[fj] = dt.time_unit();
        st.field_timezone[fj] = dt.timezone();
    }
    st.field_is_str[fj] = is_text_field_type(t) ? 1 : 0;
    if (st.field_json.size() < st.nf) st.field_json.resize(st.nf, 0);
    st.field_json[fj] = c.is_json() ? 1 : 0;
}

bool json_field(const AggState& st, std::size_t fj) {
    return fj < st.field_json.size() && st.field_json[fj] != 0;
}

// Whether every aggregate of field fj reads text (count_valid, first, last),
// so text and numbers in it meet as JSON text, as in one column of both.
bool text_field_ops(const AggState& st, std::size_t fj) {
    for (std::size_t s = 0; s < st.specs.size(); ++s) {
        if (st.spec_field[s] != static_cast<int>(fj)) continue;
        if (!reads_text(st.specs[s].op)) return false;
    }
    return true;
}

// The JSON text of one first or last value of field fj, kept as `bits` or
// as `text`.
dstd::String json_field_text(const AggState& st, std::size_t fj,
                             std::uint64_t bits, dstd::StringView text) {
    Series one;
    if (st.field_is_str[fj] != 0) {
        const dstd::StringView v[1] = {text};
        one = Series::strings(dstd::Span<const dstd::StringView>(v));
    } else if (st.field_type[fj] == TypeId::Bool) {
        return bits != 0 ? "true" : "false";
    } else {
        const FieldStatDomain d = st.field_domain[fj];
        one = Series::flat(d == FieldStatDomain::F64   ? TypeId::Float64
                           : d == FieldStatDomain::U64 ? TypeId::Uint64
                                                       : TypeId::Int64,
                           &bits, 1, nullptr);
    }
    const Series json = to_json_series(one);
    return json.is_null(0) ? dstd::String("null")
                           : dstd::String(json.string_at(0));
}

// Field fj of `st` as JSON text: each first and last value turns into its
// JSON text, and the field keeps only text from then on.
void field_to_json(AggState& st, std::size_t fj) {
    if (json_field(st, fj)) return;
    st.settle_light();
    if (st.has_fl)
        for (std::size_t i = fj; i < st.fl_first.size(); i += st.nf) {
            if (st.fl_first_idx[i] >= 0)
                st.fl_first_s[i] =
                    json_field_text(st, fj, st.fl_first[i], st.fl_first_s[i]);
            if (st.fl_last_idx[i] >= 0)
                st.fl_last_s[i] =
                    json_field_text(st, fj, st.fl_last[i], st.fl_last_s[i]);
        }
    if (st.field_json.size() < st.nf) st.field_json.resize(st.nf, 0);
    st.field_json[fj] = 1;
    st.field_is_str[fj] = 1;
    st.field_type[fj] = TypeId::String;
}

// Field fj of `to`, which holds no value, in the form of field fj of `from`.
dstd::Result<void> take_field_form(AggState& to, const AggState& from,
                                   std::size_t fj) {
    to.settle_light();
    to.field_domain[fj] = from.field_domain[fj];
    to.field_type[fj] = from.field_type[fj];
    to.field_time_unit[fj] = from.field_time_unit[fj];
    to.field_timezone[fj] = from.field_timezone[fj];
    to.field_is_str[fj] = from.field_is_str[fj];
    if (to.field_json.size() < to.nf) to.field_json.resize(to.nf, 0);
    to.field_json[fj] = json_field(from, fj) ? 1 : 0;
    return string_field_ops(to, fj);
}

bool same_key_form(const AggState& a, std::size_t k, TypeId t, bool json) {
    return a.key_type[k] == t && json_key(a, k) == json;
}

bool same_field_form(const AggState& a, const AggState& b, std::size_t fj) {
    return a.field_type[fj] == b.field_type[fj] &&
           a.field_is_str[fj] == b.field_is_str[fj] &&
           json_field(a, fj) == json_field(b, fj) &&
           a.field_domain[fj] == b.field_domain[fj] &&
           a.field_time_unit[fj] == b.field_time_unit[fj] &&
           a.field_timezone[fj] == b.field_timezone[fj];
}

RawForm raw_form_of(const Series& c) {
    if (c.is_json()) return RawForm::Json;
    const TypeId t = narrow_varwidth_type(c.type());
    if (t == TypeId::String) return RawForm::Text;
    if (t == TypeId::Bool) return RawForm::Bool;
    if (t == TypeId::Float16 || t == TypeId::Float32 || t == TypeId::Float64)
        return RawForm::Float;
    if (!int_type(t)) return RawForm::Other;
    if (!int_top_bit(c)) return RawForm::Int;
    return col_domain(t) == FieldStatDomain::U64 ? RawForm::IntBig
                                                 : RawForm::IntNeg;
}

// The form two parts of a column meet in; Other when they do not meet, and
// each part then keeps its texts.
RawForm raw_meet(RawForm a, RawForm b) {
    if (a == b || b == RawForm::Unknown) return a;
    if (a == RawForm::Unknown) return b;
    if (a == RawForm::Other || b == RawForm::Other) return RawForm::Other;
    if (raw_int(a) && raw_int(b)) {
        if (a == RawForm::Int) return b;
        if (b == RawForm::Int) return a;
        return RawForm::Float;
    }
    if ((raw_int(a) && b == RawForm::Float) ||
        (a == RawForm::Float && raw_int(b)))
        return RawForm::Float;
    if (a == RawForm::Text || a == RawForm::Json || b == RawForm::Text ||
        b == RawForm::Json)
        return RawForm::Json;
    return RawForm::Other;
}

}  // namespace

bool same_forms(const AggState& a, const AggState& b) {
    for (std::size_t k = 0; k < std::min(a.nkeys, b.nkeys); ++k)
        if (seeded_key_differs(a, b, k) ||
            !same_key_form(a, k, b.key_type[k], json_key(b, k)))
            return false;
    for (std::size_t vc = 0;
         vc < std::min(a.raw_form.size(), b.raw_form.size()); ++vc) {
        const RawForm w = raw_meet(a.raw_form[vc], b.raw_form[vc]);
        // Integer texts stay as they are while the parts meet as integers.
        if (raw_int(w) && raw_int(a.raw_form[vc]) && raw_int(b.raw_form[vc]))
            continue;
        if (w != a.raw_form[vc] || w != b.raw_form[vc]) return false;
    }
    for (std::size_t fj = 0;
         fj < std::min(a.field_type.size(), b.field_type.size()); ++fj)
        if (!same_field_form(a, b, fj)) return false;
    return true;
}

namespace {

// The texts `vs` of form `from` in form `to` (Float or Json), each as a batch
// of that form makes it: a float as a set writes it when `set`, else as
// cell_repr does, and JSON as to_json_series writes it.
dstd::Vector<dstd::String> raw_retext(RawForm from, RawForm to,
                                      dstd::Span<const dstd::StringView> vs,
                                      bool set) {
    dstd::Vector<dstd::String> out;
    out.reserve(vs.size());
    if (to == RawForm::Float) {
        for (const dstd::StringView v : vs) {
            double d = 0.0;
            if (!v.empty() && v.front() == '-') {
                std::int64_t i = 0;
                dstd::from_chars(v, i);
                d = static_cast<double>(i);
            } else {
                std::uint64_t u = 0;
                dstd::from_chars(v, u);
                d = static_cast<double>(u);
            }
            out.push_back(set ? dstd::double_text(d) : dstd::to_string(d));
        }
        return out;
    }
    if (raw_int(from) || from == RawForm::Json) {
        for (const dstd::StringView v : vs) out.emplace_back(v);
        return out;
    }
    if (from == RawForm::Bool) {
        for (const dstd::StringView v : vs)
            out.emplace_back(v == "0" ? "false" : "true");
        return out;
    }
    Series typed;
    if (from == RawForm::Text) {
        typed = Series::strings(vs);
    } else {
        dstd::Vector<double> ds(vs.size(), 0.0);
        for (std::size_t i = 0; i < vs.size(); ++i)
            dstd::from_chars_double(vs[i], ds[i]);
        typed =
            Series::flat_f64(ds.data(), static_cast<std::int64_t>(ds.size()));
    }
    const Series json = to_json_series(typed);
    // A NaN or an infinity has no JSON text and keeps its own.
    for (std::size_t i = 0; i < vs.size(); ++i) {
        const auto row = static_cast<std::int64_t>(i);
        out.emplace_back(json.is_null(row) ? vs[i] : json.string_at(row));
    }
    return out;
}

// Calls `fn(slot, cell)` for every group's cell of the slots that read value
// column `col`; `cells` holds one cell per group and slot.
template <class Cells, class Fn>
void each_cell_of(dstd::Span<const std::int32_t> val_col, std::int32_t col,
                  Cells& cells, Fn fn) {
    for (std::size_t slot = 0; slot < val_col.size(); ++slot) {
        if (val_col[slot] != col) continue;
        for (std::size_t i = slot; i < cells.size(); i += val_col.size())
            fn(slot, cells[i]);
    }
}

// The texts of value column `vc` in every state that reads it as text, in
// form `to`.
void raw_to(AggState& st, std::size_t vc, RawForm to) {
    const RawForm from = st.raw_form[vc];
    st.raw_form[vc] = to;
    if (from == to || from == RawForm::Unknown ||
        (raw_int(from) && raw_int(to)))
        return;
    const auto col = static_cast<std::int32_t>(vc);
    dstd::Vector<dstd::StringView> vs;
    // The texts `text_of` reads from the items of `cell`, in form `to`.
    const auto retext = [&](const auto& cell, auto text_of, bool set) {
        vs.clear();
        if (cell.size() > vs.capacity())
            vs.reserve(std::max(cell.size(), 2 * vs.capacity()));
        for (const auto& item : cell) vs.push_back(text_of(item));
        return raw_retext(from, to, vs, set);
    };
    const auto first = [](const auto& item) -> dstd::StringView {
        return item.first;
    };
    const auto second = [](const auto& item) -> dstd::StringView {
        return item.second;
    };
    each_cell_of(
        st.set_val_col, col, st.sets,
        [&](std::size_t, AggState::StringSet& set) {
            if (set.empty()) return;
            AggState::StringSet next;
            for (dstd::String& v : retext(
                     set, [](const auto& v) -> dstd::StringView { return v; },
                     true))
                next.insert(std::move(v));
            set = std::move(next);
        });
    // A typed set lists its elements in the type they meet in.
    const TypeId elem = to == RawForm::Float ? TypeId::Float64 : TypeId::String;
    for (std::size_t slot = 0; slot < st.n_set; ++slot) {
        if (st.set_val_col[slot] != col) continue;
        st.set_elem_type[slot] = DataType{};
        st.set_elem_type[slot].id = elem;
        for (std::size_t sp = 0; sp < st.specs.size(); ++sp)
            if (st.spec_set[sp] == static_cast<int>(slot) &&
                set_typed(st.specs[sp]))
                st.specs[sp].param = 1.0 + static_cast<double>(elem);
    }
    each_cell_of(st.kmv_val_col, col, st.kmv, [&](std::size_t slot, KmvMap& m) {
        if (m.empty()) return;
        KmvMap next;
        for (dstd::String& v : retext(m, second, false)) {
            const std::uint64_t h = kmv_hash(v);
            next.insert_or_assign(h, std::move(v));
        }
        kmv_trim(next, st.kmv_k[slot]);
        m = std::move(next);
    });
    each_cell_of(st.ss_val_col, col, st.ss_counters,
                 [&](std::size_t, SpaceSavingMap& m) {
                     if (m.empty()) return;
                     dstd::Vector<dstd::String> out = retext(m, first, false);
                     SpaceSavingMap next;
                     std::size_t at = 0;
                     for (const auto& [v, c] : m)
                         next[std::move(out[at++])] += c;
                     m = std::move(next);
                 });
    each_cell_of(
        st.lst_val_col, col, st.lst, [&](std::size_t, ListItems& items) {
            dstd::Vector<dstd::String> out = retext(items, second, false);
            for (std::size_t k = 0; k < items.size(); ++k)
                items[k].second = std::move(out[k]);
        });
    for (std::size_t slot = 0; slot < st.n_arg; ++slot)
        for (const int ri : st.arg_slot_reprs[slot]) {
            if (st.arg_val_col[static_cast<std::size_t>(ri)] != col) continue;
            for (std::size_t g = 0; g < st.arg_has.size() / st.n_arg; ++g) {
                if (st.arg_has[g * st.n_arg + slot] == 0) continue;
                dstd::String& v = st.arg_repr[g * st.n_arg_repr +
                                              static_cast<std::size_t>(ri)];
                const dstd::StringView one[1] = {v};
                v = std::move(raw_retext(from, to, one, false).front());
            }
        }
}

// Whether a field that holds no JSON text reads value column `vc`: JSON
// text there would hide its values from the field.
bool field_reads(const AggState& st, std::size_t vc) {
    for (std::size_t fj = 0; fj < st.nf; ++fj)
        if (st.field_vc[fj] == static_cast<std::int32_t>(vc) &&
            !json_field(st, fj))
            return true;
    return false;
}

// `st` and the batch column `c` of value column `vc` in the form they meet
// in: the state's texts change in place, and the column, when it changes, is
// returned.
dstd::Optional<Series> raw_to_batch(AggState& st, std::size_t vc,
                                    const Series& c) {
    const RawForm bf = raw_form_of(c);
    const RawForm w = raw_meet(st.raw_form[vc], bf);
    if (w == st.raw_form[vc] && w == bf) return dstd::nullopt;
    if (raw_int(w) && raw_int(bf)) {
        st.raw_form[vc] = w;
        return dstd::nullopt;
    }
    if (w == RawForm::Other || (w == RawForm::Json && field_reads(st, vc)))
        return dstd::nullopt;
    raw_to(st, vc, w);
    if (w == bf) return dstd::nullopt;
    return w == RawForm::Float ? c.cast(TypeId::Float64) : to_json_series(c);
}

// Whether field fj of `s` holds integers; a seeded field keeps no type, only
// the domain its values took.
bool int_field(const AggState& s, std::size_t fj) {
    const TypeId t = s.field_type[fj];
    return t == TypeId::Unknown ? s.field_domain[fj] != FieldStatDomain::F64
                                : int_type(t);
}

// Whether key k of `s` holds integers.
bool int_key(const AggState& s, std::size_t k) {
    return k < s.nkeys && int_type(s.key_type[k]);
}

bool int_only_field(const AggState& s, std::size_t fj) {
    return fj < s.field_type.size() && fj < s.field_is_str.size() &&
           s.field_is_str[fj] == 0 && int_field(s, fj);
}

dstd::Result<void> int_field_to_f64(AggState& s, std::size_t fj) {
    field_to_f64(s, fj);
    return {};
}

// One key or one field, under one interface for the steps that bring the
// integer values of either to one domain.
template <auto DomainOf, auto HoldsInt, auto Blank, auto TopBit, auto ToInt,
          auto ToF64>
struct IntSlot {
    std::size_t at;

    FieldStatDomain domain(const AggState& s) const {
        return (s.*DomainOf)[at];
    }
    bool holds_int(const AggState& s) const { return HoldsInt(s, at); }
    bool blank(const AggState& s) const { return Blank(s, at); }
    bool top_bit(const AggState& s) const { return TopBit(s, at); }
    void to_int(AggState& s, FieldStatDomain d) const { ToInt(s, at, d); }
    dstd::Result<void> to_f64(AggState& s) const { return ToF64(s, at); }
};

using KeySlot = IntSlot<&AggState::key_domain, int_key, key_blank, key_top_bit,
                        key_to_int, key_to_f64>;
using FieldSlot = IntSlot<&AggState::field_domain, int_only_field, field_blank,
                          field_top_bit, field_to_int, int_field_to_f64>;

// The domain the integers of `slot` of `st` and of batch column `c` meet in.
// `st` changes to it when it is an integer one.
template <class Slot>
FieldStatDomain meet_batch_ints(AggState& st, Slot slot, const Series& c) {
    const bool s_top = slot.top_bit(st);
    const bool c_top = col_top_bit(c);
    const FieldStatDomain own = slot.domain(st);
    const FieldStatDomain d = own == FieldStatDomain::I64
                                  ? int_meet(s_top, c_top)
                                  : int_meet(c_top, s_top);
    if (d != FieldStatDomain::F64 && d != own) slot.to_int(st, d);
    return d;
}

// `a` and `b`, which both hold integers in `slot`, in the integer domain they
// meet in; false, with no change, when only floats hold both.
template <class Slot>
bool meet_pair_ints(AggState& a, AggState& b, Slot slot) {
    AggState& i = slot.domain(a) == FieldStatDomain::I64 ? a : b;
    AggState& u = &i == &a ? b : a;
    const bool negative = slot.top_bit(i);
    const FieldStatDomain d = int_meet(negative, slot.top_bit(u));
    if (d == FieldStatDomain::F64) return false;
    if (slot.domain(a) != d) slot.to_int(a, d);
    if (slot.domain(b) != d) slot.to_int(b, d);
    return true;
}

// `slot` of every part that holds integers in it in the domain they all meet
// in.
template <class Slot>
dstd::Result<void> meet_part_ints(dstd::Span<AggState* const> parts,
                                  Slot slot) {
    // Most merges hold one domain; only a mix needs the values read.
    bool any_i64 = false, any_u64 = false;
    for (const AggState* p : parts)
        if (slot.holds_int(*p))
            (slot.domain(*p) == FieldStatDomain::U64 ? any_u64 : any_i64) =
                true;
    if (!any_i64 || !any_u64) return {};
    bool i64 = false, u64 = false, negative = false, past_i64 = false;
    for (const AggState* p : parts) {
        if (!slot.holds_int(*p) || slot.blank(*p)) continue;
        const bool top = slot.top_bit(*p);
        if (slot.domain(*p) == FieldStatDomain::U64) {
            u64 = true;
            past_i64 = past_i64 || top;
        } else {
            i64 = true;
            negative = negative || top;
        }
    }
    if (!i64 || !u64) return {};
    const FieldStatDomain d = int_meet(negative, past_i64);
    for (AggState* p : parts) {
        if (!slot.holds_int(*p) || slot.blank(*p) || slot.domain(*p) == d)
            continue;
        if (d != FieldStatDomain::F64)
            slot.to_int(*p, d);
        else if (dstd::Result<void> r = slot.to_f64(*p); !r)
            return r;
    }
    return {};
}

// `st` widened to take this batch, and the batch columns that must change
// form to match it in `own`, pointed at by `wide_keys` and `wide_values`
// (left empty when none does). A side that holds no value takes the other's
// form.
dstd::Result<void> widen_to_batch(AggState& st,
                                  dstd::Span<const Series* const> keys,
                                  dstd::Span<const Series* const> values,
                                  dstd::Vector<Series>& own,
                                  dstd::Vector<const Series*>& wide_keys,
                                  dstd::Vector<const Series*>& wide_values) {
    const auto put = [&](dstd::Vector<const Series*>& wide,
                         dstd::Span<const Series* const> from, std::size_t at,
                         Series s) {
        if (own.empty()) own.reserve(keys.size() + values.size());
        if (wide.empty()) wide.assign(from.begin(), from.end());
        if (s.encoding() != Encoding::Flat) s = s.materialize();
        own.push_back(std::move(s));
        wide[at] = &own.back();
    };
    const auto blank = [](const Series& c) {
        return c.length() == 0 || c.null_count() == c.length();
    };
    for (std::size_t k = 0; k < st.nkeys && k < keys.size(); ++k) {
        const Series& c = *keys[k];
        const TypeId t = c.type();
        if (same_key_form(st, k, t, c.is_json()) || t == TypeId::Unknown ||
            blank(c))
            continue;
        if (key_blank(st, k)) {
            size_key_forms(st);
            if (dstd::Result<void> r = set_key_form(st, k, c); !r) return r;
            reform_blank_key(st, k);
            continue;
        }
        Widen w = key_widen(st, k, t, c.is_json());
        if (w == Widen::Float && int_type(st.key_type[k]) && int_type(t)) {
            const FieldStatDomain d = meet_batch_ints(st, KeySlot{k}, c);
            if (d != FieldStatDomain::F64) {
                if (d != col_domain(t))
                    put(wide_keys, keys, k, c.cast(int_of(d)));
                continue;
            }
        }
        if (w == Widen::None) continue;
        if (dstd::Result<void> r = widen_key(st, k, w, t); !r) return r;
        if (json_key(st, k))
            put(wide_keys, keys, k, to_json_series(c));
        else if (col_domain(t) != FieldStatDomain::F64)
            put(wide_keys, keys, k, c.cast(TypeId::Float64));
    }
    for (std::size_t fj = 0; fj < st.nf; ++fj) {
        const auto vc = static_cast<std::size_t>(st.field_vc[fj]);
        if (vc >= values.size() || values[vc] == nullptr) continue;
        const Series& c = *values[vc];
        const TypeId t = c.type();
        if ((t == st.field_type[fj] && c.is_json() == json_field(st, fj)) ||
            t == TypeId::Unknown || fj >= st.field_is_str.size() ||
            fj >= st.field_domain.size() || blank(c))
            continue;
        if (field_blank(st, fj)) {
            st.settle_light();
            set_field_form(st, fj, c);
            if (dstd::Result<void> r = string_field_ops(st, fj); !r) return r;
            continue;
        }
        const Widen w =
            json_field(st, fj) ? Widen::Clash : field_widen(st, fj, t);
        if (w == Widen::Clash ||
            (w == Widen::None && c.is_json() != json_field(st, fj))) {
            if (!text_field_ops(st, fj) || !json_text_type(t))
                return field_clash(st, fj);
            field_to_json(st, fj);
            if (!c.is_json()) put(wide_values, values, vc, to_json_series(c));
            continue;
        }
        if (w == Widen::None) continue;
        if (int_type(st.field_type[fj]) && int_type(t)) {
            const FieldStatDomain d = meet_batch_ints(st, FieldSlot{fj}, c);
            if (d != FieldStatDomain::F64) {
                if (d != col_domain(t))
                    put(wide_values, values, vc, c.cast(int_of(d)));
                continue;
            }
        }
        field_to_f64(st, fj);
        if (col_domain(t) != FieldStatDomain::F64)
            put(wide_values, values, vc, c.cast(TypeId::Float64));
    }
    for (std::size_t vc = 0; vc < st.raw_form.size() && vc < values.size();
         ++vc) {
        if (st.raw_form[vc] == RawForm::None || values[vc] == nullptr) continue;
        const Series& c = wide_values.empty() ? *values[vc] : *wide_values[vc];
        if (c.type() == TypeId::Unknown || blank(c)) continue;
        if (dstd::Optional<Series> wide = raw_to_batch(st, vc, c))
            put(wide_values, values, vc, std::move(*wide));
    }
    return {};
}

// `a` and `b`, two states of one aggregate, brought to the same key and field
// types, the wider of each. A change of form only: every value stays. A side
// that holds no value takes the other's form.
dstd::Result<void> widen_pair(AggState& a, AggState& b) {
    for (std::size_t k = 0; k < std::min(a.nkeys, b.nkeys); ++k) {
        if (seeded_key_differs(a, b, k)) {
            key_to_text(a, k);
            key_to_text(b, k);
            continue;
        }
        if (same_key_form(a, k, b.key_type[k], json_key(b, k))) continue;
        const bool a_blank = key_blank(a, k);
        const bool b_blank = key_blank(b, k);
        if (a_blank != b_blank) {
            if (a_blank)
                take_key_form(a, b, k);
            else
                take_key_form(b, a, k);
            continue;
        }
        if (a_blank || !key_typed(a, k) || !key_typed(b, k)) continue;
        const Widen wa = key_widen(a, k, b.key_type[k], json_key(b, k));
        const Widen wb = key_widen(b, k, a.key_type[k], json_key(a, k));
        if (wa == Widen::Clash || wb == Widen::Clash)
            return key_clash(a, k, b.key_type[k]);
        if (wa == Widen::Json || wb == Widen::Json) {
            key_to_json(a, k);
            key_to_json(b, k);
            continue;
        }
        if (wa != Widen::Float && wb != Widen::Float) continue;
        if (int_type(a.key_type[k]) && int_type(b.key_type[k]) &&
            meet_pair_ints(a, b, KeySlot{k}))
            continue;
        if (dstd::Result<void> r = key_to_f64(a, k); !r) return r;
        if (dstd::Result<void> r = key_to_f64(b, k); !r) return r;
    }
    for (std::size_t fj = 0;
         fj < std::min(a.field_type.size(), b.field_type.size()); ++fj) {
        if (same_field_form(a, b, fj)) continue;
        const bool a_blank = field_blank(a, fj);
        const bool b_blank = field_blank(b, fj);
        if (a_blank != b_blank) {
            dstd::Result<void> r =
                a_blank ? take_field_form(a, b, fj) : take_field_form(b, a, fj);
            if (!r) return r;
            continue;
        }
        if (a_blank) continue;
        // A seeded side keeps no type, only the domain its values took.
        const TypeId at = a.field_type[fj];
        const TypeId bt = b.field_type[fj];
        if (at != TypeId::Unknown && bt != TypeId::Unknown) {
            const Widen wa = field_widen(a, fj, bt);
            const Widen wb = field_widen(b, fj, at);
            if (wa == Widen::Clash || wb == Widen::Clash ||
                json_field(a, fj) != json_field(b, fj)) {
                if (!text_field_ops(a, fj) || !json_text_type(at) ||
                    !json_text_type(bt))
                    return field_clash(wa == Widen::Clash ? a : b, fj);
                field_to_json(a, fj);
                field_to_json(b, fj);
                continue;
            }
            if (wa != Widen::Float && wb != Widen::Float) continue;
        } else if (a.field_is_str[fj] != 0 || b.field_is_str[fj] != 0 ||
                   a.field_domain[fj] == b.field_domain[fj]) {
            continue;
        }
        if (int_field(a, fj) && int_field(b, fj) &&
            meet_pair_ints(a, b, FieldSlot{fj}))
            continue;
        field_to_f64(a, fj);
        field_to_f64(b, fj);
    }
    for (std::size_t vc = 0;
         vc < std::min(a.raw_form.size(), b.raw_form.size()); ++vc) {
        const RawForm w = raw_meet(a.raw_form[vc], b.raw_form[vc]);
        if (w == RawForm::Other || w == RawForm::None) continue;
        if (w == RawForm::Json && (field_reads(a, vc) || field_reads(b, vc)))
            continue;
        raw_to(a, vc, w);
        raw_to(b, vc, w);
    }
    return {};
}

// The integer domain each key and field of `parts` meets in, set on every
// part before any pair widens: a pair at a time reads one side's values only,
// so a base that went to UInt64 for one part and back to Int64 for the next
// would read the first's bits in the wrong domain.
dstd::Result<void> meet_int_domains(dstd::Span<AggState* const> parts) {
    if (parts.empty()) return {};
    const std::size_t nkeys = parts[0]->nkeys;
    for (std::size_t k = 0; k < nkeys; ++k)
        if (dstd::Result<void> r = meet_part_ints(parts, KeySlot{k}); !r)
            return r;
    const std::size_t fields = parts[0]->field_type.size();
    for (std::size_t fj = 0; fj < fields; ++fj)
        if (dstd::Result<void> r = meet_part_ints(parts, FieldSlot{fj}); !r)
            return r;
    return {};
}

}  // namespace

dstd::Result<void> agg_accumulate(AggState& st,
                                  dstd::Span<const Series* const> keys,
                                  dstd::Span<const Series* const> values,
                                  dstd::Span<const AggDynInput> dyn_in,
                                  std::int64_t begin, std::int64_t end) {
    if (!st.init_error.empty())
        return common::make_error(common::ErrorCode::InvalidArgument,
                                  st.init_error);
    dstd::Vector<Series> as_f64;
    dstd::Vector<const Series*> cast_values;
    for (std::size_t i = 0; i < values.size(); ++i)
        if (values[i] != nullptr &&
            agg_decimal_as_f64(st.specs, static_cast<std::int32_t>(i),
                               values[i]->type())) {
            if (cast_values.empty()) {
                as_f64.reserve(values.size());
                cast_values.assign(values.begin(), values.end());
            }
            // A cast keeps a dictionary a dictionary, but the fold reads a
            // Float64 value column as its rows' doubles.
            Series cast = values[i]->cast(TypeId::Float64);
            if (cast.encoding() != Encoding::Flat) cast = cast.materialize();
            as_f64.push_back(std::move(cast));
            cast_values[i] = &as_f64.back();
        }
    if (!cast_values.empty()) values = cast_values;
    // The columns before a sibling's widen: the ops that compare or combine
    // a value's bits (arg_max, arg_min, bitwise) read them exact.
    const dstd::Span<const Series* const> exact = values;
    dstd::Vector<Series> widened;
    dstd::Vector<const Series*> wide_keys;
    dstd::Vector<const Series*> wide_values;
    if (st.inited) {
        dstd::Result<void> wide =
            widen_to_batch(st, keys, values, widened, wide_keys, wide_values);
        if (!wide) return wide;
        if (!wide_keys.empty()) keys = wide_keys;
        if (!wide_values.empty()) values = wide_values;
    }
    dstd::String sketch_bytes;
    if (st.has_dyn) {
        // Resolve every dyn input once, before the row loop.
        bool light = st.dyn_light_ok;
        st.dyn_slots.resize(dyn_in.size());
        for (std::size_t s = 0; s < dyn_in.size(); ++s) {
            const AggDynInput& di = dyn_in[s];
            const FieldStatDomain dom = col_domain(di.col->type());
            const std::uint32_t id = st.dyn_intern(di.name, dom);
            // The light words are read in the name's first domain. A call that
            // brings another one keeps the full cells.
            if (st.dyn_domain[static_cast<std::size_t>(id)] != dom)
                light = false;
            st.dyn_slots[s] = DynSlot{id, dom};
        }
        if (light && !st.dyn_light_on && st.ngroups() == 0) {
            // No group holds a cell yet, so the light record can hold them all.
            st.dyn_light_on = true;
            st.dyn_light.clear();
        } else if (!light && st.dyn_light_on) {
            st.dyn_settle();
        }
    }
    if (!st.inited) {
        st.nkeys = keys.size();
        st.key_is_bytes.resize(st.nkeys);
        st.key_domain.resize(st.nkeys);
        st.key_type.resize(st.nkeys);
        st.key_json.assign(st.nkeys, 0);
        st.key_time_unit.resize(st.nkeys);
        st.key_timezone.resize(st.nkeys);
        st.key_byte_width.resize(st.nkeys);
        st.key_decimal_precision.resize(st.nkeys);
        st.key_decimal_scale.resize(st.nkeys);
        st.ikey_cols.resize(st.nkeys);
        st.skey_cols.resize(st.nkeys);
        st.nkey_cols.resize(st.nkeys);
        for (std::size_t k = 0; k < st.nkeys; ++k)
            if (dstd::Result<void> r = set_key_form(st, k, *keys[k]); !r)
                return r;
        st.field_domain.resize(st.nf);
        st.field_type.assign(st.nf, TypeId::Unknown);
        st.field_time_unit.assign(st.nf, TimeUnit::Micro);
        st.field_timezone.assign(st.nf, dstd::String());
        st.field_is_str.resize(st.nf);
        // A String field keeps only its presence count (n) and its
        // first/last text; a numeric reducer over it would read the zeroed
        // moments and report a number where none exists.
        for (std::size_t fj = 0; fj < st.nf; ++fj) {
            set_field_form(st, fj,
                           *values[static_cast<std::size_t>(st.field_vc[fj])]);
            if (dstd::Result<void> r = string_field_ops(st, fj); !r) return r;
        }
        for (std::size_t vc = 0; vc < st.raw_form.size() && vc < values.size();
             ++vc) {
            const Series* c = values[vc];
            if (st.raw_form[vc] != RawForm::None && c != nullptr &&
                c->null_count() < c->length())
                st.raw_form[vc] = raw_form_of(*c);
        }
        for (std::size_t s = 0; s < st.specs.size(); ++s) {
            if (st.specs[s].op != AggOp::SetUnion || st.spec_set[s] < 0)
                continue;
            const Series* vc = values[static_cast<std::size_t>(
                st.set_val_col[static_cast<std::size_t>(st.spec_set[s])])];
            const TypeId t = vc->type();
            const std::size_t slot = static_cast<std::size_t>(st.spec_set[s]);
            const bool typed = set_typed(st.specs[s]);
            if (set_takes(t, typed)) {
                if (set_typed(st.specs[s]))
                    st.specs[s].param = 1.0 + static_cast<double>(t);
                st.set_elem_type[slot] = vc->data_type();
                continue;
            }
            // The element type, read from the type alone: child(0) of a
            // SELECTION would materialize the column.
            const DataType vt = set_is_list(t) ? vc->data_type() : DataType{};
            const TypeId elem =
                vt.fields.empty() ? TypeId::Unknown : vt.fields.front().type.id;
            if (set_is_list(t) && set_takes(elem, typed)) {
                // The batch loop flattens a chunked or selected list.
                if (set_typed(st.specs[s]))
                    st.specs[s].param = 1.0 + static_cast<double>(elem);
                st.set_elem_type[slot] = vt.fields.front().type;
                continue;
            }
            return common::make_error<
                "set_union: aggregate '{}' does not support {}; use "
                "a string, bool, number or a list of those, or "
                "typed=True for a date or timestamp">(
                common::ErrorCode::InvalidArgument, st.specs[s].out,
                (set_is_list(t)
                     ? dstd::fmt<"a list of {}">(type_name(elem))
                     : dstd::fmt<"a column of type {}">(type_name(t))));
        }
        for (std::size_t s = 0; s < st.specs.size(); ++s) {
            if (st.specs[s].op != AggOp::SketchQuantile) continue;
            const Series* vc =
                values[static_cast<std::size_t>(st.specs[s].value_col)];
            if (narrow_varwidth_type(vc->type()) != TypeId::String)
                return common::make_error<
                    "group_by: aggregate '{}' reads base64 sketch text, "
                    "not a {} column">(common::ErrorCode::InvalidArgument,
                                       st.specs[s].out, type_name(vc->type()));
        }
        st.inited = true;
    }
    if (st.has_udaf) {
        dstd::Result<void> prepared = st.udaf_prepare(values);
        if (!prepared) return prepared;
    }
    // A bitwise slot takes the type its parts meet in, as one column of them
    // all would; a part of nulls only has no type, and a column of a type it
    // refuses fails the aggregate.
    for (std::size_t slot = 0; slot < st.n_bw; ++slot) {
        const Series& c = *exact[static_cast<std::size_t>(st.bw_col[slot])];
        if (c.null_count() == c.length()) continue;
        if (!bw_supported(c.type())) {
            st.udaf_note(bw_refusal(st.bw_op[slot]));
            continue;
        }
        std::uint8_t sign = 0;
        if (int_top_bit(c))
            sign =
                col_domain(c.type()) == FieldStatDomain::U64 ? BW_BIG : BW_NEG;
        bw_meet(st, slot, c.type(), sign);
    }
    // A zero-key state (the whole batch is one group) has no key column to read
    // the row count from, so fall back to a value column; a caller with neither
    // must pass `end` explicitly.
    if (end < 0)
        end = !keys.empty()     ? keys[0]->length()
              : !values.empty() ? values[0]->length()
                                : 0;
    const std::int64_t clen = end - begin;
    agg_open_global_group(st);
    // Each set slot's values, and a List column's elements, flattened once
    // per batch when a dictionary, selection or constant layer holds them.
    dstd::Vector<Series> set_own;
    dstd::Vector<const Series*> set_vals;
    dstd::Vector<Series> set_elems;
    dstd::Vector<char> set_slot_typed;
    if (st.has_set) {
        set_own.resize(st.n_set);
        set_vals.resize(st.n_set);
        set_elems.resize(st.n_set);
        set_slot_typed.assign(st.n_set, 0);
        for (std::size_t sp = 0; sp < st.specs.size(); ++sp)
            if (st.spec_set[sp] >= 0 && set_typed(st.specs[sp]))
                set_slot_typed[static_cast<std::size_t>(st.spec_set[sp])] = 1;
        for (std::size_t slot = 0; slot < st.n_set; ++slot) {
            const Series* vc =
                values[static_cast<std::size_t>(st.set_val_col[slot])];
            const bool list = set_is_list(vc->type());
            // A list row reads its own offsets, so the list itself is flat.
            if (list ? !vc->is_flat() : !leaves_flat(*vc->handle())) {
                set_own[slot] = vc->materialize();
                vc = &set_own[slot];
            }
            set_vals[slot] = vc;
            if (!list) continue;
            set_elems[slot] = vc->child(0);
            if (!leaves_flat(*set_elems[slot].handle()))
                set_elems[slot] = set_elems[slot].materialize();
        }
    }

    // The plain case, which is most group-bys: fixed-width keys and values, no
    // positional / collection state. Every buffer is resolved once and the
    // row loop is loads and adds; the generic loop below makes a C ABI call
    // per cell.
    if (accumulate_plain(st, keys, values, begin, end))
        return dstd::Result<void>();
    st.settle_light();
    t_has_nested_text = false;
    std::size_t separator_group = static_cast<std::size_t>(-1);

    // Precompute DDSketch bucket keys for each sketch field in one SIMD pass
    // over the chunk (the logarithm is the costly step); the per-group scatter
    // below just increments a bin. Null rows get a garbage key that the scatter
    // skips.
    dstd::Vector<dstd::Vector<std::int32_t>> chunk_keys;
    dstd::Vector<dstd::Vector<double>> chunk_vals;
    if (st.has_sketch && clen > 0) {
        const double lg = DDSketch{}.log_gamma();
        chunk_keys.assign(st.n_sketch, {});
        chunk_vals.assign(st.n_sketch, {});
        for (std::size_t fj = 0; fj < st.nf; ++fj) {
            const int sk = st.field_sketch[fj];
            if (sk < 0) continue;
            const Series* vc =
                values[static_cast<std::size_t>(st.field_vc[fj])];
            dstd::Vector<double>& vals =
                chunk_vals[static_cast<std::size_t>(sk)];
            vals.resize(static_cast<std::size_t>(clen));
            for (std::int64_t r = 0; r < clen; ++r)
                vals[static_cast<std::size_t>(r)] =
                    read_as_double(*vc, begin + r, st.field_domain[fj]);
            chunk_keys[static_cast<std::size_t>(sk)].resize(
                static_cast<std::size_t>(clen));
            sketch_bucket_keys(vals.data(), clen, lg,
                               chunk_keys[static_cast<std::size_t>(sk)].data());
        }
    }

    const bool any_order = st.row_ids || st.rows_back;
    for (std::int64_t i = begin; i < end; ++i) {
        std::int64_t g = st.group_of(keys, i);
        const std::int64_t row = st.row_of(i);
        if (static_cast<std::size_t>(g) == st.group_first_row.size())
            st.group_first_row.push_back(row);
        else if (any_order && row < st.group_first_row[g])
            st.group_first_row[g] = row;
        st.counts[static_cast<std::size_t>(g)]++;
        const std::size_t base = static_cast<std::size_t>(g) * st.nf;
        for (std::size_t fj = 0; fj < st.nf; ++fj) {
            const Series* vc =
                values[static_cast<std::size_t>(st.field_vc[fj])];
            if (vc->is_null(i)) continue;
            if (!st.field_is_str[fj])
                fs_add(st.fstats[base + fj], *vc, i, st.field_domain[fj]);
            else
                st.fstats[base + fj].n++;
            if (st.has_sketch && st.field_sketch[fj] >= 0) {
                const std::size_t sk =
                    static_cast<std::size_t>(st.field_sketch[fj]);
                const auto r = static_cast<std::size_t>(i - begin);
                st.sketches[static_cast<std::size_t>(g) * st.n_sketch + sk]
                    .add_key(chunk_keys[sk][r], chunk_vals[sk][r]);
            }
            if (st.has_fl) {
                const std::size_t sl = base + fj;
                if (st.fl_first_idx[sl] < 0 || row < st.fl_first_idx[sl]) {
                    st.fl_first_idx[sl] = row;
                    if (st.field_is_str[fj])
                        st.fl_first_s[sl] = dstd::String(vc->string_at(i));
                    else
                        st.fl_first[sl] =
                            read_bits(*vc, i, st.field_domain[fj]);
                }
                if (row > st.fl_last_idx[sl]) {
                    st.fl_last_idx[sl] = row;
                    if (st.field_is_str[fj])
                        st.fl_last_s[sl] = dstd::String(vc->string_at(i));
                    else
                        st.fl_last[sl] = read_bits(*vc, i, st.field_domain[fj]);
                }
            }
        }
        if (st.has_arg) {
            const std::size_t abase = static_cast<std::size_t>(g) * st.n_arg;
            const std::size_t rbase =
                static_cast<std::size_t>(g) * st.n_arg_repr;
            for (std::size_t slot = 0; slot < st.n_arg; ++slot) {
                const Series* byc =
                    values[static_cast<std::size_t>(st.arg_by_col[slot])];
                if (byc->is_null(i)) continue;
                // arg_by is double-keyed (storage, merge compare, serialize),
                // so an integer by-value above 2^53 loses exactness here.
                const double byv =
                    read_as_double(*byc, i, col_domain(byc->type()));
                const std::size_t as = abase + slot;
                const dstd::Vector<int>& reprs = st.arg_slot_reprs[slot];
                // A missing value at the winning row reprs as "" (matches the
                // View fold's src.value(field) for an absent field).
                auto repr_of = [&](int ri) -> dstd::String {
                    const Series* vc = values[static_cast<std::size_t>(
                        st.arg_val_col[static_cast<std::size_t>(ri)])];
                    return vc->is_null(i) ? dstd::String() : cell_repr(*vc, i);
                };
                if (st.arg_has[as] && !arg_beats(st.arg_dir[slot], byv, row,
                                                 st.arg_by[as], st.arg_row[as]))
                    continue;
                st.arg_by[as] = byv;
                st.arg_has[as] = 1;
                st.arg_row[as] = row;
                for (int ri : reprs)
                    st.arg_repr[rbase + static_cast<std::size_t>(ri)] =
                        repr_of(ri);
            }
        }
        if (st.has_apos) {
            const std::size_t pbase = static_cast<std::size_t>(g) * st.n_apos;
            for (std::size_t slot = 0; slot < st.n_apos; ++slot) {
                const Series* vc =
                    exact[static_cast<std::size_t>(st.apos_col[slot])];
                if (vc->is_null(i)) continue;
                if (!apos_supported(vc->type())) {
                    st.udaf_note(
                        common::make_error<
                            "arg_max/arg_min: the column must be a number, a "
                            "bool or a temporal type">(
                            common::ErrorCode::InvalidArgument)
                            .error());
                    continue;
                }
                const FieldStatDomain d = col_domain(vc->type());
                const std::uint64_t bits = read_bits(*vc, i, d);
                const auto dom =
                    static_cast<std::uint8_t>(static_cast<int>(d) + 1);
                const std::size_t ps = pbase + slot;
                if (st.apos_dom[ps] != 0 &&
                    !apos_beats(st.apos_dir[slot], dom, bits, st.apos_dom[ps],
                                st.apos_bits[ps]))
                    continue;
                st.apos_dom[ps] = dom;
                st.apos_bits[ps] = bits;
                st.apos_rank[ps] = st.counts[static_cast<std::size_t>(g)] - 1;
            }
        }
        if (st.has_bw) {
            const std::size_t wbase = static_cast<std::size_t>(g) * st.n_bw;
            for (std::size_t slot = 0; slot < st.n_bw; ++slot) {
                const Series* vc =
                    exact[static_cast<std::size_t>(st.bw_col[slot])];
                if (vc->is_null(i)) continue;
                if (!bw_supported(vc->type())) continue;
                bw_fold(st.bw_op[slot], st.bw_acc[wbase + slot],
                        st.bw_seen[wbase + slot],
                        read_bits(*vc, i, col_domain(vc->type())), 1);
            }
        }
        if (st.has_bitor) {
            const std::size_t bbase = static_cast<std::size_t>(g) * st.n_bitor;
            for (std::size_t slot = 0; slot < st.n_bitor; ++slot) {
                const Series* vc =
                    values[static_cast<std::size_t>(st.bitor_val_col[slot])];
                if (vc->is_null(i)) continue;
                st.bitor_acc[bbase + slot] |=
                    read_u64_exact(*vc, i, col_domain(vc->type()));
            }
        }
        if (st.has_prod) {
            const std::size_t pbase = static_cast<std::size_t>(g) * st.n_prod;
            for (std::size_t slot = 0; slot < st.n_prod; ++slot) {
                const Series* vc =
                    values[static_cast<std::size_t>(st.prod_val_col[slot])];
                if (vc->is_null(i)) continue;
                st.prod_acc[pbase + slot] *=
                    read_as_double(*vc, i, col_domain(vc->type()));
            }
        }
        if (st.has_qv) {
            const std::size_t qbase = static_cast<std::size_t>(g) * st.n_qv;
            for (std::size_t slot = 0; slot < st.n_qv; ++slot) {
                const Series* vc =
                    values[static_cast<std::size_t>(st.qv_val_col[slot])];
                if (vc->is_null(i)) continue;
                st.qv[qbase + slot].push_back(
                    read_as_double(*vc, i, col_domain(vc->type())));
            }
        }
        if (st.has_msk) {
            const std::size_t mbase = static_cast<std::size_t>(g) * st.n_msk;
            for (std::size_t slot = 0; slot < st.n_msk; ++slot) {
                const Series* vc =
                    values[static_cast<std::size_t>(st.msk_val_col[slot])];
                if (vc->is_null(i)) continue;
                if (!dstd::base64_decode_into(vc->string_at(i), sketch_bytes))
                    continue;
                const MergeSketch one = MergeSketch::deserialize(
                    reinterpret_cast<const std::uint8_t*>(sketch_bytes.data()),
                    sketch_bytes.size());
                merge_default_accuracy(st.msk[mbase + slot], one);
            }
        }
        if (st.has_kmv) {
            const std::size_t kbase = static_cast<std::size_t>(g) * st.n_kmv;
            for (std::size_t slot = 0; slot < st.n_kmv; ++slot) {
                const Series* vc =
                    values[static_cast<std::size_t>(st.kmv_val_col[slot])];
                if (vc->is_null(i)) continue;
                dstd::String v = cell_repr(*vc, i);
                KmvMap& m = st.kmv[kbase + slot];
                const std::uint64_t h = kmv_hash(v);
                // Past the k-th smallest hash the element cannot enter, so the
                // common case costs one compare and no allocation.
                if (m.size() >= st.kmv_k[slot] && h >= m.rbegin()->first)
                    continue;
                m.insert_or_assign(h, std::move(v));
                kmv_trim(m, st.kmv_k[slot]);
            }
        }
        if (st.has_lst) {
            const std::size_t lbase = static_cast<std::size_t>(g) * st.n_lst;
            for (std::size_t slot = 0; slot < st.n_lst; ++slot) {
                const Series* vc =
                    values[static_cast<std::size_t>(st.lst_val_col[slot])];
                const Series* byc =
                    values[static_cast<std::size_t>(st.lst_by_col[slot])];
                if (byc->is_null(i) || vc->is_null(i)) continue;
                ListItems& items = st.lst[lbase + slot];
                items.emplace_back(
                    read_as_double(*byc, i, col_domain(byc->type())),
                    cell_repr(*vc, i));
                const std::size_t k = st.lst_k[slot];
                if (k > 0 && items.size() > k)
                    list_bound(items, st.lst_kind[slot], k);
            }
        }
        if (st.has_ss) {
            const std::size_t sbase = static_cast<std::size_t>(g) * st.n_ss;
            for (std::size_t slot = 0; slot < st.n_ss; ++slot) {
                const Series* vc =
                    values[static_cast<std::size_t>(st.ss_val_col[slot])];
                if (vc->is_null(i)) continue;
                space_saving_offer(st.ss_counters[sbase + slot], st.ss_k[slot],
                                   cell_repr(*vc, i), 1);
            }
        }
        if (st.has_co) {
            const std::size_t cbase = static_cast<std::size_t>(g) * st.n_co;
            for (std::size_t slot = 0; slot < st.n_co; ++slot) {
                const Series* vc =
                    values[static_cast<std::size_t>(st.co_val_col[slot])];
                const Series* byc =
                    values[static_cast<std::size_t>(st.co_by_col[slot])];
                if (vc->is_null(i) || byc->is_null(i)) continue;
                const double x =
                    read_as_double(*byc, i, col_domain(byc->type()));
                const double y = read_as_double(*vc, i, col_domain(vc->type()));
                st.co[cbase + slot].add(x, y);
            }
        }
        if (st.has_set) {
            for (std::size_t slot = 0; slot < st.n_set; ++slot) {
                const Series* vc = set_vals[slot];
                if (vc->is_null(i)) continue;
                AggState::StringSet& set =
                    st.sets[static_cast<std::size_t>(g) * st.n_set + slot];
                if (!set_is_list(vc->type())) {
                    if (!set_insert(set,
                                    set_text(*vc, i, set_slot_typed[slot] != 0),
                                    set_slot_typed[slot] != 0))
                        if (separator_group == static_cast<std::size_t>(-1))
                            separator_group = static_cast<std::size_t>(g);
                    continue;
                }
                const Series& elems = set_elems[slot];
                const std::int64_t lo = vc->type() == TypeId::List
                                            ? vc->offsets()[i]
                                            : vc->offsets64()[i];
                const std::int64_t hi = vc->type() == TypeId::List
                                            ? vc->offsets()[i + 1]
                                            : vc->offsets64()[i + 1];
                for (std::int64_t k = lo; k < hi; ++k)
                    if (!elems.is_null(k) &&
                        !set_insert(
                            set, set_text(elems, k, set_slot_typed[slot] != 0),
                            set_slot_typed[slot] != 0))
                        if (separator_group == static_cast<std::size_t>(-1))
                            separator_group = static_cast<std::size_t>(g);
            }
        }
        if (st.has_occ) {
            for (std::size_t slot = 0; slot < st.n_occ; ++slot) {
                const Series* tsc =
                    values[static_cast<std::size_t>(st.occ_val_col[slot])];
                const Series* durc =
                    values[static_cast<std::size_t>(st.occ_by_col[slot])];
                if (tsc->is_null(i) || durc->is_null(i)) continue;
                const FieldStatDomain durd = col_domain(durc->type());
                std::uint64_t dur;
                if (durd == FieldStatDomain::I64) {
                    const std::int64_t d = read_i64(*durc, i);
                    if (d <= 0) continue;
                    dur = static_cast<std::uint64_t>(d);
                } else if (durd == FieldStatDomain::U64) {
                    dur = read_u64(*durc, i);
                    if (dur == 0) continue;
                } else {
                    const double d = read_f64(*durc, i);
                    if (!(d > 0)) continue;
                    dur = static_cast<std::uint64_t>(d);
                }
                std::uint64_t s0 =
                    read_u64_exact(*tsc, i, col_domain(tsc->type()));
                std::uint64_t e0 = s0 + dur;
                const std::uint64_t cell = st.occ_cell[slot];
                if (cell) {  // optional tolerance: snap start down, end up
                    s0 = s0 / cell * cell;
                    e0 = (e0 + cell - 1) / cell * cell;
                }
                const std::size_t obase =
                    static_cast<std::size_t>(g) * st.n_occ + slot;
                st.occ_total[obase] += dur;
                if (s0 < st.occ_ts[obase]) st.occ_ts[obase] = s0;
                if (e0 > st.occ_te[obase]) st.occ_te[obase] = e0;
                st.occ_deltas[obase][s0] += 1;
                st.occ_deltas[obase][e0] -= 1;
            }
        }
        if (st.has_dyn) {
            if (st.dyn_light_on) {
                for (std::size_t s = 0; s < dyn_in.size(); ++s) {
                    const AggDynInput& di = dyn_in[s];
                    if (di.col->is_null(i)) continue;
                    const DynSlot& slot = st.dyn_slots[s];
                    std::uint64_t* cell = st.dyn_light_cell(g, slot.id);
                    const int wrap = light_add(
                        cell, 1, st.dyn_light_mask, DYN_LIGHT_PRESENT_BIT,
                        slot.domain, read_bits(*di.col, i, slot.domain));
                    if (wrap != 0) st.dyn_light_carry_add(g, slot.id, wrap);
                    if (st.dyn_has_sketch)
                        dyn_sketch_cell_of(
                            st.dyn_sketch[static_cast<std::size_t>(g)], slot.id)
                            .add(read_as_double(*di.col, i, slot.domain));
                }
            } else {
                dstd::Vector<DynCell>& cells =
                    st.dyn_fs[static_cast<std::size_t>(g)];
                for (std::size_t s = 0; s < dyn_in.size(); ++s) {
                    const AggDynInput& di = dyn_in[s];
                    if (di.col->is_null(i)) continue;
                    const DynSlot& slot = st.dyn_slots[s];
                    fs_add(dyn_cell_of(cells, slot.id), *di.col, i,
                           slot.domain);
                    if (st.dyn_has_sketch)
                        dyn_sketch_cell_of(
                            st.dyn_sketch[static_cast<std::size_t>(g)], slot.id)
                            .add(read_as_double(*di.col, i, slot.domain));
                }
            }
        }
    }
    if (st.has_udaf && clen > 0) {
        // The UDAFs take the batch at once, with the group of each row. Every
        // group exists by now, so this only looks them up.
        dstd::Vector<std::int64_t> udaf_gids(static_cast<std::size_t>(clen));
        for (std::int64_t i = begin; i < end; ++i)
            udaf_gids[static_cast<std::size_t>(i - begin)] =
                st.group_of(keys, i);
        dstd::Result<void> fed = st.udaf_update(udaf_gids, values, begin, end);
        if (!fed) return fed;
    }
    if (t_has_nested_text) {
        t_has_nested_text = false;
        return common::make_error<
            "agg: a {} column has no text form for this aggregate">(
            common::ErrorCode::InvalidArgument, type_name(t_nested_text_type));
    }
    if (separator_group != static_cast<std::size_t>(-1))
        return common::make_error<
            "set_union: a string value in group {} contains the "
            "set separator (0x1e), which the joined text cannot "
            "hold">(common::ErrorCode::InvalidArgument, separator_group);
    return dstd::Result<void>();
}

dstd::Result<void> agg_accumulate(AggState& st, const Series& key,
                                  dstd::Span<const Series* const> values,
                                  std::int64_t begin, std::int64_t end) {
    const dstd::Vector<const Series*> keys{&key};
    return agg_accumulate(st, keys, values, begin, end);
}

void agg_set_row_base(AggState& st, std::int64_t base) {
    if (base < st.row_base) st.rows_back = true;
    st.row_base = base;
}

void agg_rows_after(AggState& later, const AggState& before) {
    if (!later.has_fl && !later.has_arg) return;
    std::int64_t end = -1;
    for (const std::int64_t r : before.group_first_row) end = std::max(end, r);
    for (const std::int64_t r : before.fl_last_idx) end = std::max(end, r);
    for (const std::int64_t r : before.arg_row) end = std::max(end, r);
    const std::int64_t off = end + 1;
    if (off <= 0) return;
    for (std::int64_t& r : later.group_first_row) r += off;
    for (std::int64_t& r : later.fl_first_idx)
        if (r >= 0) r += off;
    for (std::int64_t& r : later.fl_last_idx)
        if (r >= 0) r += off;
    for (std::int64_t& r : later.arg_row) r += off;
}

bool agg_picks_a_row(AggOp op) {
    switch (op) {
        case AggOp::First:
        case AggOp::Last:
        case AggOp::ArgMax:
        case AggOp::ArgMin:
        case AggOp::ArgMaxPos:
        case AggOp::ArgMinPos:
        case AggOp::ListSorted:
        case AggOp::TopK:
        case AggOp::BottomK:
        case AggOp::Udaf:
            return true;
        default:
            return false;
    }
}

bool agg_needs_row_order(AggOp op) {
    switch (op) {
        case AggOp::ArgMaxPos:
        case AggOp::ArgMinPos:
        case AggOp::ListSorted:
        case AggOp::TopK:
        case AggOp::BottomK:
        case AggOp::Udaf:
            return true;
        default:
            return false;
    }
}

void agg_merge(AggState& into, const AggState& other) {
    dstd::Vector<std::int64_t> order(static_cast<std::size_t>(other.ngroups()));
    std::iota(order.begin(), order.end(), 0);
    agg_merge(into, other, order);
}

namespace {

// Two partials of one aggregate must hold the same temporal value column: its
// type, unit and zone decide the type of the result. A side that never saw the
// column (a seeded state) is unknown and matches. Another mismatch (an integer
// column in one partial, a float in the other) stays a merge into the wider
// domain, as the schemaless readers rely on.
dstd::Result<void> check_field_types(const AggState& into,
                                     const AggState& other) {
    const std::size_t n =
        std::min(into.field_type.size(), other.field_type.size());
    for (std::size_t j = 0; j < n; ++j) {
        const TypeId a = into.field_type[j];
        const TypeId b = other.field_type[j];
        if (a == TypeId::Unknown || b == TypeId::Unknown) continue;
        if (!is_temporal_type(a) && !is_temporal_type(b)) continue;
        // A side with no value takes the other's form.
        if (field_blank(into, j) || field_blank(other, j)) continue;
        const bool timed = is_timed_type(a);
        if (a != b ||
            (timed && (into.field_time_unit[j] != other.field_time_unit[j])) ||
            (a == TypeId::Timestamp &&
             into.field_timezone[j] != other.field_timezone[j]))
            return common::make_error<
                "agg_merge: value column {} is {} in one partial and {} "
                "(or another unit or zone) in the other">(
                common::ErrorCode::InvalidArgument, j, type_name(a),
                type_name(b));
    }
    // A typed set of dates, timestamps or decimals holds raw ticks or bytes,
    // which mean the same value only under the same unit, zone or scale.
    for (std::size_t s = 0; s < std::min(into.specs.size(), other.specs.size());
         ++s) {
        const int slot = into.spec_set[s];
        // A typed set holds raw values and an untyped one their text.
        if (slot >= 0 && set_typed(into.specs[s]) != set_typed(other.specs[s]))
            return common::make_error<
                "agg_merge: set_union '{}' is typed in one partial and "
                "untyped in the other">(common::ErrorCode::InvalidArgument,
                                        into.specs[s].out);
        if (slot < 0 || into.specs[s].param < 2.0 ||
            other.specs[s].param < 2.0 ||
            static_cast<std::size_t>(slot) >= other.set_elem_type.size())
            continue;
        const DataType& a = into.set_elem_type[static_cast<std::size_t>(slot)];
        const DataType& b = other.set_elem_type[static_cast<std::size_t>(slot)];
        const auto raw = [](TypeId t) {
            return t == TypeId::Date32 || t == TypeId::Date64 ||
                   t == TypeId::Timestamp || t == TypeId::Decimal128;
        };
        if ((raw(a.id) || raw(b.id)) && !(a == b))
            return common::make_error<
                "agg_merge: set_union '{}' holds {} in one partial and {} "
                "(or another unit, zone or scale) in the other">(
                common::ErrorCode::InvalidArgument, into.specs[s].out,
                type_name(a.id), type_name(b.id));
    }
    return {};
}

// The merge of `other` into `into`, `other` already in `into`'s forms when
// `widened`.
void merge_from(AggState& into, const AggState& other,
                dstd::Span<const std::int64_t> order, bool widened) {
    if (!widened)
        into.float_bound = std::min(std::numeric_limits<double>::max(),
                                    into.float_bound + other.float_bound);
    // Two states of one light layout merge as they are, and `into` goes on
    // taking rows in the light form; any other pair is merged as field stats.
    const bool light_merge =
        into.inited && other.inited && !widened && into.light_matches(other);
    if (light_merge) {
        for (std::size_t fj = 0; fj < into.nf; ++fj)
            into.light_top[fj] |= other.light_top[fj];
    } else {
        into.settle_light();
    }
    if (other.udaf_error) into.udaf_note(*other.udaf_error);
    if (!other.inited) return;
    if (into.inited) {
        if (dstd::Result<void> same = check_field_types(into, other); !same) {
            into.udaf_note(std::move(same.error()));
            return;
        }
        // `other` is never widened: a copy of it is, when the two differ.
        if (!widened && !same_forms(into, other)) {
            dstd::Result<AggStatePtr> copy =
                agg_deserialize(agg_serialize(other), false, &other);
            if (!copy) {
                into.udaf_note(std::move(copy.error()));
                return;
            }
            (*copy)->group_first_row = other.group_first_row;
            if (dstd::Result<void> wide = widen_pair(into, **copy); !wide) {
                into.udaf_note(std::move(wide.error()));
                return;
            }
            merge_from(into, **copy, order, true);
            return;
        }
        for (std::size_t j = 0;
             j < std::min(into.field_type.size(), other.field_type.size()); ++j)
            if (into.field_type[j] == TypeId::Unknown &&
                other.field_type[j] != TypeId::Unknown) {
                into.field_type[j] = other.field_type[j];
                into.field_time_unit[j] = other.field_time_unit[j];
                into.field_timezone[j] = other.field_timezone[j];
            }
    }
    if (into.inited) {
        for (std::size_t slot = 0;
             slot < std::min(into.bw_type.size(), other.bw_type.size()); ++slot)
            bw_meet(into, slot, other.bw_type[slot], other.bw_sign[slot]);
        for (std::size_t vc = 0;
             vc < std::min(into.raw_form.size(), other.raw_form.size()); ++vc)
            if (raw_int(into.raw_form[vc]) && raw_int(other.raw_form[vc]))
                into.raw_form[vc] =
                    raw_meet(into.raw_form[vc], other.raw_form[vc]);
        // A typed set's element type is set by the first rows it sees, so a
        // state with none takes it from one that has it.
        for (std::size_t s = 0;
             s < std::min(into.specs.size(), other.specs.size()); ++s) {
            const int slot = into.spec_set[s];
            if (slot < 0 || into.specs[s].param >= 2.0 ||
                other.specs[s].param < 2.0 ||
                static_cast<std::size_t>(slot) >= other.set_elem_type.size())
                continue;
            into.specs[s].param = other.specs[s].param;
            into.set_elem_type[static_cast<std::size_t>(slot)] =
                other.set_elem_type[static_cast<std::size_t>(slot)];
        }
    }
    if (!into.inited) {
        into.adopt_layout(other);
        into.adopt_keys(other);
        into.inited = true;
        if (other.light_on && !widened && into.ngroups() == 0 &&
            into.fstats.empty()) {
            into.light_on = true;
            into.init_light();
            for (std::size_t fj = 0; fj < into.nf; ++fj)
                into.light_top[fj] |= other.light_top[fj];
        }
    }
    dstd::Vector<std::uint32_t> dyn_map;
    if (other.has_dyn) dyn_map = into.dyn_remap(other);
    if (into.has_dyn)
        into.dyn_light_open_for_merge(other,
                                      other.has_dyn ? &dyn_map : nullptr);
    dstd::Vector<std::int64_t> udaf_into;
    // A block of groups is probed first and merged after, so the loads of one
    // group's table slot, key and cells overlap those of the next instead of
    // stalling one after another. The keys of `other` are distinct, so a probe
    // is not changed by the groups the block adds.
    constexpr std::size_t BLOCK = 32;
    std::int64_t found[BLOCK];
    for (std::size_t b = 0; b < order.size(); b += BLOCK) {
        const std::size_t m = std::min(BLOCK, order.size() - b);
        for (std::size_t r = 0; r < m; ++r)
            found[r] = into.find_group_of_other(other, order[b + r]);
        for (std::size_t r = 0; r < m; ++r) {
            if (found[r] < 0)
                found[r] = into.group_of_other(other, order[b + r]);
            if (into.has_udaf) udaf_into.push_back(found[r]);
            const auto g = static_cast<std::size_t>(found[r]);
            dstd::bits::prefetch_write(into.counts.data() + g);
            if (!into.fstats.empty())
                for (std::size_t fj = 0; fj < std::min<std::size_t>(into.nf, 4);
                     ++fj) {
                    const FieldStat* f = into.fstats.data() + g * into.nf + fj;
                    dstd::bits::prefetch_write(f);
                    dstd::bits::prefetch_write(
                        reinterpret_cast<const char*>(f) + 64);
                }
        }
        for (std::size_t r = 0; r < m; ++r)
            into.merge_group(found[r], other, order[b + r],
                             other.has_dyn ? &dyn_map : nullptr, nullptr, true);
    }
    if (into.has_udaf) into.udaf_combine(other, udaf_into, order);
}

}  // namespace

std::uint64_t agg_group_lookups() {
    return group_lookups.load(std::memory_order_relaxed);
}

void agg_merge(AggState& into, const AggState& other,
               dstd::Span<const std::int64_t> order) {
    merge_from(into, other, order, false);
}

bool agg_pack_shape(AggState& st, dstd::Span<const Series* const> keys,
                    dstd::Span<const Series* const> values, AggPacked& out) {
    if (!st.inited && !agg_accumulate(st, keys, values, 0, 0)) return false;
    dstd::Vector<PlainKey> k;
    dstd::Vector<Plain8> v;
    if (!st.inited || !light_reducers(st) || st.has_sketch ||
        !plain_shape(st, keys, values, 0, 0, k, v) || k.empty() ||
        k.size() > 21)
        return false;
    for (const PlainKey& kk : k)
        if (kk.has_nulls()) return false;
    out.W = key_word_count(k);
    out.strings = out.W > k.size();
    out.nf = st.nf;
    out.nulls = false;
    for (const Plain8& c : v) out.nulls |= c.validity != nullptr;
    out.stride = 1 + out.W + out.nf + (out.nulls ? 1 : 0);
    return out.stride <= AggPages::PAGE_WORDS / 8 &&
           keys[0]->length() < (std::int64_t{1} << 32);
}

bool agg_pack(const AggState& st, dstd::Span<const Series* const> keys,
              dstd::Span<const Series* const> values, std::int64_t begin,
              std::int64_t end, const AggPacked& shape,
              dstd::Vector<AggPages>& out,
              dstd::FunctionRef<void(std::size_t)> full) {
    dstd::Vector<PlainKey> k;
    dstd::Vector<Plain8> v;
    if (!plain_shape(st, keys, values, begin, end, k, v)) return false;
    // The partition from the hash's top word, scaled to any count.
    const auto parts = static_cast<std::uint64_t>(out.size());
    for (AggPages& p : out)
        if (p.stride == 0) p.open(shape.stride);
    // The row loop with the word count fixed, so the copies are plain
    // stores; a wider key takes the general loop.
    const bool any_float = any_float_key(k);
    auto run = [&]<std::size_t WK>() {
        std::uint64_t w[WK > 0 ? WK : 64];
        for (std::int64_t i = begin; i < end; ++i) {
            if (!key_words(k, any_float, i, w)) return false;
            const std::uint64_t h = hash_words(w, WK > 0 ? WK : shape.W);
            const auto p = static_cast<std::size_t>(((h >> 32) * parts) >> 32);
            AggPages& dst = out[p];
            std::uint64_t* r = dst.next();
            r[0] = (static_cast<std::uint64_t>(i) << 32) |
                   static_cast<std::uint32_t>(h);
            if constexpr (WK > 0) {
                for (std::size_t j = 0; j < WK; ++j) r[1 + j] = w[j];
            } else {
                for (std::size_t j = 0; j < shape.W; ++j) r[1 + j] = w[j];
            }
            std::uint64_t* vals = r + 1 + shape.W;
            std::uint64_t mask = 0;
            for (std::size_t fj = 0; fj < shape.nf; ++fj) {
                vals[fj] = v[fj].bits(i);
                if (v[fj].is_null(i)) mask |= std::uint64_t{1} << fj;
            }
            if (shape.nulls) vals[shape.nf] = mask;
            if (dst.count == dst.per_page) full(p);
        }
        return true;
    };
    switch (shape.W) {
        case 1:
            return run.template operator()<1>();
        case 2:
            return run.template operator()<2>();
        case 3:
            return run.template operator()<3>();
        case 4:
            return run.template operator()<4>();
        case 5:
            return run.template operator()<5>();
        case 6:
            return run.template operator()<6>();
        default:
            return run.template operator()<0>();
    }
}

void agg_accumulate_packed(AggState& st, dstd::Span<const Series* const> keys,
                           dstd::Span<const Series* const> values,
                           const AggPacked& shape, const AggPages& rows) {
    if (!st.inited && !agg_accumulate(st, keys, values, 0, 0))
        dstd::fatal("agg_accumulate_packed: the columns were rejected");
    dstd::Vector<PlainKey> k;
    dstd::Vector<Plain8> v;
    if (!plain_shape(st, keys, values, 0, 0, k, v))
        dstd::fatal("agg_accumulate_packed: not a packable shape");
    if (st.ngroups() == 0 && st.fstats.empty()) {
        st.light_on = true;
        st.init_light();
    }
    if (!st.light_on || !fast_open(st, k, true))
        dstd::fatal("agg_accumulate_packed: not a light state");
    const std::size_t nf = st.nf;
    // The packed pages arrive in no fixed order, so a float sum would not give
    // the same bits on every run (order_free refuses it).
    for (std::size_t fj = 0; fj < nf; ++fj)
        if (v[fj].domain == FieldStatDomain::F64 &&
            (st.light_mask[fj] & AggState::LIGHT_SUM))
            dstd::fatal("agg_accumulate_packed: a float sum is order bound");
    const std::size_t W = shape.W;
    for (std::size_t pg = 0; pg < rows.pages.size(); ++pg) {
        const std::size_t m =
            std::min(rows.per_page, rows.count - pg * rows.per_page);
        const std::uint64_t* page = rows.pages[pg].get();
        for (std::size_t r = 0; r < m; ++r) {
            const std::uint64_t* rec = page + r * shape.stride;
            const std::uint64_t* w = rec + 1;
            // The hash's low word, doubled up: the slot bits and a tag.
            const std::uint64_t h32 = rec[0] & 0xFFFFFFFFULL;
            const std::uint64_t h = (h32 << 32) | h32;
            std::int64_t g = fast_lookup(st, h, w);
            if (g < 0) {
                g = slow_group_words(st, k, w);
                if (static_cast<std::size_t>(g) == st.fast_hash.size())
                    fast_add(st, h, w);
            }
            const auto gi = static_cast<std::size_t>(g);
            const auto row = static_cast<std::int64_t>(rec[0] >> 32);
            if (gi == st.group_first_row.size())
                st.group_first_row.push_back(row);
            else if (row < st.group_first_row[gi])
                st.group_first_row[gi] = row;
            st.counts[gi]++;
            const std::uint64_t* vals = w + W;
            const std::uint64_t mask = shape.nulls ? vals[nf] : 0;
            std::uint64_t* lr = st.light.data() + gi * st.light_stride;
            for (std::size_t fj = 0; fj < nf; ++fj) {
                if ((mask >> fj) & 1) continue;
                if (const int wr =
                        light_add(lr, st.light_off[fj], st.light_mask[fj], fj,
                                  v[fj].domain, vals[fj])) [[unlikely]]
                    add_carry(st, gi * nf + fj, wr);
            }
        }
    }
}

AggStatePtr agg_in_first_seen_order(AggStatePtr st) {
    if (!st || !st->inited || !agg_first_rows_known(*st)) return st;
    const dstd::Vector<std::int64_t>& first = st->group_first_row;
    if (std::is_sorted(first.begin(), first.end())) return st;
    dstd::Vector<std::int64_t> order(first.size());
    std::iota(order.begin(), order.end(), 0);
    std::sort(order.begin(), order.end(), [&](std::int64_t a, std::int64_t b) {
        return first[static_cast<std::size_t>(a)] <
               first[static_cast<std::size_t>(b)];
    });
    agg_permute_groups(*st, order);
    return st;
}

AggStatePtr agg_merge_many(dstd::Vector<AggStatePtr>& partials) {
    std::size_t widest = partials.size();
    for (std::size_t p = 0; p < partials.size(); ++p)
        if (partials[p] && partials[p]->inited &&
            (widest == partials.size() ||
             partials[p]->ngroups() > partials[widest]->ngroups()))
            widest = p;
    if (widest == partials.size()) {
        for (AggStatePtr& p : partials)
            if (p) return std::move(p);
        return nullptr;
    }
    double float_bound = 0.0;
    for (const AggStatePtr& p : partials)
        if (p) float_bound += p->float_bound;
    AggStatePtr base = std::move(partials[widest]);
    base->float_bound =
        std::min(std::numeric_limits<double>::max(), float_bound);
    for (const AggStatePtr& p : partials) {
        if (!p) continue;
        if (p->udaf_error) base->udaf_note(*p->udaf_error);
        for (std::size_t slot = 0;
             slot < std::min(base->bw_type.size(), p->bw_type.size()); ++slot)
            bw_meet(*base, slot, p->bw_type[slot], p->bw_sign[slot]);
    }
    // Every partial takes the widest type of each key and field: the base
    // widens to each in turn, then each widens to the base.
    {
        dstd::Vector<AggState*> parts{base.get()};
        for (AggStatePtr& p : partials)
            if (p && p->inited) parts.push_back(p.get());
        if (dstd::Result<void> met = meet_int_domains(parts); !met) {
            base->udaf_note(std::move(met.error()));
            return base;
        }
    }
    for (int pass = 0; pass < 2; ++pass)
        for (AggStatePtr& p : partials)
            if (p && p->inited)
                if (dstd::Result<void> wide = widen_pair(*base, *p); !wide) {
                    base->udaf_note(std::move(wide.error()));
                    return base;
                }
    for (const AggStatePtr& p : partials)
        if (p && p->inited)
            if (dstd::Result<void> same = check_field_types(*base, *p); !same) {
                base->udaf_note(std::move(same.error()));
                return base;
            }
    // Partials of one layout merge in the light form, which holds a cell as
    // the words its reducers read; any other mix is expanded into field stats.
    bool light = true;
    for (const AggStatePtr& p : partials)
        if (p && p->inited && !base->light_matches(*p)) light = false;
    if (!light) base->settle_light();
    if (light)
        for (const AggStatePtr& p : partials)
            if (p && p->inited)
                for (std::size_t fj = 0; fj < base->nf; ++fj)
                    base->light_top[fj] |= p->light_top[fj];
    dstd::Vector<const AggState*> others;
    dstd::Vector<std::size_t> owner;  // the partial each of `others` came from
    for (std::size_t i = 0; i < partials.size(); ++i)
        if (partials[i] && partials[i]->inited) {
            others.push_back(light ? partials[i].get()
                                   : &settled(*partials[i]));
            owner.push_back(i);
        }
    // One remap per partial, built here because it grows base's name table
    // and the merges below run in parallel.
    dstd::Vector<dstd::Vector<std::uint32_t>> dyn_map(others.size());
    for (std::size_t p = 0; p < others.size(); ++p)
        if (others[p]->has_dyn) dyn_map[p] = base->dyn_remap(*others[p]);
    // Before the parallel merge, as taking or dropping the light dyn form
    // rewrites the whole state.
    if (base->has_dyn)
        for (std::size_t p = 0; p < others.size(); ++p)
            base->dyn_light_open_for_merge(
                *others[p], others[p]->has_dyn ? &dyn_map[p] : nullptr);

    // Each other's group -> base group, or -1: one fork-join over every
    // (partial, group) pair.
    dstd::Vector<dstd::Vector<std::int64_t>> map(others.size());
    dstd::Vector<std::int64_t> offset(others.size() + 1, 0);
    for (std::size_t p = 0; p < others.size(); ++p) {
        map[p].assign(static_cast<std::size_t>(others[p]->ngroups()), -1);
        offset[p + 1] = offset[p] + others[p]->ngroups();
    }
    parallel_for(offset.back(), 1024, [&](std::int64_t b, std::int64_t e) {
        std::size_t p = 0;
        while (offset[p + 1] <= b) ++p;
        for (std::int64_t x = b; x < e; ++x) {
            while (offset[p + 1] <= x) ++p;
            const std::int64_t j = x - offset[p];
            map[p][static_cast<std::size_t>(j)] =
                base->find_group_of_other(*others[p], j);
        }
    });
    // The groups the others add: at most each partial's unmapped groups, and at
    // least those of one. The per-group arrays grow once and not as each group
    // arrives, unless they may have the room: a copy of them is then waste.
    std::size_t added = 0;
    std::size_t least = 0;
    for (const dstd::Vector<std::int64_t>& m : map) {
        const auto fresh =
            static_cast<std::size_t>(std::count(m.begin(), m.end(), -1));
        added += fresh;
        least = std::max(least, fresh);
    }
    const auto held = static_cast<std::size_t>(base->ngroups());
    if (held + least > base->counts.capacity())
        base->reserve_groups(held + added);
    // One partial at a time, in order, and each is released once merged. The
    // groups of one partial map to distinct groups here, so they merge in
    // parallel, and a group still sees the partials in order.
    bool rows_known = agg_first_rows_known(*base);
    for (const AggState* o : others)
        rows_known = rows_known && agg_first_rows_known(*o);
    for (std::size_t p = 0; p < others.size(); ++p) {
        dstd::Vector<std::int64_t>& m = map[p];
        const dstd::Vector<std::uint32_t>* dm =
            others[p]->has_dyn ? &dyn_map[p] : nullptr;
        for (std::size_t j = 0; j < m.size(); ++j)
            if (m[j] < 0)
                m[j] = base->group_of_other(*others[p],
                                            static_cast<std::int64_t>(j));
        // The new groups' first rows are taken by the merge like any other.
        if (rows_known)
            base->group_first_row.resize(
                static_cast<std::size_t>(base->ngroups()),
                std::numeric_limits<std::int64_t>::max());
        // A light cell holds a float sum as one double. Two finite cells that
        // pass the largest double merge to inf here, and the part of the sum
        // that only a field stat keeps is lost, so the cell is inf, NaN, or a
        // finite number within the plain-add tolerance of the sum. The caller
        // redoes those cells (repair_float_sums); merge_from settles the state
        // instead.
        AggState::LightCarries carried;
        std::mutex carried_mutex;
        parallel_for(static_cast<std::int64_t>(m.size()), 1024,
                     [&](std::int64_t jb, std::int64_t je) {
                         AggState::LightCarries mine;
                         for (std::int64_t j = jb; j < je; ++j)
                             base->merge_group(m[static_cast<std::size_t>(j)],
                                               *others[p], j, dm, &mine);
                         if (mine.empty()) return;
                         const std::lock_guard<std::mutex> lock(carried_mutex);
                         carried.insert(carried.end(), mine.begin(),
                                        mine.end());
                     });
        for (const auto& [slot, wraps] : carried)
            base->light_carry[slot] = wraps;
        // The UDAF tables merge one after another: each is used by one thread.
        if (base->has_udaf) {
            dstd::Vector<std::int64_t> from(m.size());
            std::iota(from.begin(), from.end(), std::int64_t{0});
            base->udaf_combine(*others[p], m, from);
        }
        partials[owner[p]].reset();
        m = {};
    }
    return base;
}

// The bucket text `text` cut to a multiple of `width`. A seeded bucket is an
// unsigned time, a scanned one a signed value. A text that is neither stays.
static dstd::String recut_bucket(dstd::StringView text, std::int64_t width) {
    if (const auto time = dstd::from_chars<std::uint64_t>(text)) {
        const auto w = static_cast<std::uint64_t>(width);
        return dstd::to_string(*time / w * w);
    }
    if (const auto time = dstd::from_chars<std::int64_t>(text))
        return dstd::to_string(*time / width * width);
    return dstd::String(text);
}

AggStatePtr agg_regroup(const AggState& src_in,
                        dstd::Span<const std::int32_t> keep,
                        std::int64_t bucket_recut) {
    const AggState& src = settled(src_in);
    AggStatePtr dst(new AggState());
    dst->specs = src.specs;
    dst->init_layout();
    if (src.udaf_error) dst->udaf_note(*src.udaf_error);
    dst->adopt_layout(src);  // field_domain/field_is_str are value-derived
    dst->nkeys = keep.size();
    dst->key_is_bytes.resize(dst->nkeys);
    dst->key_domain.resize(dst->nkeys);
    dst->key_type.resize(dst->nkeys);
    dst->key_json.assign(dst->nkeys, 0);
    dst->key_time_unit.resize(dst->nkeys);
    dst->key_timezone.resize(dst->nkeys);
    dst->key_byte_width.resize(dst->nkeys);
    dst->key_decimal_precision.resize(dst->nkeys);
    dst->key_decimal_scale.resize(dst->nkeys);
    for (std::size_t k = 0; k < dst->nkeys; ++k) {
        const std::size_t s = static_cast<std::size_t>(keep[k]);
        dst->key_is_bytes[k] = src.key_is_bytes[s];
        dst->key_domain[k] = src.key_domain[s];
        dst->key_type[k] = src.key_type[s];
        if (s < src.key_json.size()) dst->key_json[k] = src.key_json[s];
        dst->key_time_unit[k] = src.key_time_unit[s];
        dst->key_timezone[k] = src.key_timezone[s];
        dst->key_byte_width[k] = src.key_byte_width[s];
        dst->key_decimal_precision[k] = src.key_decimal_precision[s];
        dst->key_decimal_scale[k] = src.key_decimal_scale[s];
    }
    dst->clear_keys();
    dst->inited = true;

    const std::int64_t ng = src.ngroups();
    dstd::Vector<std::int64_t> udaf_into;
    // A seeded state holds its bucket as text.
    const bool recut_text =
        bucket_recut > 0 && !keep.empty() &&
        src.key_is_bytes[static_cast<std::size_t>(keep[0])] != 0;
    dstd::String recut;
    for (std::int64_t j = 0; j < ng; ++j) {
        if (recut_text) {
            const dstd::StringView text =
                src.skey_cols[static_cast<std::size_t>(keep[0])]
                             [static_cast<std::size_t>(j)];
            recut = recut_bucket(text, bucket_recut);
        }
        const std::int64_t g = dst->find_or_add_group(
            [&](std::size_t k) -> std::int64_t {
                std::int64_t v =
                    src.ikey_cols[static_cast<std::size_t>(keep[k])]
                                 [static_cast<std::size_t>(j)];
                if (k == 0 && bucket_recut > 0)
                    v = (v / bucket_recut) * bucket_recut;
                return v;
            },
            [&](std::size_t k) -> dstd::StringView {
                if (k == 0 && recut_text) return recut;
                return src.skey_cols[static_cast<std::size_t>(keep[k])]
                                    [static_cast<std::size_t>(j)];
            },
            [&](std::size_t k) {
                return src.nkey_cols[static_cast<std::size_t>(keep[k])]
                                    [static_cast<std::size_t>(j)] != 0;
            });
        dst->merge_group(g, src, j);
        if (dst->has_udaf) udaf_into.push_back(g);
    }
    if (dst->has_udaf) {
        dstd::Vector<std::int64_t> from(udaf_into.size());
        std::iota(from.begin(), from.end(), std::int64_t{0});
        dst->udaf_combine(src, udaf_into, from);
    }
    return dst;
}

AggStatePtr agg_clip_occupancy(const AggState& src_in, std::uint64_t lo,
                               std::uint64_t hi, std::int64_t bucket_width,
                               double bucket_scale,
                               std::int64_t bucket_origin) {
    const AggState& src = settled(src_in);
    dstd::Vector<std::int32_t> all(src.nkeys);
    std::iota(all.begin(), all.end(), 0);
    AggStatePtr dst = agg_regroup(src, all);
    AggState& st = *dst;
    if (!st.has_occ) return dst;
    const std::size_t n_occ = st.n_occ;
    if (bucket_width <= 0) {
        std::fill(st.occ_ts.begin(), st.occ_ts.end(), lo);
        std::fill(st.occ_te.begin(), st.occ_te.end(), hi);
        return dst;
    }

    auto bucket_of = [&](std::uint64_t t) {
        const double rel = static_cast<double>(t) * bucket_scale -
                           static_cast<double>(bucket_origin);
        return static_cast<std::int64_t>(
                   std::floor(rel / static_cast<double>(bucket_width))) *
                   bucket_width +
               bucket_origin;
    };
    // The first raw time past bucket k, settled against bucket_of so a
    // rounded edge never splits an interval off its own bucket.
    auto end_of = [&](std::int64_t k) {
        const double e =
            std::ceil(static_cast<double>(k + bucket_width) / bucket_scale);
        std::uint64_t t = e > 0 ? static_cast<std::uint64_t>(e) : 0;
        while (bucket_of(t) <= k) ++t;
        while (t > 0 && bucket_of(t - 1) > k) --t;
        return t;
    };

    const std::size_t nkeys = st.nkeys;
    dstd::HashMap<dstd::String, std::size_t> rest_at;
    dstd::Vector<dstd::Vector<std::int64_t>> rests;
    dstd::String sig;
    const std::int64_t ng = st.ngroups();
    for (std::int64_t g = 0; g < ng; ++g) {
        const std::size_t gi = static_cast<std::size_t>(g);
        sig.clear();
        for (std::size_t k = 1; k < nkeys; ++k) {
            const bool null = st.nkey_cols[k][gi] != 0;
            sig.push_back(null ? '\0' : '\1');
            if (null) continue;
            if (st.key_is_bytes[k]) {
                const dstd::String& v = st.skey_cols[k][gi];
                const std::uint64_t len = v.size();
                sig.append(reinterpret_cast<const char*>(&len), sizeof(len));
                sig += v;
            } else {
                const std::int64_t v = st.ikey_cols[k][gi];
                sig.append(reinterpret_cast<const char*>(&v), sizeof(v));
            }
        }
        auto [it, fresh] = rest_at.try_emplace(sig, rests.size());
        if (fresh) rests.emplace_back();
        rests[it->second].push_back(g);
    }

    dstd::Vector<dstd::Pair<std::uint64_t, std::int64_t>> pts;
    dstd::Vector<std::int64_t> ik(nkeys);
    dstd::Vector<dstd::String> sk(nkeys);
    dstd::Vector<std::uint8_t> nk(nkeys);
    for (const dstd::Vector<std::int64_t>& members : rests) {
        const std::size_t rep = static_cast<std::size_t>(members.front());
        for (std::size_t k = 1; k < nkeys; ++k) {
            ik[k] = st.key_is_bytes[k] ? 0 : st.ikey_cols[k][rep];
            sk[k] = st.key_is_bytes[k] ? st.skey_cols[k][rep] : dstd::String();
            nk[k] = st.nkey_cols[k][rep];
        }
        auto slot_of = [&](std::int64_t bucket, std::size_t slot) {
            const std::int64_t g = st.find_or_add_group(
                [&](std::size_t k) { return k == 0 ? bucket : ik[k]; },
                [&](std::size_t k) { return dstd::StringView(sk[k]); },
                [&](std::size_t k) { return k != 0 && nk[k] != 0; });
            return static_cast<std::size_t>(g) * n_occ + slot;
        };
        for (std::size_t slot = 0; slot < n_occ; ++slot) {
            pts.clear();
            for (const std::int64_t g : members) {
                const std::size_t o =
                    static_cast<std::size_t>(g) * n_occ + slot;
                pts.insert(pts.end(), st.occ_deltas[o].begin(),
                           st.occ_deltas[o].end());
                st.occ_deltas[o].clear();
                st.occ_total[o] = 0;
            }
            std::sort(pts.begin(), pts.end());
            std::int64_t depth = 0;
            std::uint64_t prev = 0;
            for (const auto& [t, d] : pts) {
                for (std::uint64_t x = prev; depth > 0;) {
                    const std::int64_t k = bucket_of(x);
                    const std::uint64_t e = end_of(k);
                    const std::size_t o = slot_of(k, slot);
                    const auto dep = static_cast<std::uint64_t>(depth);
                    if (e > t) {
                        st.occ_total[o] += dep * (t - x);
                        break;
                    }
                    st.occ_total[o] += dep * (e - x);
                    st.occ_deltas[o][e] -= depth;
                    const std::size_t next = slot_of(bucket_of(e), slot);
                    st.occ_deltas[next][e] += depth;
                    x = e;
                }
                const std::size_t o = slot_of(bucket_of(t), slot);
                st.occ_deltas[o][t] += d;
                depth += d;
                prev = t;
            }
        }
    }

    for (std::int64_t g = 0; g < st.ngroups(); ++g) {
        const std::int64_t k = st.ikey_cols[0][static_cast<std::size_t>(g)];
        const std::uint64_t b = std::max(end_of(k - bucket_width), lo);
        const std::uint64_t e = std::max(std::min(end_of(k), hi), b);
        for (std::size_t slot = 0; slot < n_occ; ++slot) {
            st.occ_ts[static_cast<std::size_t>(g) * n_occ + slot] = b;
            st.occ_te[static_cast<std::size_t>(g) * n_occ + slot] = e;
        }
    }
    return dst;
}

}  // namespace dftracer::utils::dataframe
