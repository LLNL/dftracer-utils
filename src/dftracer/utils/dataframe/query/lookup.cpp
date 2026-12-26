// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/internal/float16.h>
#include <dftracer/utils/dataframe/query/vectorize.h>
#include <dftracer/utils/dstd/algorithm.h>
#include <dftracer/utils/dstd/deque.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/decorrelate.h>
#include <dftracer/utils/json/record_parser.h>

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <utility>

namespace dftracer::utils::dataframe::query {

namespace {

dstd::Unexpected<dstd::Error> fail(dstd::StringView why) {
    return common::make_error(common::ErrorCode::InvalidArgument,
                              dstd::fmt<"View::duql {}">(why));
}

dstd::Unexpected<dstd::Error> raise(const duql::DuqlError& error) {
    return common::make_error(common::ErrorCode::InvalidArgument,
                              error.message);
}

bool bit(const dataframe::Series& s, std::int64_t r) {
    const auto* bits = s.data<std::uint8_t>();
    return (bits[r >> 3] >> (r & 7)) & 1;
}

template <class T>
bool int_key(dstd::String& out, const dataframe::Series& s, std::int64_t r) {
    const T v = s.data<T>()[r];
    if constexpr (std::is_signed_v<T>) {
        if (v < 0) {
            duql::append_int_key(
                out, true,
                std::uint64_t{0} -
                    static_cast<std::uint64_t>(static_cast<std::int64_t>(v)));
            return true;
        }
    }
    duql::append_int_key(out, false, static_cast<std::uint64_t>(v));
    return true;
}

// Row `r` of a FLAT column as the row evaluator reads it.
dstd::Optional<duql::Cell> cell_of(const dataframe::Series& s, std::int64_t r) {
    if (s.is_null(r)) return duql::Cell::null();
    switch (s.type()) {
        case dataframe::TypeId::Int8:
        case dataframe::TypeId::Int16:
        case dataframe::TypeId::Int32:
        case dataframe::TypeId::Int64:
        case dataframe::TypeId::Uint8:
        case dataframe::TypeId::Uint16:
        case dataframe::TypeId::Uint32:
            return duql::Cell{s.slice(r, 1)
                                  .cast(dataframe::TypeId::Int64)
                                  .data<std::int64_t>()[0]};
        case dataframe::TypeId::Uint64:
            return duql::Cell{s.data<std::uint64_t>()[r]};
        case dataframe::TypeId::Float32:
            return duql::Cell{static_cast<double>(s.data<float>()[r])};
        case dataframe::TypeId::Float64:
            return duql::Cell{s.data<double>()[r]};
        case dataframe::TypeId::Bool:
            return duql::Cell{bit(s, r)};
        case dataframe::TypeId::String:
        case dataframe::TypeId::LargeString:
            return duql::Cell{dstd::String(s.string_at(r))};
        default:
            return dstd::nullopt;
    }
}

}  // namespace

bool append_json_key(dstd::String& out, dstd::StringView text) {
    thread_local dftracer::utils::json::RecordParser parser;
    simdjson::dom::element el;
    if (parser.parse(text.data(), text.size()).get(el) != simdjson::SUCCESS)
        return false;
    switch (el.type()) {
        case simdjson::dom::element_type::INT64: {
            const std::int64_t v = el.get_int64().value_unsafe();
            duql::append_int_key(
                out, v < 0,
                v < 0 ? std::uint64_t{0} - static_cast<std::uint64_t>(v)
                      : static_cast<std::uint64_t>(v));
            return true;
        }
        case simdjson::dom::element_type::UINT64:
            duql::append_int_key(out, false, el.get_uint64().value_unsafe());
            return true;
        case simdjson::dom::element_type::DOUBLE:
            return duql::append_double_key(out, el.get_double().value_unsafe());
        case simdjson::dom::element_type::STRING:
            duql::append_string_key(out, el.get_string().value_unsafe());
            return true;
        case simdjson::dom::element_type::BOOL:
            duql::append_bool_key(out, el.get_bool().value_unsafe());
            return true;
        default:
            return false;
    }
}

namespace {

// Row `r` of a FLAT column as duql orders it; nullopt for null, NaN and
// containers. A JSON cell's string is kept in `owned`.
dstd::Optional<duql::Ordered> ordered_of(const dataframe::Series& s,
                                         std::int64_t r,
                                         dstd::Deque<dstd::String>& owned) {
    if (s.is_null(r)) return dstd::nullopt;
    auto real = [](double d) -> dstd::Optional<duql::Ordered> {
        if (std::isnan(d)) return dstd::nullopt;
        return duql::Ordered{d};
    };
    auto whole = [&](auto v) {
        return duql::Ordered{static_cast<std::int64_t>(v)};
    };
    switch (s.type()) {
        case dataframe::TypeId::Int8:
            return whole(s.data<std::int8_t>()[r]);
        case dataframe::TypeId::Int16:
            return whole(s.data<std::int16_t>()[r]);
        case dataframe::TypeId::Int32:
            return whole(s.data<std::int32_t>()[r]);
        case dataframe::TypeId::Int64:
            return whole(s.data<std::int64_t>()[r]);
        case dataframe::TypeId::Uint8:
            return whole(s.data<std::uint8_t>()[r]);
        case dataframe::TypeId::Uint16:
            return whole(s.data<std::uint16_t>()[r]);
        case dataframe::TypeId::Uint32:
            return whole(s.data<std::uint32_t>()[r]);
        case dataframe::TypeId::Uint64:
            return duql::Ordered{s.data<std::uint64_t>()[r]};
        case dataframe::TypeId::Float32:
            return real(static_cast<double>(s.data<float>()[r]));
        case dataframe::TypeId::Float64:
            return real(s.data<double>()[r]);
        case dataframe::TypeId::Bool:
            return duql::Ordered{bit(s, r)};
        case dataframe::TypeId::String:
        case dataframe::TypeId::LargeString:
            break;
        default:
            return dstd::nullopt;
    }
    if (!s.is_json()) return duql::Ordered{s.string_at(r)};
    thread_local dftracer::utils::json::RecordParser parser;
    const dstd::StringView text = s.string_at(r);
    simdjson::dom::element el;
    if (parser.parse(text.data(), text.size()).get(el) != simdjson::SUCCESS)
        return dstd::nullopt;
    switch (el.type()) {
        case simdjson::dom::element_type::INT64:
            return duql::Ordered{el.get_int64().value_unsafe()};
        case simdjson::dom::element_type::UINT64:
            return duql::Ordered{el.get_uint64().value_unsafe()};
        case simdjson::dom::element_type::DOUBLE:
            return real(el.get_double().value_unsafe());
        case simdjson::dom::element_type::STRING:
            owned.emplace_back(el.get_string().value_unsafe());
            return duql::Ordered{dstd::StringView(owned.back())};
        case simdjson::dom::element_type::BOOL:
            return duql::Ordered{el.get_bool().value_unsafe()};
        default:
            return dstd::nullopt;
    }
}

bool integral(dataframe::TypeId t) {
    switch (t) {
        case dataframe::TypeId::Int8:
        case dataframe::TypeId::Int16:
        case dataframe::TypeId::Int32:
        case dataframe::TypeId::Int64:
        case dataframe::TypeId::Uint8:
        case dataframe::TypeId::Uint16:
        case dataframe::TypeId::Uint32:
        case dataframe::TypeId::Uint64:
        case dataframe::TypeId::Bool:
            return true;
        default:
            return false;
    }
}

// A float cell as a key: a NaN is one value, as in every join.
bool float_key(dstd::String& out, double v) {
    if (std::isnan(v)) {
        duql::append_nan_key(out);
        return true;
    }
    return duql::append_double_key(out, v);
}

}  // namespace

bool append_cell_key(dstd::String& out, const dataframe::Series& s,
                     std::int64_t r) {
    if (s.is_null(r)) return false;
    switch (s.type()) {
        case dataframe::TypeId::Int8:
            return int_key<std::int8_t>(out, s, r);
        case dataframe::TypeId::Int16:
            return int_key<std::int16_t>(out, s, r);
        case dataframe::TypeId::Int32:
            return int_key<std::int32_t>(out, s, r);
        case dataframe::TypeId::Int64:
            return int_key<std::int64_t>(out, s, r);
        case dataframe::TypeId::Uint8:
            return int_key<std::uint8_t>(out, s, r);
        case dataframe::TypeId::Uint16:
            return int_key<std::uint16_t>(out, s, r);
        case dataframe::TypeId::Uint32:
            return int_key<std::uint32_t>(out, s, r);
        case dataframe::TypeId::Uint64:
            return int_key<std::uint64_t>(out, s, r);
        case dataframe::TypeId::Float16:
            return float_key(out, static_cast<double>(dataframe::half_to_float(
                                      s.data<std::uint16_t>()[r])));
        case dataframe::TypeId::Float32:
            return float_key(out, static_cast<double>(s.data<float>()[r]));
        case dataframe::TypeId::Float64:
            return float_key(out, s.data<double>()[r]);
        case dataframe::TypeId::Bool:
            duql::append_bool_key(out, bit(s, r));
            return true;
        case dataframe::TypeId::String:
        case dataframe::TypeId::LargeString:
            if (s.is_json()) return append_json_key(out, s.string_at(r));
            duql::append_string_key(out, s.string_at(r));
            return true;
        default:
            return false;
    }
}

dataframe::DataFrame flat_frame(dataframe::DataFrame f) {
    for (auto& c : f.columns)
        if (!c.is_flat()) c = c.materialize();
    return f;
}

namespace {

std::uint64_t series_bytes(const dataframe::Series& s) {
    const std::int64_t n = s.length();
    std::uint64_t bytes =
        s.null_count() > 0 ? static_cast<std::uint64_t>((n + 7) / 8) : 0;
    switch (s.type()) {
        case dataframe::TypeId::String:
        case dataframe::TypeId::LargeString:
            bytes += static_cast<std::uint64_t>(n + 1) *
                     (s.type() == dataframe::TypeId::String ? 4 : 8);
            for (std::int64_t r = 0; r < n; ++r) bytes += s.string_at(r).size();
            return bytes;
        case dataframe::TypeId::List:
        case dataframe::TypeId::LargeList:
            bytes += static_cast<std::uint64_t>(n + 1) * 4;
            [[fallthrough]];
        case dataframe::TypeId::Struct:
            for (std::int64_t i = 0; i < s.num_children(); ++i)
                bytes += series_bytes(s.child(i));
            return bytes;
        default:
            return bytes + dataframe::buffer_bytes(s.type(), n);
    }
}

}  // namespace

std::uint64_t frame_bytes(const dataframe::DataFrame& f) {
    std::uint64_t bytes = 0;
    for (const auto& c : f.columns) bytes += series_bytes(c);
    return bytes;
}

dstd::Optional<std::size_t> column_of(const dataframe::DataFrame& f,
                                      dstd::StringView name) {
    for (std::size_t i = 0; i < f.names.size(); ++i)
        if (f.names[i] == name) return i;
    for (std::size_t i = 0; i < f.names.size(); ++i)
        if (f.names[i].size() == name.size() + 5 &&
            dstd::StringView(f.names[i]).starts_with("args.") &&
            dstd::StringView(f.names[i]).substr(5) == name)
            return i;
    return dstd::nullopt;
}

dstd::SharedPtr<const duql::LookupTable> make_lookup_table(
    dstd::String name, dstd::SharedPtr<const dataframe::DataFrame> frame,
    dstd::Span<const std::size_t> columns) {
    if (std::any_of(frame->columns.begin(), frame->columns.end(),
                    [](const dataframe::Series& c) { return !c.is_flat(); })) {
        dataframe::DataFrame flat;
        flat.names = frame->names;
        for (const dataframe::Series& c : frame->columns)
            flat.columns.push_back(c.is_flat() ? c.share() : c.materialize());
        frame = dstd::make_shared<const dataframe::DataFrame>(std::move(flat));
    }
    auto t = dstd::make_shared<duql::LookupTable>();
    t->name = std::move(name);
    const std::int64_t n = frame->num_rows();
    dstd::String key;
    for (std::int64_t r = 0; r < n; ++r) {
        key.clear();
        bool keyed = true;
        for (const auto c : columns)
            if (!append_cell_key(key, frame->columns[c], r)) {
                keyed = false;
                break;
            }
        if (keyed) t->rows[key].push_back(r);
    }
    t->frame = std::move(frame);
    t->key_columns.assign(columns.begin(), columns.end());
    return t;
}

namespace {

// The range index of `t`, whose `rows` are its keys' rows, over the range
// column `range` and the value column `value`; it takes over `t.rows`.
dstd::Result<void> index_range(duql::LookupTable& t, duql::RangeRead read,
                               std::size_t range,
                               dstd::Optional<std::size_t> value) {
    auto ix = dstd::make_shared<duql::RangeIndex>();
    const dataframe::DataFrame& f = *t.frame;
    const dataframe::Series& by = f.columns[range];
    const dataframe::Series* arg = value ? &f.columns[*value] : nullptr;
    const bool tree =
        read != duql::RangeRead::Rows && read != duql::RangeRead::Count;
    if ((read == duql::RangeRead::Sum || read == duql::RangeRead::Mean) &&
        arg) {
        const dataframe::TypeId type = arg->type();
        const bool number = integral(type) ||
                            type == dataframe::TypeId::Float32 ||
                            type == dataframe::TypeId::Float64 ||
                            arg->null_count() == arg->length();
        if (!number || arg->is_json())
            return fail(
                dstd::fmt<"'{}' sums a column that is not a typed number; "
                          "cast it with int() or float() in the "
                          "sub-query">(t.name));
        ix->integral = integral(type);
    }
    dstd::Vector<dstd::Pair<duql::Ordered, std::int64_t>> sorted;
    dstd::Vector<duql::RangeIndex::Node> leaves;
    for (auto& [key, rows] : t.rows) {
        sorted.clear();
        for (const std::int64_t r : rows)
            if (auto v = ordered_of(by, r, ix->owned))
                sorted.emplace_back(std::move(*v), r);
        if (sorted.empty()) continue;
        dstd::stable_sort(
            sorted.begin(), sorted.end(), [](const auto& a, const auto& b) {
                return duql::compare_ordered(a.first, b.first) < 0;
            });
        const auto first = static_cast<std::int64_t>(ix->rows.size());
        for (auto& [v, r] : sorted) {
            const auto at = static_cast<std::int64_t>(ix->rows.size());
            ix->rows.push_back(r);
            ix->values.push_back(v);
            if (!tree) continue;
            duql::RangeIndex::Node leaf;
            if (arg && !arg->is_null(r)) {
                switch (read) {
                    case duql::RangeRead::CountValues:
                        leaf.count = 1;
                        break;
                    case duql::RangeRead::CountIf: {
                        const auto b = ordered_of(*arg, r, ix->owned);
                        const auto* yes = b ? std::get_if<bool>(&*b) : nullptr;
                        leaf.count = yes && *yes ? 1 : 0;
                        break;
                    }
                    case duql::RangeRead::Sum:
                    case duql::RangeRead::Mean:
                        leaf.count = 1;
                        if (ix->integral)
                            leaf.isum = std::visit(
                                [](const auto& x) -> duql::RangeWide {
                                    using T = std::decay_t<decltype(x)>;
                                    if constexpr (std::is_same_v<T, bool>)
                                        return x ? 1 : 0;
                                    else if constexpr (std::is_same_v<
                                                           T, std::int64_t> ||
                                                       std::is_same_v<
                                                           T, std::uint64_t>)
                                        return static_cast<duql::RangeWide>(x);
                                    else
                                        return 0;
                                },
                                *ordered_of(*arg, r, ix->owned));
                        else if (auto d = ordered_of(*arg, r, ix->owned))
                            leaf.fsum = std::get<double>(*d);
                        else
                            leaf.fsum = std::nan("");
                        break;
                    case duql::RangeRead::Min:
                    case duql::RangeRead::Max:
                        ix->args.resize(ix->rows.size());
                        ix->args.back() = ordered_of(*arg, r, ix->owned);
                        if (ix->args.back()) leaf.best = at;
                        break;
                    case duql::RangeRead::None:
                    case duql::RangeRead::Rows:
                    case duql::RangeRead::Count:
                        break;
                }
            }
            leaves.push_back(leaf);
        }
        ix->keys.emplace(
            key, dstd::Pair<std::int64_t, std::int64_t>{
                     first, static_cast<std::int64_t>(ix->rows.size())});
    }
    ix->args.resize(ix->rows.size());
    if (tree) duql::build_range_tree(*ix, read, leaves);
    t.rows.clear();
    t.range = std::move(ix);
    return {};
}

}  // namespace

dstd::Result<dstd::SharedPtr<const duql::LookupTable>> make_lookup_table(
    const duql::TLookup& l, dstd::SharedPtr<const dataframe::DataFrame> frame) {
    if (joined(l))
        return fail(dstd::fmt<"'{}' reads its rows through a join, not a "
                              "table">(l.name));
    const dataframe::DataFrame& f = *frame;
    dstd::Vector<std::size_t> columns;
    dstd::Optional<std::size_t> range;
    if (l.range != duql::RangeRead::None) {
        range = column_of(f, duql::CORRELATED_RANGE);
        if (!range)
            return fail(dstd::fmt<"'{}' has no column '{}'">(
                l.name, duql::CORRELATED_RANGE));
    }
    switch (l.kind) {
        case duql::LookupKind::In:
            if (!range && f.columns.size() != l.keys.size())
                return fail(
                    dstd::fmt<"'{}' gives {} columns; 'in' compares {}">(
                        l.name, f.columns.size(),
                        l.keys.size() - l.correlated));
            for (std::size_t i = 0; i < f.columns.size(); ++i)
                if (!range || i != *range) columns.push_back(i);
            break;
        case duql::LookupKind::Arrow:
            for (const auto& target : l.target) {
                const auto c = column_of(f, target);
                if (!c)
                    return fail(
                        dstd::fmt<"'{}' has no key column '{}' for '->'">(
                            l.name, target));
                columns.push_back(*c);
            }
            break;
        case duql::LookupKind::Scalar:
            if (!l.keys.empty()) {
                for (const auto& target : l.target) {
                    const auto c = column_of(f, target);
                    if (!c)
                        return fail(dstd::fmt<"'{}' has no key column '{}'">(
                            l.name, target));
                    columns.push_back(*c);
                }
            } else if (f.columns.size() != 1 || f.num_rows() > 1)
                return fail(
                    dstd::fmt<"the sub-query '{}' gives {} rows and {} "
                              "columns; a sub-query in an expression gives "
                              "one row and one column">(l.name, f.num_rows(),
                                                        f.columns.size()));
            break;
    }
    auto t = std::const_pointer_cast<duql::LookupTable>(
        make_lookup_table(l.name, std::move(frame), columns));
    if (l.kind == duql::LookupKind::Arrow)
        t->value = column_of(*t->frame, l.column);
    if (l.kind == duql::LookupKind::Scalar && l.keys.empty() &&
        !t->frame->columns.empty())
        t->value = 0;
    if (l.kind == duql::LookupKind::Scalar && !l.keys.empty())
        t->value = column_of(*t->frame, l.column);
    if (range) {
        if (auto ok = index_range(*t, l.range, *range, t->value); !ok)
            return ok.error();
    }
    if (t->value) {
        const dataframe::Series& v = t->frame->columns[*t->value];
        t->cells.reserve(static_cast<std::size_t>(v.length()));
        for (std::int64_t r = 0; r < v.length(); ++r)
            t->cells.push_back(cell_of(v, r));
    }
    return t;
}

dstd::String row_key(dstd::Span<const dataframe::Series* const> keys,
                     std::int64_t r) {
    dstd::String key;
    for (const auto* k : keys) append_cell_key(key, *k, r);
    return key;
}

Matches match(const duql::LookupTable& table,
              dstd::Span<const dataframe::Series* const> keys, std::int64_t n) {
    Matches m;
    m.offsets.reserve(static_cast<std::size_t>(n) + 1);
    m.offsets.push_back(0);
    m.keyed.assign(static_cast<std::size_t>(n), 0);
    dstd::String key;
    for (std::int64_t r = 0; r < n; ++r) {
        key.clear();
        bool keyed = true;
        for (const auto* k : keys)
            if (!append_cell_key(key, *k, r)) {
                keyed = false;
                break;
            }
        if (keyed) {
            m.keyed[static_cast<std::size_t>(r)] = 1;
            if (const auto* hits = table.find(key))
                m.rows.insert(m.rows.end(), hits->begin(), hits->end());
        }
        m.offsets.push_back(static_cast<std::int64_t>(m.rows.size()));
    }
    return m;
}

bool same_cell(const dataframe::Series& x, std::int64_t a,
               const dataframe::Series& y, std::int64_t b) {
    // Text is read in any layout, other values only in a FLAT column.
    const auto key_of = [](dstd::String& out, const dataframe::Series& s,
                           std::int64_t r) {
        if (s.encoding() == dataframe::Encoding::Flat ||
            s.type() == dataframe::TypeId::String ||
            s.type() == dataframe::TypeId::LargeString)
            return append_cell_key(out, s, r);
        const std::int64_t row[] = {r};
        return append_cell_key(out, s.take(row).materialize(), 0);
    };
    dstd::String ka;
    dstd::String kb;
    const bool ha = key_of(ka, x, a);
    const bool hb = key_of(kb, y, b);
    if (!ha || !hb) return ha == hb && x.is_null(a) == y.is_null(b);
    return ka == kb;
}

namespace {

dstd::Result<dataframe::Series> range_column(
    const duql::TLookup& t, const duql::LookupTable& table,
    dstd::Span<const dataframe::Series* const> keys, std::int64_t n) {
    const std::size_t bounds = (t.low ? 1 : 0) + (t.high ? 1 : 0);
    const std::size_t keyed = keys.size() - bounds;
    const std::size_t subject = keys.size() - t.correlated;
    const bool in = t.kind == duql::LookupKind::In;
    const bool picks = !in && (t.range == duql::RangeRead::Rows ||
                               t.range == duql::RangeRead::Min ||
                               t.range == duql::RangeRead::Max);
    const bool reals =
        t.range == duql::RangeRead::Mean ||
        (t.range == duql::RangeRead::Sum && !table.range->integral);
    const auto rows = static_cast<std::size_t>(n);
    dstd::Vector<std::uint8_t> bits((rows + 7) / 8, 0);
    dstd::Vector<std::uint8_t> valid(bits.size(), 0);
    dstd::Vector<std::int64_t> pick(picks ? rows : 0, -1);
    dstd::Vector<std::int64_t> ints(!in && !picks && !reals ? rows : 0, 0);
    dstd::Vector<double> doubles(reals ? rows : 0, 0);
    dstd::String key;
    dstd::Deque<dstd::String> owned;
    for (std::int64_t r = 0; r < n; ++r) {
        const auto i = static_cast<std::size_t>(r);
        key.clear();
        owned.clear();
        std::size_t known = 0;
        while (known < keyed && append_cell_key(key, *keys[known], r)) ++known;
        if (in && known < subject) continue;
        dstd::Optional<duql::Ordered> low;
        dstd::Optional<duql::Ordered> high;
        std::size_t b = keyed;
        if (t.low) low = ordered_of(*keys[b++], r, owned);
        if (t.high) high = ordered_of(*keys[b], r, owned);
        duql::RangeAnswer a;
        if (known == keyed) {
            a = duql::range_answer(t, table, key, low, high);
        } else if (t.range == duql::RangeRead::Count ||
                   t.range == duql::RangeRead::CountValues ||
                   t.range == duql::RangeRead::CountIf) {
            a.number = duql::Number{std::int64_t{0}};
        }
        const auto bit = static_cast<std::uint8_t>(1u << (r & 7));
        if (in) {
            if ((a.rows > 0) != t.negated) bits[i >> 3] |= bit;
            valid[i >> 3] |= bit;
        } else if (picks) {
            pick[i] = a.row;
        } else if (a.number) {
            if (reals)
                doubles[i] = std::get<double>(*a.number);
            else
                ints[i] = std::get<std::int64_t>(*a.number);
            valid[i >> 3] |= bit;
        }
    }
    if (const auto failure = t.slot->failure.get()) return raise(*failure);
    if (in)
        return dataframe::Series::flat(dataframe::TypeId::Bool, bits.data(), n,
                                       valid.data());
    if (picks) {
        if (!table.value)
            return dataframe::Series::nulls(dataframe::TypeId::Bool, n);
        return table.frame->columns[*table.value].take(pick);
    }
    if (reals)
        return dataframe::Series::flat_f64(doubles.data(), n, valid.data());
    return dataframe::Series::flat_i64(ints.data(), n, valid.data());
}

}  // namespace

dstd::Result<dataframe::Series> lookup_column(
    const duql::TLookup& t, dstd::Span<const dataframe::Series* const> keys,
    std::int64_t n) {
    const duql::LookupTable* table = t.slot ? t.slot->table.get() : nullptr;
    if (!table)
        return fail(
            dstd::fmt<"'{}' was read before its rows were bound">(t.name));
    if (t.range != duql::RangeRead::None)
        return range_column(t, *table, keys, n);
    const dataframe::DataFrame& f = *table->frame;
    if (t.kind == duql::LookupKind::Scalar) {
        if (f.num_rows() == 0 || f.columns.empty())
            return dataframe::Series::nulls(dataframe::TypeId::Bool, n);
        return f.columns[0].take(
            dstd::Vector<std::int64_t>(static_cast<std::size_t>(n), 0));
    }
    const Matches m = match(*table, keys, n);
    if (t.kind == duql::LookupKind::In) {
        dstd::Vector<std::uint8_t> out((static_cast<std::size_t>(n) + 7) / 8,
                                       0);
        dstd::Vector<std::uint8_t> valid(out.size(), 0);
        const std::size_t subject = t.keys.size() - t.correlated;
        dstd::String scratch;
        for (std::int64_t r = 0; r < n; ++r) {
            const auto i = static_cast<std::size_t>(r);
            bool known = true;
            for (std::size_t k = 0; k < subject && known; ++k) {
                scratch.clear();
                known = append_cell_key(scratch, *keys[k], r);
            }
            if (!known) continue;
            const bool hit = m.offsets[i + 1] > m.offsets[i];
            const auto b = static_cast<std::uint8_t>(1u << (r & 7));
            if (hit != t.negated) out[i >> 3] |= b;
            valid[i >> 3] |= b;
        }
        return dataframe::Series::flat(dataframe::TypeId::Bool, out.data(), n,
                                       valid.data());
    }
    if (!table->value)
        return dataframe::Series::nulls(dataframe::TypeId::Bool, n);
    const dataframe::Series& value = f.columns[*table->value];
    dstd::Vector<std::int64_t> pick(static_cast<std::size_t>(n), -1);
    for (std::int64_t r = 0; r < n; ++r) {
        const auto i = static_cast<std::size_t>(r);
        const std::int64_t lo = m.offsets[i];
        const std::int64_t hi = m.offsets[i + 1];
        if (lo == hi) continue;
        const std::int64_t first = m.rows[static_cast<std::size_t>(lo)];
        for (std::int64_t h = lo + 1; h < hi; ++h)
            if (!same_cell(value, first, value,
                           m.rows[static_cast<std::size_t>(h)]))
                return raise(
                    duql::conflict_error(*table, t.column, row_key(keys, r)));
        pick[i] = first;
    }
    return value.take(pick);
}

dataframe::Series in_column(dstd::Span<const dataframe::Series* const> keys,
                            std::size_t subject,
                            const dataframe::Series& matched, bool negated) {
    const std::int64_t n = matched.length();
    dstd::Vector<std::uint8_t> out((static_cast<std::size_t>(n) + 7) / 8, 0);
    dstd::Vector<std::uint8_t> valid(out.size(), 0);
    dstd::String scratch;
    for (std::int64_t r = 0; r < n; ++r) {
        bool known = true;
        for (std::size_t k = 0; k < subject && known; ++k) {
            scratch.clear();
            known = append_cell_key(scratch, *keys[k], r);
        }
        if (!known) continue;
        const auto i = static_cast<std::size_t>(r);
        const auto b = static_cast<std::uint8_t>(1u << (r & 7));
        if (matched.is_null(r) == negated) out[i >> 3] |= b;
        valid[i >> 3] |= b;
    }
    return dataframe::Series::flat(dataframe::TypeId::Bool, out.data(), n,
                                   valid.data());
}

dstd::Result<dataframe::Series> scalar_column(
    dstd::StringView name, dstd::Span<const dataframe::Series* const> keys,
    const dataframe::Series& nest, std::size_t field,
    const dataframe::DataFrame* empty) {
    const std::int64_t n = nest.length();
    const std::int32_t* off = nest.offsets();
    dataframe::DataFrame values;
    values.names.push_back(dstd::SharedString{duql::CORRELATED_VALUE});
    values.columns.push_back(
        nest.child(0).child(static_cast<std::int64_t>(field)));
    std::int64_t none = -1;
    if (empty) {
        if (empty->num_rows() != 1)
            return fail(dstd::fmt<"'{}' over no rows gives {} rows, not one">(
                name, empty->num_rows()));
        none = values.num_rows();
        const dataframe::DataFrame* const parts[] = {&values, empty};
        dstd::Result<dataframe::DataFrame> merged =
            dataframe::concat(parts, dataframe::ConcatHow::Diagonal);
        if (!merged) return merged.error();
        values = std::move(*merged);
    }
    dstd::Vector<std::int64_t> pick(static_cast<std::size_t>(n), none);
    for (std::int64_t r = 0; r < n; ++r) {
        const std::int64_t rows = nest.is_null(r) ? 0 : off[r + 1] - off[r];
        if (rows > 1)
            return raise(duql::scalar_conflict_error(
                name, row_key(keys, r), static_cast<std::size_t>(rows)));
        if (rows == 1) pick[static_cast<std::size_t>(r)] = off[r];
    }
    const auto v = column_of(values, duql::CORRELATED_VALUE);
    return values.columns[*v].take(pick);
}

}  // namespace dftracer::utils::dataframe::query
