// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/column_name.h>
#include <dftracer/utils/common/field_ref.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/view_builder.h>
#include <dftracer/utils/dataframe/kernels/dictionary.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/deque.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/json/canonical.h>
#include <dftracer/utils/json/dom_form.h>
#include <dftracer/utils/json/json_escape.h>
#include <dftracer/utils/json/record_parser.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/reserved_args.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/agg_fold.h>
#include <dftracer/utils/trace/views/arg_type.h>
#include <dftracer/utils/trace/views/event_source.h>
#include <dftracer/utils/trace/views/native_row_fold.h>

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <limits>
#include <type_traits>
#include <utility>
#include <variant>

namespace dftracer::utils::trace::views::detail {

namespace {

bool is_top_level(dstd::StringView f) {
    return f == "name" || f == "cat" || f == "pid" || f == "tid" || f == "ts" ||
           f == "dur" || f == "ph";
}

// fhash/hhash are group dimensions parsed into dedicated interned-id fields
// (not `ev.args`), so the row builder resolves them the same way group_by does.
bool is_hash_field(dstd::StringView f) { return f == "fhash" || f == "hhash"; }

// io_cat is a computed dimension (dfanalyzer I/O category), derived per row
// from the event name, not a stored field.
bool is_iocat_field(dstd::StringView f) { return f == "io_cat"; }

// acc_pat is a computed dimension whose key is the constant "0" for every event
// (the engine agg path uses '0'), not a stored field.
bool is_accpat_field(dstd::StringView f) { return f == "acc_pat"; }

// An agg-engine group-key-string request (see native_row_fold.h). Sets `field`
// to the underlying field name and `arg_only` (append_arg vs append_value).
bool is_agg_key_field(dstd::StringView sel, dstd::StringView& field,
                      bool& arg_only) {
    if (sel.starts_with(AGG_KEY_ARG_PREFIX)) {
        field = sel.substr(AGG_KEY_ARG_PREFIX.size());
        arg_only = true;
        return true;
    }
    if (sel.starts_with(AGG_KEY_FIELD_PREFIX)) {
        field = sel.substr(AGG_KEY_FIELD_PREFIX.size());
        arg_only = false;
        return true;
    }
    if (sel.starts_with(AGG_KEY_JSON_PREFIX)) {
        field = sel.substr(AGG_KEY_JSON_PREFIX.size());
        arg_only = false;
        return true;
    }
    return false;
}

// An agg-engine numeric-arg value-column request (see native_row_fold.h). Sets
// `name` to the arg name (or the "size" pseudo-field).
bool is_num_arg_field(dstd::StringView sel, dstd::StringView& name) {
    if (!sel.starts_with(AGG_NUM_ARG_PREFIX)) return false;
    name = sel.substr(AGG_NUM_ARG_PREFIX.size());
    return true;
}

// An agg-engine fold-derived value-column request (see native_row_fold.h). Sets
// `name` to the derived field ("size" or "te").
bool is_derived_agg_field(dstd::StringView sel, dstd::StringView& name) {
    if (!sel.starts_with(AGG_DERIVED_PREFIX)) return false;
    name = sel.substr(AGG_DERIVED_PREFIX.size());
    return true;
}

constexpr dstd::StringView WINDOW_PREFIX = "__win:";
constexpr dstd::StringView CLIP_PREFIX = "__clip:";
constexpr dstd::StringView LIST_PREFIX = "__list:";
constexpr dstd::StringView OWN_PREFIX = "__own:";
constexpr dstd::StringView MEMBER_PREFIX = "__own_in:";

// "__list:<spec>:<path>", as list_token writes it.
bool parse_list_sel(dstd::StringView sel, dstd::StringView& spec,
                    dstd::StringView& path) {
    if (!sel.starts_with(LIST_PREFIX)) return false;
    const dstd::StringView s = sel.substr(LIST_PREFIX.size());
    const std::size_t colon = s.find(':');
    if (colon == dstd::StringView::npos) return false;
    spec = s.substr(0, colon);
    path = s.substr(colon + 1);
    return true;
}

struct WindowSel {
    std::uint64_t lo = 0;
    std::uint64_t hi = 0;
    dstd::StringView rest;
};

// "<prefix><lo>:<hi>:<rest>", as window_token and clip_token write it.
bool parse_window_sel(dstd::StringView sel, dstd::StringView prefix,
                      WindowSel& w) {
    if (!sel.starts_with(prefix)) return false;
    const dstd::StringView s = sel.substr(prefix.size());
    const std::size_t a = s.find(':');
    if (a == dstd::StringView::npos) return false;
    const std::size_t b = s.find(':', a + 1);
    if (b == dstd::StringView::npos) return false;
    w.lo = dstd::from_chars<std::uint64_t>(s.substr(0, a)).value_or(0);
    w.hi =
        dstd::from_chars<std::uint64_t>(s.substr(a + 1, b - a - 1)).value_or(0);
    w.rest = s.substr(b + 1);
    return true;
}

dstd::String window_sel(dstd::StringView prefix, std::uint64_t lo,
                        std::uint64_t hi, dstd::StringView rest) {
    dstd::String out(prefix);
    out += dstd::to_string(lo);
    out += ':';
    out += dstd::to_string(hi);
    out += ':';
    out += rest;
    return out;
}

// An Arrow-layout validity bitmap (1 = valid) from a per-row present flag;
// empty (no nulls) when every row is present.
dstd::Vector<std::uint8_t> validity_of(dstd::Span<const std::uint8_t> present) {
    if (std::all_of(present.begin(), present.end(),
                    [](std::uint8_t b) { return b != 0; }))
        return {};
    return dataframe::bitmap_of(present);
}

// One array element or struct field value.
struct Scalar {
    enum class K : std::uint8_t { Nul, Bool, Int, Dbl, Str, Json };
    K k = K::Nul;
    std::int64_t i = 0;
    double d = 0;
    dstd::String s;
};

Scalar scalar_of(simdjson::dom::element e) {
    using T = simdjson::dom::element_type;
    Scalar out;
    switch (e.type()) {
        case T::BOOL:
            out.k = Scalar::K::Bool;
            out.i = e.get_bool().value_unsafe() ? 1 : 0;
            break;
        case T::INT64:
            out.k = Scalar::K::Int;
            out.i = e.get_int64().value_unsafe();
            break;
        case T::UINT64: {
            const std::uint64_t u = e.get_uint64().value_unsafe();
            if (u <= static_cast<std::uint64_t>(
                         std::numeric_limits<std::int64_t>::max())) {
                out.k = Scalar::K::Int;
                out.i = static_cast<std::int64_t>(u);
            } else {
                out.k = Scalar::K::Dbl;
                out.d = static_cast<double>(u);
            }
            break;
        }
        case T::DOUBLE:
            out.k = Scalar::K::Dbl;
            out.d = e.get_double().value_unsafe();
            break;
        case T::STRING:
            out.k = Scalar::K::Str;
            out.s = e.get_string().value_unsafe();
            break;
        case T::ARRAY:
        case T::OBJECT:
            out.k = Scalar::K::Json;
            dftracer::utils::json::append_canonical_json(out.s, e);
            break;
        case T::BIGINT:
            out.k = Scalar::K::Str;
            out.s = e.get_bigint().value_unsafe();
            break;
        default:
            break;
    }
    return out;
}

// The letter the values share: i, f, s, b, or j when they mix.
char infer_kind(dstd::Span<const Scalar> vals) {
    bool i = false, d = false, s = false, b = false, j = false;
    for (const Scalar& v : vals) {
        i |= v.k == Scalar::K::Int;
        d |= v.k == Scalar::K::Dbl;
        s |= v.k == Scalar::K::Str;
        b |= v.k == Scalar::K::Bool;
        j |= v.k == Scalar::K::Json;
    }
    if (j ||
        static_cast<int>(i || d) + static_cast<int>(s) + static_cast<int>(b) >
            1)
        return 'j';
    if (d) return 'f';
    if (i) return 'i';
    if (b) return 'b';
    return 's';
}

dataframe::Series column_of(dstd::Span<const Scalar> vals, char kind) {
    const auto n = static_cast<std::int64_t>(vals.size());
    dstd::Vector<std::uint8_t> present(vals.size(), false);
    if (kind == 'i' || kind == 'f') {
        dstd::Vector<std::int64_t> is(vals.size(), 0);
        dstd::Vector<double> ds(vals.size(), 0);
        for (std::size_t r = 0; r < vals.size(); ++r) {
            const Scalar& v = vals[r];
            if (v.k == Scalar::K::Int) {
                is[r] = v.i;
                ds[r] = static_cast<double>(v.i);
                present[r] = true;
            } else if (v.k == Scalar::K::Dbl && kind == 'f') {
                ds[r] = v.d;
                present[r] = true;
            }
        }
        auto vbits = validity_of(present);
        const std::uint8_t* valid = vbits.empty() ? nullptr : vbits.data();
        return kind == 'i' ? dataframe::Series::flat_i64(is.data(), n, valid)
                           : dataframe::Series::flat_f64(ds.data(), n, valid);
    }
    if (kind == 'b') {
        dstd::Vector<std::uint8_t> bits((vals.size() + 7) / 8, 0);
        for (std::size_t r = 0; r < vals.size(); ++r) {
            if (vals[r].k != Scalar::K::Bool) continue;
            present[r] = true;
            if (vals[r].i)
                bits[r >> 3] |= static_cast<std::uint8_t>(1u << (r & 7));
        }
        auto vbits = validity_of(present);
        return dataframe::Series::flat(dataframe::TypeId::Bool, bits.data(), n,
                                       vbits.empty() ? nullptr : vbits.data());
    }
    dstd::Deque<dstd::String> owned;
    dstd::Vector<dstd::StringView> text(vals.size());
    for (std::size_t r = 0; r < vals.size(); ++r) {
        const Scalar& v = vals[r];
        if (v.k == Scalar::K::Nul || (kind == 's' && v.k != Scalar::K::Str))
            continue;
        present[r] = true;
        if (v.k == Scalar::K::Str && kind == 's') {
            text[r] = v.s;
            continue;
        }
        dstd::String& t = owned.emplace_back();
        switch (v.k) {
            case Scalar::K::Str:
                t += '"';
                dftracer::utils::json::append_json_escaped(t, v.s);
                t += '"';
                break;
            case Scalar::K::Bool:
                t = v.i ? "true" : "false";
                break;
            case Scalar::K::Int:
                t = dstd::int_text(v.i);
                break;
            case Scalar::K::Dbl:
                t = dstd::double_text(v.d);
                break;
            default:
                t = v.s;
        }
        text[r] = t;
    }
    auto vbits = validity_of(present);
    return dataframe::Series::strings(dstd::Span<const dstd::StringView>(text),
                                      vbits.empty() ? nullptr : vbits.data());
}

// `a[0].b` as the flattened key `a.0.b` events store it under, with the
// escapes of a column name read back.
dstd::String flat_key(dstd::StringView path) {
    return common::decode_column_key(path, true);
}

// The array at `path` as JSON text, or nullopt when the event holds no
// array there.
dstd::Optional<dstd::String> array_text(
    const FoldEvent& ev, const dftracer::utils::dstd::StringIntern& intern,
    dstd::StringView at) {
    const dstd::String path = flat_key(at);
    PodSource src(ev, intern);
    if (const auto* sp = src.special(path)) {
        if (*sp == FoldEvent::Special::EmptyArray) return "[]";
        if (*sp == FoldEvent::Special::JsonArray) return src.value(path);
        return dstd::nullopt;
    }
    if (src.has(path)) return dstd::nullopt;
    for (const FoldEvent::Side side : src.sides(path))
        if (src.is_object(path, side)) return dstd::nullopt;
    // The caller parses the text, so it needs no canonical form.
    dstd::Optional<dstd::String> text = container_text(ev, intern, path);
    if (!text || text->front() != '[') return dstd::nullopt;
    return text;
}

dataframe::Series list_column(EventRows evs,
                              const dftracer::utils::dstd::StringIntern& intern,
                              dstd::StringView spec, dstd::StringView path) {
    dstd::Vector<dstd::Pair<dstd::String, char>> fields;
    const bool fixed_struct = spec.starts_with('{');
    if (fixed_struct) {
        dstd::StringView body = spec.substr(1, spec.size() - 2);
        while (!body.empty()) {
            const std::size_t comma = std::min(body.find(','), body.size());
            const dstd::StringView f = body.substr(0, comma);
            const std::size_t eq = f.find('=');
            fields.emplace_back(dstd::String(f.substr(0, eq)),
                                eq + 1 < f.size() ? f[eq + 1] : 'j');
            body.remove_prefix(std::min(comma + 1, body.size()));
        }
    }
    dftracer::utils::json::RecordParser parser;
    dstd::Vector<std::int32_t> offsets{0};
    dstd::Vector<std::int64_t> rows;
    bool null_row = false;
    dstd::Vector<Scalar> elems;
    dstd::Vector<dstd::Vector<dstd::Pair<dstd::String, Scalar>>> objects;
    for (std::size_t r = 0; r < evs.size(); ++r) {
        const auto text = array_text(evs[r], intern, path);
        simdjson::dom::element root;
        simdjson::dom::array arr;
        if (!text ||
            (parser.parse(text->data(), text->size()).get(root) !=
                 simdjson::SUCCESS &&
             json::parse_refused(parser, *text).get(root) !=
                 simdjson::SUCCESS) ||
            root.get_array().get(arr) != simdjson::SUCCESS) {
            offsets.push_back(offsets.back());
            rows.push_back(-1);
            null_row = true;
            continue;
        }
        for (auto el : arr) {
            elems.push_back(scalar_of(el));
            if (!fixed_struct) continue;
            auto& obj = objects.emplace_back();
            simdjson::dom::object o;
            if (el.get_object().get(o) == simdjson::SUCCESS)
                for (auto kv : o) obj.emplace_back(kv.key, scalar_of(kv.value));
        }
        offsets.push_back(static_cast<std::int32_t>(elems.size()));
        rows.push_back(static_cast<std::int64_t>(r));
    }
    dataframe::Series values;
    if (fixed_struct) {
        dstd::Vector<dstd::String> names;
        dstd::Vector<dataframe::Series> cols;
        for (const auto& [name, kind] : fields) {
            dstd::Vector<Scalar> vals(objects.size());
            for (std::size_t e = 0; e < objects.size(); ++e)
                for (auto& [k, v] : objects[e])
                    if (k == name) vals[e] = v;
            names.emplace_back(name.data(), name.size());
            cols.push_back(column_of(vals, kind));
        }
        values = dataframe::Series::structs(std::move(names), std::move(cols));
    } else {
        values = column_of(elems, spec == "a" ? infer_kind(elems) : spec[0]);
    }
    dataframe::Series list =
        dataframe::Series::list(offsets, std::move(values));
    if (null_row) return list.take(rows);
    return list;
}

dataframe::Series u64_column(EventRows evs, std::uint64_t FoldEvent::* field,
                             double scale = 1.0) {
    dstd::Vector<std::uint64_t> vals;
    vals.reserve(evs.size());
    if (scale == 1.0)
        for (const auto& ev : evs) vals.push_back(ev.*field);
    else
        for (const auto& ev : evs)
            vals.push_back(static_cast<std::uint64_t>(
                static_cast<double>(ev.*field) * scale + 0.5));
    if (vals.empty())
        return dataframe::Series::flat(dataframe::TypeId::Uint64, nullptr, 0);
    const void* p = vals.data();
    return dataframe::Series::from_borrowed(dataframe::TypeId::Uint64, p,
                                            vals.size(), std::move(vals));
}

// The duration of each event, scaled: null where the record carried no
// numeric dur, as number_typed("dur") reports it.
dataframe::Series dur_column(EventRows evs, double time_scale) {
    dstd::Vector<std::uint64_t> vals;
    dstd::Vector<std::uint8_t> present;
    vals.reserve(evs.size());
    present.reserve(evs.size());
    const auto scaled = [time_scale](std::uint64_t dur) {
        return time_scale == 1.0
                   ? dur
                   : static_cast<std::uint64_t>(
                         static_cast<double>(dur) * time_scale + 0.5);
    };
    for (const auto& ev : evs) {
        vals.push_back(ev.has_dur ? scaled(ev.dur) : 0);
        present.push_back(ev.has_dur);
    }
    if (vals.empty())
        return dataframe::Series::flat(dataframe::TypeId::Uint64, nullptr, 0);
    auto vbits = validity_of(present);
    const void* p = vals.data();
    return dataframe::Series::from_borrowed(
        dataframe::TypeId::Uint64, p, vals.size(), std::move(vals),
        vbits.empty() ? nullptr : vbits.data());
}

// First-seen id -> code table, reused per worker. A slot is live when its
// stamp equals the current generation, so clearing is one increment.
struct IdCodeTable {
    dstd::Vector<std::uint32_t> keys;
    dstd::Vector<std::int32_t> codes;
    dstd::Vector<std::uint32_t> stamps;
    std::uint32_t stamp = 0;
    std::size_t mask = 0;

    void reset(std::size_t slots) {
        if (slots > keys.size()) {
            keys.assign(slots, 0);
            codes.assign(slots, 0);
            stamps.assign(slots, 0);
            stamp = 0;
        }
        mask = slots - 1;
        if (++stamp == 0) {
            std::fill(stamps.begin(), stamps.end(), 0);
            stamp = 1;
        }
    }

    // Code of `id`; a new id gets `next` and `fresh` is set.
    std::int32_t find_or_add(std::uint32_t id, std::int32_t next, bool& fresh) {
        // 0x9E3779B1 is the prime near 2^32 / golden ratio, Knuth's
        // multiplicative hashing (TAOCP vol. 3, 6.4).
        std::size_t i = (id * 0x9E3779B1u) & mask;
        for (;; i = (i + 1) & mask) {
            if (stamps[i] != stamp) {
                stamps[i] = stamp;
                keys[i] = id;
                codes[i] = next;
                fresh = true;
                return next;
            }
            if (keys[i] == id) {
                fresh = false;
                return codes[i];
            }
        }
    }
};

// Views into intern chunks: each chunk a column uses is added to the builder
// once, found again through the last hit or a short list.
class ChunkViews {
   public:
    explicit ChunkViews(const dftracer::utils::dstd::StringIntern& intern)
        : intern_(intern) {}

    void append(dataframe::ViewBuilder& b, std::uint32_t id) {
        const auto loc = intern_.locate(id);
        if (loc.len <= 12) {
            return b.append_inline(
                dstd::StringView(loc.data ? loc.data : "", loc.len));
        }
        b.append(dstd::StringView(loc.data, loc.len), buffer_of(b, loc.chunk));
    }

   private:
    std::int32_t buffer_of(dataframe::ViewBuilder& b, std::uint32_t chunk) {
        if (have_last_ && chunk == last_chunk_) return last_index_;
        for (const auto& [c, index] : seen_)
            if (c == chunk) return remember(chunk, index);
        auto owner = intern_.chunk(chunk);
        const auto* data = reinterpret_cast<const std::uint8_t*>(owner->data());
        const auto size = owner->size();
        const auto index =
            b.add_buffer(dataframe::borrow_buffer(data, size, owner));
        seen_.emplace_back(chunk, index);
        return remember(chunk, index);
    }

    std::int32_t remember(std::uint32_t chunk, std::int32_t index) {
        have_last_ = true;
        last_chunk_ = chunk;
        last_index_ = index;
        return index;
    }

    const dftracer::utils::dstd::StringIntern& intern_;
    dstd::Vector<dstd::Pair<std::uint32_t, std::int32_t>> seen_;
    std::uint32_t last_chunk_ = 0;
    std::int32_t last_index_ = 0;
    bool have_last_ = false;
};

// A column over a buffer that holds every row's bytes back to back; row r
// ends at ends[r]. The buffer is shared, so the column copies no bytes.
dataframe::Series text_view_column(const dstd::SharedPtr<dstd::String>& data,
                                   dstd::Span<const std::size_t> ends,
                                   dstd::Span<const std::uint8_t> present,
                                   bool json) {
    dataframe::ViewBuilder b;
    b.reserve(static_cast<std::int64_t>(ends.size()));
    std::int32_t index = 0;
    if (!data->empty())
        index = b.add_buffer(
            dataframe::borrow_buffer(data->data(), data->size(), data));
    std::size_t begin = 0;
    for (std::size_t r = 0; r < ends.size(); ++r) {
        if (!present[r])
            b.append_null();
        else
            b.append(dstd::StringView(data->data() + begin, ends[r] - begin),
                     index);
        begin = ends[r];
    }
    return b.finish(dataframe::TypeId::String, json);
}

}  // namespace

dataframe::Series interned_column(
    dstd::Span<const std::uint32_t> ids,
    const dftracer::utils::dstd::StringIntern& intern) {
    constexpr auto NO_ID = dftracer::utils::dstd::StringIntern::NO_ID;
    const std::size_t n = ids.size();
    const std::size_t cap = n / 4;
    ChunkViews views(intern);

    if (cap > 0) {
        thread_local IdCodeTable table;
        std::size_t slots = 2;
        while (slots < cap * 2) slots <<= 1;
        table.reset(slots);
        dstd::Vector<std::int32_t> codes(n, 0);
        dstd::Vector<std::uint32_t> distinct;
        dstd::Vector<std::uint8_t> present(n, true);
        bool all_valid = true;
        bool fits = true;
        for (std::size_t r = 0; r < n; ++r) {
            const std::uint32_t id = ids[r];
            if (id == NO_ID) {
                present[r] = false;
                all_valid = false;
                continue;
            }
            bool fresh;
            const auto code = table.find_or_add(
                id, static_cast<std::int32_t>(distinct.size()), fresh);
            if (fresh) {
                if (distinct.size() >= cap) {
                    fits = false;
                    break;
                }
                distinct.push_back(id);
            }
            codes[r] = code;
        }
        if (fits && !distinct.empty()) {
            dataframe::ViewBuilder values;
            values.reserve(static_cast<std::int64_t>(distinct.size()));
            for (std::uint32_t id : distinct) views.append(values, id);
            dstd::Vector<std::uint8_t> vbits;
            if (!all_valid) vbits = validity_of(present);
            return dataframe::dictionary_from_codes(
                codes, values.finish(dataframe::TypeId::String, false),
                vbits.empty() ? nullptr : vbits.data());
        }
    }

    dataframe::ViewBuilder b;
    b.reserve(static_cast<std::int64_t>(n));
    for (std::uint32_t id : ids) {
        if (id == NO_ID)
            b.append_null();
        else
            views.append(b, id);
    }
    return b.finish(dataframe::TypeId::String, false);
}

namespace {

dstd::Vector<std::uint32_t> ids_of(EventRows evs,
                                   std::uint32_t FoldEvent::* field) {
    dstd::Vector<std::uint32_t> ids(evs.size());
    for (std::size_t r = 0; r < evs.size(); ++r) ids[r] = evs[r].*field;
    return ids;
}

dataframe::Series str_id_column(
    EventRows evs, std::uint32_t FoldEvent::* field,
    const dftracer::utils::dstd::StringIntern& intern) {
    return interned_column(ids_of(evs, field), intern);
}

double arg_double(const FoldEvent::ArgValue& v) {
    return std::visit([](auto x) { return static_cast<double>(x); }, v);
}

std::uint64_t arg_uint(const FoldEvent::ArgValue& v) {
    if (const auto* u = std::get_if<std::uint64_t>(&v)) return *u;
    return static_cast<std::uint64_t>(std::get<std::int64_t>(v));
}

// A number as JSON text: integers exactly, doubles in shortest round-trip
// form.
dstd::String number_text(const FoldEvent::ArgValue& v) {
    if (const auto* i = std::get_if<std::int64_t>(&v))
        return dstd::to_string(*i);
    if (const auto* u = std::get_if<std::uint64_t>(&v))
        return dstd::to_string(*u);
    return dftracer::utils::dstd::double_text(std::get<double>(v));
}

// A numeric column of the per-row args: a zero-filled buffer the Series
// borrows, with the validity bitmap the fold already built. The numeric kind
// picks the element type, the TypeId and the conversion at compile time.
template <ArgType::Kind K>
dataframe::Series numeric_arg_column(
    dstd::Span<const FoldEvent::ArgValue* const> vals, std::int64_t n,
    const std::uint8_t* valid) {
    using Elem =
        std::conditional_t<K == ArgType::Kind::Dbl, double,
                           std::conditional_t<K == ArgType::Kind::Uint,
                                              std::uint64_t, std::int64_t>>;
    constexpr dataframe::TypeId tid =
        K == ArgType::Kind::Dbl    ? dataframe::TypeId::Float64
        : K == ArgType::Kind::Uint ? dataframe::TypeId::Uint64
                                   : dataframe::TypeId::Int64;
    dstd::Vector<Elem> out(vals.size(), Elem{0});
    for (std::size_t r = 0; r < vals.size(); ++r)
        if (vals[r]) {
            if constexpr (K == ArgType::Kind::Dbl)
                out[r] = arg_double(*vals[r]);
            else if constexpr (K == ArgType::Kind::Uint)
                out[r] = arg_uint(*vals[r]);
            else
                out[r] = std::get<std::int64_t>(*vals[r]);
        }
    const void* data = out.data();
    return dataframe::Series::from_borrowed(tid, data, n, std::move(out),
                                            valid);
}

// The column of `vals` (one per row, null when absent) as `type`.
dataframe::Series typed_arg_column(
    dstd::Span<const FoldEvent::ArgValue* const> vals, ArgType::Kind kind,
    std::size_t present_count,
    const dftracer::utils::dstd::StringIntern& intern) {
    using Kind = ArgType::Kind;
    const auto n = static_cast<std::int64_t>(vals.size());
    dstd::Vector<std::uint8_t> vbits;
    if (present_count != vals.size()) {
        vbits.assign((vals.size() + 7) / 8, 0);
        for (std::size_t r = 0; r < vals.size(); ++r)
            if (vals[r])
                vbits[r >> 3] |= static_cast<std::uint8_t>(1u << (r & 7));
    }
    const std::uint8_t* valid = vbits.empty() ? nullptr : vbits.data();
    dstd::Vector<std::uint8_t> present;
    if (kind == Kind::Json) {
        present.resize(vals.size());
        for (std::size_t r = 0; r < vals.size(); ++r)
            present[r] = vals[r] != nullptr;
    }
    switch (kind) {
        case Kind::Json: {
            auto data = dstd::make_shared<dstd::String>();
            dstd::Vector<std::size_t> ends(vals.size());
            for (std::size_t r = 0; r < vals.size(); ++r) {
                if (vals[r]) {
                    if (const auto* id = std::get_if<std::uint32_t>(vals[r])) {
                        *data += '"';
                        dftracer::utils::json::append_json_escaped(
                            *data, intern.resolve(*id));
                        *data += '"';
                    } else {
                        *data += number_text(*vals[r]);
                    }
                }
                ends[r] = data->size();
            }
            return text_view_column(data, ends, present, true);
        }
        case Kind::Str: {
            dstd::Vector<std::uint32_t> ids(vals.size());
            for (std::size_t r = 0; r < vals.size(); ++r)
                ids[r] = vals[r] ? std::get<std::uint32_t>(*vals[r])
                                 : dftracer::utils::dstd::StringIntern::NO_ID;
            return interned_column(ids, intern);
        }
        case Kind::Dbl:
            return numeric_arg_column<Kind::Dbl>(vals, n, valid);
        case Kind::Uint:
            return numeric_arg_column<Kind::Uint>(vals, n, valid);
        case Kind::Int:
            return numeric_arg_column<Kind::Int>(vals, n, valid);
    }
    return dataframe::Series::nulls(dataframe::TypeId::Int64, n);
}

// The value of the member `id` of the bare `object`: that of the root object
// when the root holds `object` in any form, else the arg's.
const FoldEvent::ArgValue* find_member(const FoldEvent& ev,
                                       std::uint32_t object, std::uint32_t id) {
    const auto* form = find_special(ev, object, FoldEvent::Side::Root);
    if (form && *form == FoldEvent::Special::JsonObject)
        return find_value(ev.top_fields, id);
    if (form || find_value(ev.top_fields, object)) return nullptr;
    return find_field(ev, dftracer::utils::dstd::StringIntern::NO_ID, id);
}

// Build one field's column, typed as ArgType says; a row lacking the key is
// null. The keys are those of find_field: equal for a field that is no arg.
// With `object`, the values are those of find_member.
dataframe::Series arg_column(
    EventRows evs, std::uint32_t full, std::uint32_t bare,
    const dftracer::utils::dstd::StringIntern& intern,
    std::uint32_t object = dftracer::utils::dstd::StringIntern::NO_ID) {
    const bool is_member = object != dftracer::utils::dstd::StringIntern::NO_ID;
    dstd::Vector<const FoldEvent::ArgValue*> vals;
    vals.reserve(evs.size());
    ArgType type;
    for (const auto& ev : evs) {
        const auto* v = is_member ? find_member(ev, object, bare)
                                  : find_field(ev, full, bare);
        if (v) type.see(*v);
        vals.push_back(v);
    }
    std::size_t present = 0;
    for (const auto* p : vals) present += p != nullptr;
    return typed_arg_column(vals, type.kind, present, intern);
}

// Every arg column of the empty select, named "args.<key>" in sorted key order,
// in two passes over the events rather than one pass per column. Each column is
// typed and filled as arg_column would for the arg.
void append_all_arg_columns(EventRows evs,
                            const dftracer::utils::dstd::StringIntern& intern,
                            dataframe::DataFrame& out,
                            dstd::StringView prefix) {
    struct Col {
        std::uint32_t key = 0;
        ArgKinds kinds;
        std::size_t present = 0;
        dstd::Vector<const FoldEvent::ArgValue*> vals;
    };
    dstd::HashMap<std::uint32_t, std::uint32_t> slot;
    dstd::Vector<Col> cols;
    const std::size_t n = evs.size();
    dstd::Vector<dstd::Pair<std::uint32_t, std::uint32_t>> previous;
    for (std::size_t r = 0; r < n; ++r) {
        const auto& args = evs[r].args;
        if (previous.size() < args.size()) previous.resize(args.size());
        for (std::size_t j = 0; j < args.size(); ++j) {
            const auto& [k, v] = args[j];
            std::uint32_t at;
            if (previous[j].second != 0 && previous[j].first == k) {
                at = previous[j].second - 1;
            } else {
                auto [it, inserted] =
                    slot.emplace(k, static_cast<std::uint32_t>(cols.size()));
                if (inserted) {
                    Col& fresh = cols.emplace_back();
                    fresh.key = k;
                    fresh.vals.assign(n, nullptr);
                }
                at = it->second;
                previous[j] = {k, at + 1};
            }
            Col& c = cols[at];
            if (c.vals[r]) continue;
            c.vals[r] = &v;
            ++c.present;
            c.kinds.add(v);
        }
    }
    if (cols.empty()) return;

    dstd::Vector<dstd::Pair<dstd::StringView, std::uint32_t>> order;
    order.reserve(cols.size());
    for (std::uint32_t c = 0; c < cols.size(); ++c)
        order.emplace_back(intern.resolve(cols[c].key), c);
    std::sort(order.begin(), order.end());
    for (const auto& [name, idx] : order) {
        dstd::String column{prefix};
        common::append_column_key(column, name);
        out.names.emplace_back(dstd::StringView{column});
        out.columns.push_back(typed_arg_column(
            cols[idx].vals, cols[idx].kinds.kind(), cols[idx].present, intern));
    }
}

dataframe::Series top_column(EventRows evs, dstd::StringView name,
                             const dftracer::utils::dstd::StringIntern& intern,
                             double time_scale) {
    if (name == "name") return str_id_column(evs, &FoldEvent::name_id, intern);
    if (name == "cat") return str_id_column(evs, &FoldEvent::cat_id, intern);
    if (name == "pid") return u64_column(evs, &FoldEvent::pid);
    if (name == "tid") return u64_column(evs, &FoldEvent::tid);
    if (name == "ts") return u64_column(evs, &FoldEvent::ts, time_scale);
    if (name == "dur") return dur_column(evs, time_scale);
    // ph
    dstd::Vector<std::int64_t> vals;
    vals.reserve(evs.size());
    for (const auto& ev : evs)
        vals.push_back(static_cast<std::int64_t>(ev.phase));
    return dataframe::Series::flat(dataframe::TypeId::Int64, vals.data(),
                                   static_cast<std::int64_t>(vals.size()));
}

dataframe::Series hash_column(
    EventRows evs, dstd::StringView f,
    const dftracer::utils::dstd::StringIntern& intern) {
    return f == "fhash" ? str_id_column(evs, &FoldEvent::fhash_id, intern)
                        : str_id_column(evs, &FoldEvent::hhash_id, intern);
}

// The dfanalyzer I/O category enum value per event, from the event name. Kept
// an Int64 (the enum's integer, matching the engine agg path's i64 form) so
// the group-by collapses and renders it identically to a numeric key.
dataframe::Series iocat_column(
    EventRows evs, const dftracer::utils::dstd::StringIntern& intern) {
    dstd::Vector<std::int64_t> vals;
    vals.reserve(evs.size());
    for (const auto& ev : evs) {
        const dstd::StringView name =
            ev.name_id == dftracer::utils::dstd::StringIntern::NO_ID
                ? dstd::StringView{}
                : intern.resolve(ev.name_id);
        vals.push_back(static_cast<std::int64_t>(
            static_cast<int>(trace::internal::io_category(name))));
    }
    return dataframe::Series::flat(dataframe::TypeId::Int64, vals.data(),
                                   static_cast<std::int64_t>(vals.size()));
}

// The acc_pat group key: the constant "0" String for every event, matching the
// engine agg path (a constant '0'). A single-group, byte-identical key.
dataframe::Series accpat_column(EventRows evs) {
    return dataframe::Series::strings(
        dstd::Vector<dstd::String>(evs.size(), "0"));
}

// `field` of `src` as canonical JSON text; false when absent or null.
bool append_json_key(const PodSource& src, dstd::String& out,
                     dstd::StringView field) {
    if (const auto* sp = src.special(field)) {
        switch (*sp) {
            case FoldEvent::Special::NullValue:
                return false;
            case FoldEvent::Special::FalseValue:
                out += "false";
                return true;
            case FoldEvent::Special::TrueValue:
                out += "true";
                return true;
            case FoldEvent::Special::EmptyArray:
                out += "[]";
                return true;
            case FoldEvent::Special::EmptyObject:
                out += "{}";
                return true;
            case FoldEvent::Special::JsonArray:
            case FoldEvent::Special::JsonObject:
                return src.append_value(out, field);
        }
    }
    if (src.number_typed(field)) return src.append_value(out, field);
    if (!src.has(field)) return false;
    out += '"';
    dftracer::utils::json::append_json_escaped(out, src.value(field));
    out += '"';
    return true;
}

// A group-key string column (see AGG_KEY_ARG_PREFIX): null where the event
// lacks the value or holds JSON null, `{}` or `[]`, so a missing key never
// merges with "". A `json` key column holds canonical JSON text.
dataframe::Series group_key_str_column(
    EventRows evs, const dftracer::utils::dstd::StringIntern& intern,
    dstd::StringView field, bool arg_only, bool json) {
    auto data = dstd::make_shared<dstd::String>();
    dstd::Vector<std::size_t> ends;
    dstd::Vector<std::uint8_t> present;
    ends.reserve(evs.size());
    present.reserve(evs.size());
    for (const auto& ev : evs) {
        PodSource src(ev, intern);
        if (json) {
            const bool has = append_json_key(src, *data, field);
            ends.push_back(data->size());
            present.push_back(has);
            continue;
        }
        const bool has = arg_only ? src.append_arg(*data, field)
                                  : src.append_value(*data, field);
        ends.push_back(data->size());
        present.push_back(has);
    }
    return text_view_column(data, ends, present, json);
}

// A column of the number `read` gives for each event, null where it gives none.
template <class T, class Read>
dataframe::Series nullable_column(EventRows evs, dataframe::TypeId type,
                                  Read read) {
    dstd::Vector<T> vals;
    dstd::Vector<std::uint8_t> present;
    vals.reserve(evs.size());
    present.reserve(evs.size());
    for (const auto& ev : evs) {
        const dstd::Optional<T> num = read(ev);
        vals.push_back(num.value_or(T{}));
        present.push_back(num.has_value());
    }
    auto vbits = validity_of(present);
    return dataframe::Series::flat(type, vals.data(),
                                   static_cast<std::int64_t>(evs.size()),
                                   vbits.empty() ? nullptr : vbits.data());
}

// One auto-discovered numeric arg as a Float64 value column for the agg
// engine's dyn path: the arg's numeric value where the event carries it as a
// number (int64 or double), null otherwise. Matches the engine agg path's
// per-arg FieldStat, fed only by PodSource::for_each_numeric_arg (string args
// contribute nothing). The "size" pseudo-field resolves to the io-cat-derived
// byte size (derived_size_t), falling back to a literal numeric "size" arg, so
// the discovered "size" metric matches fold_numeric_args_t.
dataframe::Series num_arg_column(
    EventRows evs, dstd::StringView name,
    const dftracer::utils::dstd::StringIntern& intern) {
    const bool is_size = name == "size";
    auto& ids = const_cast<dftracer::utils::dstd::StringIntern&>(intern);
    const std::uint32_t id_bare = ids.get_or_insert(name);
    // The name is an arg's, never the root's.
    const std::uint32_t id_full = dstd::StringIntern::NO_ID;
    return nullable_column<double>(
        evs, dataframe::TypeId::Float64, [&](const FoldEvent& ev) {
            dstd::Optional<double> num;
            if (is_size) {
                PodSource src(ev, intern);
                num = derived_size_t(src);
            }
            if (!num) {
                if (const auto* v = find_field(ev, id_full, id_bare)) {
                    if (!std::holds_alternative<std::uint32_t>(*v))
                        num = arg_double(*v);
                }
            }
            return num;
        });
}

// One fold-derived field as a Uint64 value column for the agg engine's value
// path, keeping the U64 domain agg_field_typed_t assigns so a Sum/Min/Max
// matches the engine agg path: "size" is the io-cat-derived byte size
// (derived_size_t), "te" is ts+dur (null when the event has no dur, matching
// number_typed("dur")). ts/dur are read RAW; a non-identity time_scale is
// reapplied on the engine side (SCALED_TE_COL), never baked in here.
dataframe::Series derived_agg_column(
    EventRows evs, dstd::StringView name,
    const dftracer::utils::dstd::StringIntern& intern) {
    const bool is_size = name == "size";
    return nullable_column<std::uint64_t>(
        evs, dataframe::TypeId::Uint64, [&](const FoldEvent& ev) {
            dstd::Optional<std::uint64_t> num;
            if (is_size) {
                PodSource src(ev, intern);
                if (auto s = derived_size_t(src))
                    num = static_cast<std::uint64_t>(*s);
            } else if (ev.has_dur) {
                num = ev.ts + ev.dur;
            }
            return num;
        });
}

// An agg-engine token, built the same way for every record_schema.
bool is_path_token(dstd::StringView sel) {
    dstd::StringView f;
    bool arg_only = false;
    return is_agg_key_field(sel, f, arg_only) || is_num_arg_field(sel, f) ||
           is_derived_agg_field(sel, f);
}

dataframe::Series window_mask_column(EventRows evs, const WindowSel& w) {
    const std::int64_t n = static_cast<std::int64_t>(evs.size());
    dstd::Vector<std::int64_t> ones(evs.size(), 1);
    dstd::Vector<std::uint8_t> present;
    present.reserve(evs.size());
    for (const auto& ev : evs) present.push_back(ev.ts >= w.lo && ev.ts < w.hi);
    auto vbits = validity_of(present);
    return dataframe::Series::flat_i64(ones.data(), n,
                                       vbits.empty() ? nullptr : vbits.data());
}

dataframe::Series clip_column(EventRows evs, const WindowSel& w) {
    const bool is_ts = w.rest == "ts";
    const std::int64_t n = static_cast<std::int64_t>(evs.size());
    dstd::Vector<std::uint64_t> vals;
    dstd::Vector<std::uint8_t> present;
    vals.reserve(evs.size());
    present.reserve(evs.size());
    for (const auto& ev : evs) {
        const std::uint64_t s = std::max(ev.ts, w.lo);
        if (is_ts) {
            vals.push_back(s);
            present.push_back(true);
            continue;
        }
        const std::uint64_t e = std::min(ev.ts + ev.dur, w.hi);
        vals.push_back(ev.has_dur && e > s ? e - s : 0);
        present.push_back(ev.has_dur);
    }
    auto vbits = validity_of(present);
    return dataframe::Series::flat(dataframe::TypeId::Uint64, vals.data(), n,
                                   vbits.empty() ? nullptr : vbits.data());
}

bool any_hash_present(EventRows evs, std::uint32_t FoldEvent::* field) {
    for (const auto& ev : evs)
        if (ev.*field != dftracer::utils::dstd::StringIntern::NO_ID)
            return true;
    return false;
}

}  // namespace

dstd::String window_token(std::uint64_t lo, std::uint64_t hi,
                          dstd::StringView sel) {
    return window_sel(WINDOW_PREFIX, lo, hi, sel);
}

dstd::String clip_token(std::uint64_t lo, std::uint64_t hi,
                        dstd::StringView part) {
    return window_sel(CLIP_PREFIX, lo, hi, part);
}

dstd::String list_token(dstd::StringView spec, dstd::StringView path) {
    dstd::String out(LIST_PREFIX);
    out += spec;
    out += ':';
    out += path;
    return out;
}

dstd::StringView select_source_field(dstd::StringView sel) {
    sel = window_inner(sel);
    if (is_clip_token(sel)) return {};
    dstd::StringView spec;
    dstd::StringView path;
    if (parse_list_sel(sel, spec, path)) return path;
    dstd::StringView f;
    bool arg_only = false;
    if (is_agg_key_field(sel, f, arg_only) || is_num_arg_field(sel, f) ||
        is_derived_agg_field(sel, f))
        return f;
    return sel;
}

dstd::String own_token(dstd::StringView field) {
    dstd::String out(OWN_PREFIX);
    out += field;
    return out;
}

dstd::String member_token(dstd::StringView object, dstd::StringView path) {
    return dstd::fmt<"{}{}:{}">(MEMBER_PREFIX, object.size(), path);
}

bool is_own_token(dstd::StringView sel) {
    return sel.starts_with(OWN_PREFIX) || sel.starts_with(MEMBER_PREFIX);
}

dstd::StringView member_object(dstd::StringView sel) {
    std::size_t size = 0;
    if (!sel.starts_with(MEMBER_PREFIX)) return {};
    for (const char c : sel.substr(MEMBER_PREFIX.size())) {
        if (c == ':') break;
        size = size * 10 + static_cast<std::size_t>(c - '0');
    }
    return window_inner(sel).substr(0, size);
}

dstd::StringView window_inner(dstd::StringView sel) {
    if (sel.starts_with(OWN_PREFIX)) return sel.substr(OWN_PREFIX.size());
    if (sel.starts_with(MEMBER_PREFIX))
        return sel.substr(sel.find(':', MEMBER_PREFIX.size()) + 1);
    WindowSel w;
    return parse_window_sel(sel, WINDOW_PREFIX, w) ? w.rest : sel;
}

bool is_clip_token(dstd::StringView sel) {
    return sel.starts_with(CLIP_PREFIX);
}

dstd::Vector<dstd::String> row_fold_extra_captures(
    dstd::Span<const dstd::String> select) {
    auto is_pod_scalar = [](dstd::StringView f) {
        return f == "name" || f == "cat" || f == "pid" || f == "tid" ||
               f == "ts" || f == "dur";
    };
    dstd::Vector<dstd::String> out;
    auto add = [&](dstd::StringView f) {
        if (f.empty() || is_pod_scalar(f)) return;
        for (const auto& e : out)
            if (e == f) return;
        out.emplace_back(f);
    };
    for (const dstd::String& token : select) {
        // The whole object of a member, so an event says that it holds it.
        const dstd::StringView object = member_object(token);
        const dstd::StringView sel =
            object.empty() ? window_inner(token) : object;
        if (is_clip_token(sel)) continue;
        dstd::StringView f = sel;
        dstd::StringView list_spec;
        if (parse_list_sel(sel, list_spec, f)) {
            add(f);
            continue;
        }
        dstd::StringView uf;
        bool ao = false;
        if (is_agg_key_field(sel, uf, ao)) f = uf;
        // A numeric-arg value column captures its underlying arg; "size" is
        // derived from other args (ret/size_sum/image_size, already captured by
        // needs_args), so it is computed, not captured raw.
        dstd::StringView nf;
        if (is_num_arg_field(sel, nf)) {
            if (nf == "size") continue;
            f = nf;
        }
        // size (from ret/size_sum/image_size, captured by needs_args) and te
        // (from ts/dur scalars) are derived, not captured raw.
        dstd::StringView df_name;
        if (is_derived_agg_field(sel, df_name)) continue;
        // io_cat and acc_pat are computed, not captured raw.
        if (is_iocat_field(f) || is_accpat_field(f)) continue;
        add(f);
    }
    return out;
}

bool row_select_is_arg_free(dstd::Span<const dstd::String> select) {
    if (select.empty()) return false;
    for (const dstd::String& token : select) {
        const dstd::StringView f = window_inner(token);
        if (!is_top_level(f) && !is_hash_field(f) && !is_iocat_field(f) &&
            !is_accpat_field(f))
            return false;
    }
    return true;
}

bool query_field_is_arg_free(dstd::StringView f) {
    return is_top_level(f) || is_hash_field(f);
}

dstd::String arg_column_name(dstd::StringView key) {
    dstd::String out{dftracer::utils::common::ARGS_PREFIX};
    common::append_column_key(out, key);
    return out;
}

dstd::String column_name_of(dstd::StringView key) {
    dstd::String out;
    common::append_column_key(out, key);
    return out;
}

dstd::String arg_key_of(dstd::StringView name) { return flat_key(name); }

dstd::String column_key(dstd::StringView name) {
    return common::decode_column_key(name, false);
}

dstd::String canonical_row_column_name(dstd::StringView sel, bool by_path) {
    if (sel.starts_with(WINDOW_PREFIX) || is_clip_token(sel))
        return dstd::String(sel);
    dstd::StringView spec;
    dstd::StringView path;
    if (is_own_token(sel))
        return parse_list_sel(window_inner(sel), spec, path)
                   ? own_token(path)
                   : dstd::String(sel);
    if (parse_list_sel(sel, spec, path))
        return canonical_row_column_name(path, by_path);
    if (by_path && !is_path_token(sel)) return dstd::String(sel);
    dstd::StringView f;
    bool arg_only = false;
    dstd::StringView num_name;
    dstd::StringView deriv_name;
    if (is_agg_key_field(sel, f, arg_only)) return dstd::String(sel);
    if (is_num_arg_field(sel, num_name)) return dstd::String(sel);
    if (is_derived_agg_field(sel, deriv_name)) return dstd::String(deriv_name);
    if (is_top_level(sel)) return dstd::String(sel);
    if (is_iocat_field(sel)) return dstd::String(sel);
    if (is_accpat_field(sel)) return dstd::String(sel);
    const dstd::StringView key = common::strip_args_prefix(sel);
    if (is_hash_field(key)) return dstd::String(key);
    dstd::String name(dftracer::utils::common::ARGS_PREFIX);
    name.append(key);
    return name;
}

dataframe::TypeId row_column_type(dstd::StringView sel, bool by_path) {
    WindowSel w;
    if (parse_window_sel(sel, WINDOW_PREFIX, w))
        return w.rest.empty() ? dataframe::TypeId::Int64
                              : row_column_type(w.rest, by_path);
    if (parse_window_sel(sel, CLIP_PREFIX, w)) return dataframe::TypeId::Uint64;
    dstd::StringView spec;
    dstd::StringView path;
    if (parse_list_sel(sel, spec, path)) return dataframe::TypeId::List;
    if (by_path && !is_path_token(sel)) return dataframe::TypeId::Unknown;
    dstd::StringView f;
    bool arg_only = false;
    dstd::StringView num_name;
    dstd::StringView deriv_name;
    if (is_agg_key_field(sel, f, arg_only)) return dataframe::TypeId::String;
    if (is_num_arg_field(sel, num_name)) return dataframe::TypeId::Float64;
    if (is_derived_agg_field(sel, deriv_name)) return dataframe::TypeId::Uint64;
    if (is_top_level(sel)) {
        if (sel == "name" || sel == "cat") return dataframe::TypeId::String;
        if (sel == "ph") return dataframe::TypeId::Int64;
        return dataframe::TypeId::Uint64;  // pid, tid, ts, dur
    }
    if (is_iocat_field(sel)) return dataframe::TypeId::Int64;
    if (is_accpat_field(sel)) return dataframe::TypeId::String;
    const dstd::StringView key = common::strip_args_prefix(sel);
    if (is_hash_field(key)) return dataframe::TypeId::String;
    return dataframe::TypeId::Unknown;  // a flattened arg: type is
                                        // data-dependent
}

namespace {

dataframe::Series select_column(
    EventRows evs, const dftracer::utils::dstd::StringIntern& intern,
    dstd::StringView sel, double time_scale, bool by_path) {
    WindowSel win;
    if (parse_window_sel(sel, WINDOW_PREFIX, win)) {
        dataframe::Series mask = window_mask_column(evs, win);
        if (win.rest.empty()) return mask;
        dataframe::Series col = select_column(
            evs, intern, dstd::String(win.rest), time_scale, by_path);
        return col.where(mask.valid_mask(),
                         dataframe::Series::nulls(col.type(), col.length()));
    }
    if (parse_window_sel(sel, CLIP_PREFIX, win)) return clip_column(evs, win);
    if (const dstd::StringView object = member_object(sel); !object.empty()) {
        auto& mut = const_cast<dftracer::utils::dstd::StringIntern&>(intern);
        const std::uint32_t id = mut.get_or_insert(flat_key(window_inner(sel)));
        return arg_column(evs, id, id, intern,
                          mut.get_or_insert(flat_key(object)));
    }
    if (is_own_token(sel)) sel = window_inner(sel);
    dstd::StringView list_spec;
    dstd::StringView list_path;
    if (parse_list_sel(sel, list_spec, list_path))
        return list_column(evs, intern, list_spec, list_path);
    if (by_path && !is_path_token(sel)) {
        auto& mut = const_cast<dftracer::utils::dstd::StringIntern&>(intern);
        const std::uint32_t id = mut.get_or_insert(flat_key(sel));
        return arg_column(evs, id, id, intern);
    }
    dstd::StringView agg_key_f;
    bool agg_key_arg_only = false;
    dstd::StringView num_arg_name;
    dstd::StringView deriv_name;
    if (is_agg_key_field(sel, agg_key_f, agg_key_arg_only)) {
        // An arg key is the raw key; a field key is a column name, and events
        // hold the flattened key it spells. A json key is a column name too:
        // by-path plans turn an Arg key into a Field key.
        dstd::String flat;
        const dstd::StringView key =
            agg_key_arg_only ? agg_key_f
                             : common::flat_key_view(agg_key_f, flat);
        return group_key_str_column(evs, intern, key, agg_key_arg_only,
                                    sel.starts_with(AGG_KEY_JSON_PREFIX));
    } else if (is_num_arg_field(sel, num_arg_name)) {
        return num_arg_column(evs, num_arg_name, intern);
    } else if (is_derived_agg_field(sel, deriv_name)) {
        return derived_agg_column(evs, deriv_name, intern);
    } else if (is_top_level(sel)) {
        return top_column(evs, sel, intern, time_scale);
    } else if (is_iocat_field(sel)) {
        return iocat_column(evs, intern);
    } else if (is_accpat_field(sel)) {
        return accpat_column(evs);
    } else if (const dstd::StringView key = common::strip_args_prefix(sel);
               is_hash_field(key)) {
        return hash_column(evs, key, intern);
    } else {
        auto& mut = const_cast<dftracer::utils::dstd::StringIntern&>(intern);
        const dstd::String full = flat_key(sel);
        const std::uint32_t id_full = mut.get_or_insert(full);
        const std::uint32_t id_bare =
            mut.get_or_insert(common::strip_args_prefix(full));
        return arg_column(evs, id_full, id_bare, intern);
    }
}

}  // namespace

RowKeySource row_key_source(dstd::StringView sel, bool by_path) {
    using Kind = RowKeySource::Kind;
    RowKeySource out;
    WindowSel win;
    dstd::StringView list_spec;
    dstd::StringView list_path;
    if (parse_window_sel(sel, WINDOW_PREFIX, win) ||
        parse_window_sel(sel, CLIP_PREFIX, win) ||
        parse_list_sel(sel, list_spec, list_path) || is_own_token(sel))
        return out;
    if (by_path && !is_path_token(sel)) {
        out.kind = Kind::Arg;
        out.arg_full = out.arg_bare = flat_key(sel);
        return out;
    }
    dstd::StringView f;
    bool arg_only = false;
    if (is_agg_key_field(sel, f, arg_only) || is_num_arg_field(sel, f) ||
        is_derived_agg_field(sel, f) || is_iocat_field(sel) ||
        is_accpat_field(sel))
        return out;
    const dstd::StringView key = common::strip_args_prefix(sel);
    const dstd::StringView field = is_top_level(sel) ? sel : key;
    if (is_top_level(sel) || is_hash_field(key)) {
        struct Named {
            dstd::StringView name;
            Kind kind;
        };
        static constexpr Named NAMED[] = {
            {"name", Kind::Name},   {"cat", Kind::Cat}, {"fhash", Kind::Fhash},
            {"hhash", Kind::Hhash}, {"pid", Kind::Pid}, {"tid", Kind::Tid},
            {"ts", Kind::Ts},       {"dur", Kind::Dur}};
        out.kind = Kind::Ph;
        for (const Named& n : NAMED)
            if (field == n.name) out.kind = n.kind;
        return out;
    }
    out.kind = Kind::Arg;
    out.arg_full = flat_key(sel);
    out.arg_bare = common::strip_args_prefix(out.arg_full);
    return out;
}

dataframe::DataFrame build_row_frame(
    EventRows evs, const dftracer::utils::dstd::StringIntern& intern,
    dstd::Span<const dstd::String> select, double time_scale, bool by_path) {
    dataframe::DataFrame out;
    const dftracer::utils::dstd::StringIntern* intern_ = &intern;
    const dstd::Span<const dstd::String> select_ = select;

    if (select_.empty() && by_path) {
        append_all_arg_columns(evs, *intern_, out, {});
    } else if (select_.empty()) {
        // Every column: fixed top-level order, then the sorted union of arg
        // keys, so the schema is deterministic across runs.
        for (const char* c : {"name", "cat", "pid", "tid", "ts", "dur", "ph"}) {
            out.names.emplace_back(c);
            out.columns.push_back(top_column(evs, c, *intern_, time_scale));
        }
        // fhash/hhash live in dedicated fields, not `ev.args`; emit them when
        // any event carries one so they are readable per-event, not just as
        // group_by keys.
        if (any_hash_present(evs, &FoldEvent::fhash_id)) {
            out.names.emplace_back("fhash");
            out.columns.push_back(hash_column(evs, "fhash", *intern_));
        }
        if (any_hash_present(evs, &FoldEvent::hhash_id)) {
            out.names.emplace_back("hhash");
            out.columns.push_back(hash_column(evs, "hhash", *intern_));
        }
        append_all_arg_columns(evs, *intern_, out,
                               dftracer::utils::common::ARGS_PREFIX);
    } else {
        for (const dstd::String& sel : select_) {
            out.names.push_back(
                dstd::SharedString{canonical_row_column_name(sel, by_path)});
            out.columns.push_back(
                select_column(evs, *intern_, sel, time_scale, by_path));
        }
    }

    return out;
}

dstd::Vector<dstd::Pair<dstd::String, dataframe::Series>>
build_dyn_numeric_columns(EventRows evs,
                          const dftracer::utils::dstd::StringIntern& intern,
                          dstd::Span<const dstd::String> select) {
    // A windowed select holds only the events that start in the window.
    dstd::Optional<WindowSel> win;
    for (const dstd::String& sel : select) {
        WindowSel w;
        if (parse_window_sel(sel, WINDOW_PREFIX, w) ||
            parse_window_sel(sel, CLIP_PREFIX, w)) {
            win = w;
            break;
        }
    }
    dstd::Optional<dataframe::Series> keep;
    if (win) keep = window_mask_column(evs, *win).valid_mask();
    // Discover the numeric-arg names present in this batch, matching
    // fold_numeric_args_t: the io-cat-derived "size" plus every non-reserved,
    // non-preagg numeric arg. Sorted (dstd::Set) is not required (the agg
    // finalize sorts the name union), but keeps a deterministic layout.
    dstd::Set<dstd::String> names;
    for (const FoldEvent& ev : evs) {
        if (win && !(ev.ts >= win->lo && ev.ts < win->hi)) continue;
        PodSource src(ev, intern);
        if (derived_size_t(src)) names.insert("size");
        src.for_each_numeric_arg([&](dstd::StringView key, double) {
            if (trace::index::schemas::dft::agg::is_reserved_arg(key) ||
                trace::index::schemas::dft::agg::is_preagg_suffix(key))
                return;
            names.insert(dstd::String(key));
        });
    }
    dstd::Vector<dstd::Pair<dstd::String, dataframe::Series>> out;
    out.reserve(names.size());
    for (const dstd::String& name : names) {
        dataframe::Series col = num_arg_column(evs, name, intern);
        if (keep)
            col = col.where(*keep,
                            dataframe::Series::nulls(col.type(), col.length()));
        auto& entry = out.emplace_back(AGG_NUM_ARG_PREFIX, std::move(col));
        entry.first.append(name);
    }
    return out;
}

dataframe::DataFrame NativeRowFold::build() {
    dataframe::DataFrame out =
        build_row_frame(dstd::Span<const FoldEvent>(events_), *intern_, select_,
                        time_scale_, by_path_);
    events_.clear();
    return out;
}

}  // namespace dftracer::utils::trace::views::detail
