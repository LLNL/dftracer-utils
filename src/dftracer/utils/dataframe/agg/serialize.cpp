// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/internal/decimal_arith.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <limits>
#include <utility>

namespace dftracer::utils::dataframe {

namespace {

// Set in a FieldStat's domain byte when a nonzero ecarry follows it.
constexpr std::uint8_t HAS_ECARRY = 0x80;
// Set when the float sum is wide: its scaled part is the bits of esum.
constexpr std::uint8_t HAS_WIDE = 0x40;
// Set when some values of the stat are known only by their totals.
constexpr std::uint8_t NO_SPREAD = 0x20;

template <class T>
void put(dstd::String& s, T v) {
    s.append(reinterpret_cast<const char*>(&v), sizeof(T));
}
// A FieldStat is written field by field, never as a raw copy, which would write
// the padding after `domain`. Its twelve 8-byte fields are the words below, in
// a fixed order; `domain` and a nonzero `ecarry` are written as a head byte.
constexpr std::size_t STAT_WORDS = 12;

std::uint64_t double_word(double d) {
    std::uint64_t u;
    std::memcpy(&u, &d, sizeof u);
    return u;
}
double word_double(std::uint64_t u) {
    double d;
    std::memcpy(&d, &u, sizeof d);
    return d;
}

void stat_words(const FieldStat& f, std::uint64_t (&w)[STAT_WORDS]) {
    w[0] = f.n;
    w[1] = double_word(f.sum);
    w[2] = double_word(f.min);
    w[3] = double_word(f.max);
    w[4] = static_cast<std::uint64_t>(f.esum);
    w[5] = static_cast<std::uint64_t>(f.emin);
    w[6] = static_cast<std::uint64_t>(f.emax);
    w[7] = double_word(f.shift);
    w[8] = double_word(f.cmean);
    w[9] = double_word(f.cm2);
    w[10] = double_word(f.cm3);
    w[11] = double_word(f.cm4);
}

void stat_from_words(const std::uint64_t (&w)[STAT_WORDS], FieldStat& f) {
    f.n = w[0];
    f.sum = word_double(w[1]);
    f.min = word_double(w[2]);
    f.max = word_double(w[3]);
    f.esum = static_cast<std::int64_t>(w[4]);
    f.emin = static_cast<std::int64_t>(w[5]);
    f.emax = static_cast<std::int64_t>(w[6]);
    f.shift = word_double(w[7]);
    f.cmean = word_double(w[8]);
    f.cm2 = word_double(w[9]);
    f.cm3 = word_double(w[10]);
    f.cm4 = word_double(w[11]);
}

void put_head(dstd::String& s, const FieldStat& f) {
    put(s, static_cast<std::uint8_t>(static_cast<std::uint8_t>(f.domain) |
                                     (f.ecarry ? HAS_ECARRY : 0) |
                                     (f.wide ? HAS_WIDE : 0) |
                                     (f.no_spread ? NO_SPREAD : 0)));
    if (f.ecarry) put(s, f.ecarry);
}

// The layout of a stored blob: the first four words, the head, the other eight.
void put_full(dstd::String& s, const FieldStat& f) {
    std::uint64_t w[STAT_WORDS];
    stat_words(f, w);
    for (std::size_t i = 0; i < 4; ++i) put(s, w[i]);
    put_head(s, f);
    for (std::size_t i = 4; i < STAT_WORDS; ++i) put(s, w[i]);
}

// The head, a 16-bit mask of the nonzero words and only those words: most
// states leave the higher moments at zero.
void put_compact(dstd::String& s, const FieldStat& f) {
    put_head(s, f);
    std::uint64_t w[STAT_WORDS];
    stat_words(f, w);
    std::uint16_t mask = 0;
    for (std::size_t i = 0; i < STAT_WORDS; ++i)
        if (w[i]) mask = static_cast<std::uint16_t>(mask | (1u << i));
    put(s, mask);
    for (std::size_t i = 0; i < STAT_WORDS; ++i)
        if (w[i]) put(s, w[i]);
}

void put_stat(dstd::String& s, const FieldStat& f, bool compact) {
    if (compact)
        put_compact(s, f);
    else
        put_full(s, f);
}
void put_bytes(dstd::String& s, dstd::StringView b) {
    put(s, static_cast<std::uint64_t>(b.size()));
    s.append(b);
}
void put_flag(dstd::String& s, bool b) {
    put(s, static_cast<std::uint8_t>(b ? 1 : 0));
}
// Every element as `W`.
template <class W, class V>
void put_all(dstd::String& s, const V& v) {
    for (const auto& x : v) put(s, static_cast<W>(x));
}
template <class V>
void put_all_bytes(dstd::String& s, const V& v) {
    for (const auto& x : v) put_bytes(s, x);
}
// The first `n` elements as `W`, `fallback` past the end of `v`.
template <class W, class V, class D>
void put_padded(dstd::String& s, std::size_t n, const V& v, D fallback) {
    for (std::size_t k = 0; k < n; ++k)
        put(s, static_cast<W>(k < v.size() ? v[k] : fallback));
}
template <class Sketch>
void put_sketches(dstd::String& s, dstd::Span<const Sketch> sketches) {
    dstd::Vector<std::uint8_t> blob;
    for (const Sketch& sk : sketches) {
        sk.serialize_into(blob);
        put(s, static_cast<std::uint32_t>(blob.size()));
        s.append(reinterpret_cast<const char*>(blob.data()), blob.size());
    }
}
void put_dyn_names(dstd::String& s, const AggState& st) {
    put(s, static_cast<std::uint32_t>(st.dyn_names.size()));
    for (std::size_t i = 0; i < st.dyn_names.size(); ++i) {
        put_bytes(s, st.dyn_name(static_cast<std::uint32_t>(i)));
        put(s, static_cast<std::uint8_t>(st.dyn_domain[i]));
    }
}
// A bounded reader: a blob from another process is untrusted bytes, so every
// read checks the end and every count is checked against the bytes left
// (each counted element costs at least one byte to read) before a container
// is sized by it. A short or corrupt blob sets `bad`, reads as zeros from then
// on, and agg_deserialize returns an InvalidArgument error.
struct Reader {
    const char* p;
    const char* end;
    bool bad = false;
    std::size_t left() const { return static_cast<std::size_t>(end - p); }
    void fail() {
        bad = true;
        p = end;
    }
    bool count(std::uint64_t n) {
        if (n <= left()) return true;
        fail();
        return false;
    }
    template <class T>
    T get() {
        if (left() < sizeof(T)) {
            fail();
            return T{};
        }
        T v;
        std::memcpy(&v, p, sizeof(T));
        p += sizeof(T);
        return v;
    }
    void get_head(FieldStat& f) {
        const std::uint8_t b = get<std::uint8_t>();
        const std::uint8_t d =
            b & static_cast<std::uint8_t>(~(HAS_ECARRY | HAS_WIDE | NO_SPREAD));
        if (d > static_cast<std::uint8_t>(FieldStatDomain::F64)) fail();
        f.domain = static_cast<FieldStatDomain>(d);
        f.wide = (b & HAS_WIDE) != 0;
        f.no_spread = (b & NO_SPREAD) != 0;
        if (b & HAS_ECARRY) f.ecarry = get<std::int64_t>();
    }
    FieldStat get_stat(bool compact) {
        FieldStat f;
        std::uint64_t w[STAT_WORDS] = {};
        if (compact) {
            get_head(f);
            const std::uint16_t mask = get<std::uint16_t>();
            if (mask >> STAT_WORDS) fail();
            for (std::size_t i = 0; i < STAT_WORDS; ++i)
                if (mask & (1u << i)) w[i] = get<std::uint64_t>();
        } else {
            for (std::size_t i = 0; i < 4; ++i) w[i] = get<std::uint64_t>();
            get_head(f);
            for (std::size_t i = 4; i < STAT_WORDS; ++i)
                w[i] = get<std::uint64_t>();
        }
        stat_from_words(w, f);
        return f;
    }
    bool flag() { return get<std::uint8_t>() != 0; }
    // Reads `n` length-prefixed sketches into `out`; false on a corrupt blob.
    template <class Sketch, class V>
    bool get_sketches(V& out, std::size_t n) {
        if (!count(n)) return false;
        out.reserve(n);
        for (std::size_t i = 0; i < n; ++i) {
            const std::uint32_t blen = get<std::uint32_t>();
            if (!count(blen)) return false;
            out.push_back(Sketch::deserialize(
                reinterpret_cast<const std::uint8_t*>(p), blen));
            p += blen;
        }
        return true;
    }
    // Counts `n` against the bytes left, then sizes `v` to it.
    template <class V>
    bool resized(V& v, std::size_t n) {
        if (!count(n)) return false;
        v.resize(n);
        return true;
    }
    // As resized, for each of `vs` in turn.
    template <class... Vs>
    bool all_resized(std::size_t n, Vs&... vs) {
        return (resized(vs, n) && ...);
    }
    // Reads every element of `v` as a `W`.
    template <class W, class V>
    void get_all(V& v) {
        for (auto& x : v) x = static_cast<typename V::value_type>(get<W>());
    }
    template <class V>
    void get_all_bytes(V& v) {
        for (auto& x : v) x = get_bytes();
    }
    dstd::String get_bytes() {
        std::uint64_t n = get<std::uint64_t>();
        if (!count(n)) return {};
        dstd::String r(p, n);
        p += n;
        return r;
    }
    void skip(std::uint64_t n) {
        if (!count(n)) return;
        p += n;
    }
    bool count_cells(std::uint64_t n) {
        if (n <= left() / MIN_DYN_CELL_BYTES) return true;
        fail();
        return false;
    }
    // A fixed tag of the dyn section's layout. A blob of an older layout fails
    // here instead of being misread.
    bool expect(const char (&tag)[4]) {
        if (left() < sizeof(tag) || std::memcmp(p, tag, sizeof(tag)) != 0) {
            fail();
            return false;
        }
        p += sizeof(tag);
        return true;
    }
};

dstd::Unexpected<dstd::Error> corrupt_blob() {
    return common::make_error(
        common::ErrorCode::InvalidArgument,
        "agg_deserialize: the blob is truncated or corrupt");
}

}  // namespace

// A compact blob starts with this, so a reader of the other format fails on it
// instead of misreading the bytes. A full blob starts with a small spec count.
constexpr char COMPACT_MAGIC[4] = {'D', 'F', 'T', 'C'};
// A quantile spec's form shares the interpolation word above bit 8, so a
// blob written before the form existed reads as PandasGroup, its old meaning.
constexpr int QUANTILE_FORM_SHIFT = 8;

// The dyn section's tag, after the specs. A blob of an older layout fails here
// instead of being misread.
constexpr char DYN_FULL_MAGIC[4] = {'D', 'F', 'T', 'F'};
constexpr char DYN_LIGHT_MAGIC[4] = {'D', 'F', 'T', 'E'};

dstd::String agg_serialize(const AggState& st, bool compact) {
    dstd::String s;
    if (compact) {
        // A spill asks room for a blob of its state's size, and a blob that
        // doubles past one long value would take far more.
        s.reserve(agg_approx_bytes(st));
        s.append(COMPACT_MAGIC, sizeof(COMPACT_MAGIC));
    }
    put(s, static_cast<std::uint32_t>(st.specs.size()));
    put(s, static_cast<std::uint32_t>(st.nkeys));
    put_all<std::uint8_t>(s, st.key_is_bytes);
    put_padded<std::uint8_t>(s, st.nkeys, st.key_domain, FieldStatDomain::I64);
    put_padded<std::uint8_t>(s, st.nkeys, st.key_type, TypeId::Int64);
    put_padded<std::uint8_t>(s, st.nkeys, st.key_json, 0);
    put_padded<std::int32_t>(s, st.nkeys, st.key_time_unit, TimeUnit::Micro);
    for (std::size_t k = 0; k < st.nkeys; ++k)
        put_bytes(s, k < st.key_timezone.size() ? st.key_timezone[k]
                                                : dstd::String());
    put_padded<std::int32_t>(s, st.nkeys, st.key_byte_width, 0);
    put_padded<std::int32_t>(s, st.nkeys, st.key_decimal_precision, 0);
    put_padded<std::int32_t>(s, st.nkeys, st.key_decimal_scale, 0);
    for (const AggSpec& sp : st.specs) {
        put(s, static_cast<std::int32_t>(sp.op));
        put(s, sp.value_col);
        put_bytes(s, sp.out);
        put(s, sp.param);
        put(s, sp.by_col);
        if (sp.op == AggOp::Quantile)
            put(s, static_cast<std::int32_t>(sp.interp) |
                       (static_cast<std::int32_t>(sp.form)
                        << QUANTILE_FORM_SHIFT));
        if (sp.op != AggOp::Udaf) continue;
        put_bytes(s, sp.fn);
        put(s, static_cast<std::uint32_t>(sp.args.size()));
        for (const std::int32_t a : sp.args) put(s, a);
    }
    put(s, static_cast<std::uint32_t>(st.nf));
    put_all<std::uint8_t>(s, st.field_domain);
    for (std::size_t fj = 0; fj < st.nf; ++fj) {
        put(s, static_cast<std::uint8_t>(fj < st.field_type.size()
                                             ? st.field_type[fj]
                                             : TypeId::Unknown));
        put(s, static_cast<std::int32_t>(fj < st.field_time_unit.size()
                                             ? st.field_time_unit[fj]
                                             : TimeUnit::Micro));
        put_bytes(s, fj < st.field_timezone.size() ? st.field_timezone[fj]
                                                   : dstd::String());
    }
    put_flag(s, st.has_fl);
    if (st.has_fl) put_padded<std::uint8_t>(s, st.nf, st.field_is_str, 0);
    put_padded<std::uint8_t>(s, st.nf, st.field_json, 0);
    // The specs fix how many value columns have a form, often none.
    put_all<std::uint8_t>(s, st.raw_form);
    const std::int64_t ng = st.ngroups();
    put(s, ng);
    for (std::size_t k = 0; k < st.nkeys; ++k) {
        if (st.key_is_bytes[k])
            for (const dstd::String& v : st.skey_cols[k]) put_bytes(s, v);
        else
            for (std::int64_t v : st.ikey_cols[k]) put(s, v);
        for (std::uint8_t v : st.nkey_cols[k]) put(s, v);
    }
    put_all<std::uint64_t>(s, st.counts);
    // The stats as settle_light would leave them, read in place: a serialize
    // leaves its input as it was.
    const std::size_t nstats =
        st.light_on ? static_cast<std::size_t>(ng) * st.nf : st.fstats.size();
    for (std::size_t i = 0; i < nstats; ++i)
        put_stat(s, st.field_stat(i), compact);
    if (st.has_fl) {
        put_all<std::uint64_t>(s, st.fl_first);
        put_all<std::uint64_t>(s, st.fl_last);
        put_all<std::int64_t>(s, st.fl_first_idx);
        put_all<std::int64_t>(s, st.fl_last_idx);
        put_all_bytes(s, st.fl_first_s);
        put_all_bytes(s, st.fl_last_s);
    }
    if (st.has_sketch) put_sketches<DDSketch>(s, st.sketches);
    if (st.has_msk) put_sketches<MergeSketch>(s, st.msk);
    put_flag(s, st.has_arg);
    if (st.has_arg) {
        put_all<double>(s, st.arg_by);
        put_all<std::uint8_t>(s, st.arg_has);
        put_all<std::int64_t>(s, st.arg_row);
        put_all_bytes(s, st.arg_repr);
    }
    put_flag(s, st.has_set);
    if (st.has_set) {
        for (std::size_t slot = 0; slot < st.n_set; ++slot) {
            const DataType& et = st.set_elem_type[slot];
            put(s, static_cast<std::uint8_t>(et.id));
            put(s, static_cast<std::int32_t>(et.time_unit()));
            put_bytes(s, et.timezone());
            put(s, et.decimal_precision());
            put(s, et.decimal_scale());
        }
        for (const AggState::StringSet& gset : st.sets) {
            put(s, static_cast<std::uint32_t>(gset.size()));
            dstd::Vector<dstd::StringView> sorted(gset.begin(), gset.end());
            std::sort(sorted.begin(), sorted.end());
            for (const dstd::StringView v : sorted) put_bytes(s, v);
        }
    }
    put_flag(s, st.has_occ);
    if (st.has_occ) {
        const std::size_t sz = static_cast<std::size_t>(ng) * st.n_occ;
        for (std::size_t i = 0; i < sz; ++i) put(s, st.occ_total[i]);
        for (std::size_t i = 0; i < sz; ++i) put(s, st.occ_ts[i]);
        for (std::size_t i = 0; i < sz; ++i) put(s, st.occ_te[i]);
        for (std::size_t i = 0; i < sz; ++i) {
            put(s, static_cast<std::uint64_t>(st.occ_deltas[i].size()));
            for (const auto& [t, dlt] : st.occ_deltas[i]) {
                put(s, t);
                put(s, dlt);
            }
        }
    }
    put_flag(s, st.has_dyn);
    if (st.has_dyn) {
        put(s, static_cast<std::uint32_t>(st.dyn_specs.size()));
        for (const AggDynSpec& d : st.dyn_specs) {
            put(s, static_cast<std::int32_t>(d.op));
            put(s, d.param);
            put_bytes(s, d.out_prefix);
        }
        put_flag(s, st.dyn_has_sketch);
        // Tag, name table once (name and domain), then each group's cells by
        // id.
        if (st.dyn_light_on) {
            s.append(DYN_LIGHT_MAGIC, sizeof(DYN_LIGHT_MAGIC));
            put_dyn_names(s, st);
            // The record the words are read with, so a reader whose mask rules
            // differ from the writer's fails here.
            put(s, st.dyn_light_mask);
            put(s, static_cast<std::uint8_t>(st.dyn_light_stride));
            for (std::int64_t g = 0; g < ng; ++g) {
                const DynLightCells& cells =
                    st.dyn_light[static_cast<std::size_t>(g)];
                put(s, static_cast<std::uint64_t>(cells.words.size()));
                for (std::uint64_t w : cells.words) put(s, w);
                put(s, static_cast<std::uint64_t>(cells.carry.size()));
                for (const auto& [id, wrap] : cells.carry) {
                    put(s, id);
                    put(s, wrap);
                }
            }
        } else {
            s.append(DYN_FULL_MAGIC, sizeof(DYN_FULL_MAGIC));
            put_dyn_names(s, st);
            for (std::int64_t g = 0; g < ng; ++g) {
                const dstd::Vector<DynCell>& cells =
                    st.dyn_fs[static_cast<std::size_t>(g)];
                put(s, static_cast<std::uint64_t>(cells.size()));
                for (const DynCell& c : cells) {
                    put(s, c.id);
                    put_stat(s, c.stat, compact);
                }
            }
        }
        if (st.dyn_has_sketch) {
            dstd::Vector<std::uint8_t> blob;
            for (std::int64_t g = 0; g < ng; ++g) {
                const dstd::Vector<DynSketchCell>& cells =
                    st.dyn_sketch[static_cast<std::size_t>(g)];
                put(s, static_cast<std::uint64_t>(cells.size()));
                for (const DynSketchCell& c : cells) {
                    put(s, c.id);
                    c.sketch.serialize_into(blob);
                    put(s, static_cast<std::uint32_t>(blob.size()));
                    s.append(reinterpret_cast<const char*>(blob.data()),
                             blob.size());
                }
            }
        }
    }
    // Which specs have a position slot follows from the specs, so a state
    // without one keeps its bytes.
    if (st.has_apos) {
        put_all<std::uint64_t>(s, st.apos_bits);
        put_all<std::int64_t>(s, st.apos_rank);
        put_all<std::uint8_t>(s, st.apos_dom);
    }
    // As the position slots, the bitwise slots follow from the specs.
    if (st.has_bw) {
        put_all<std::uint8_t>(s, st.bw_type);
        put_all<std::uint8_t>(s, st.bw_sign);
        put_all<std::uint64_t>(s, st.bw_acc);
        put_all<std::uint8_t>(s, st.bw_seen);
    }
    put_flag(s, st.has_bitor);
    if (st.has_bitor) put_all<std::uint64_t>(s, st.bitor_acc);
    put_flag(s, st.has_prod);
    if (st.has_prod) put_all<double>(s, st.prod_acc);
    put_flag(s, st.has_qv);
    if (st.has_qv)
        for (const dstd::Vector<double>& values : st.qv) {
            put(s, static_cast<std::uint64_t>(values.size()));
            for (double v : values) put(s, v);
        }
    put_flag(s, st.has_kmv);
    if (st.has_kmv) {
        for (const KmvMap& m : st.kmv) {
            put(s, static_cast<std::uint32_t>(m.size()));
            for (const auto& [h, v] : m) {
                put(s, h);
                put_bytes(s, v);
            }
        }
    }
    put_flag(s, st.has_lst);
    if (st.has_lst) {
        for (const ListItems& items : st.lst) {
            put(s, static_cast<std::uint32_t>(items.size()));
            for (const auto& [by, repr] : items) {
                put(s, by);
                put_bytes(s, repr);
            }
        }
    }
    put_flag(s, st.has_ss);
    if (st.has_ss) {
        for (const SpaceSavingMap& m : st.ss_counters) {
            put(s, static_cast<std::uint32_t>(m.size()));
            for (const auto& [v, c] : m) {
                put_bytes(s, v);
                put(s, c);
            }
        }
    }
    put_flag(s, st.has_co);
    if (st.has_co) {
        const std::size_t sz = static_cast<std::size_t>(ng) * st.n_co;
        for (std::size_t i = 0; i < sz; ++i) {
            const CoStat& c = st.co[i];
            put(s, c.n);
            put(s, c.shx);
            put(s, c.cmx);
            put(s, c.shy);
            put(s, c.cmy);
            put(s, c.cxx);
            put(s, c.cyy);
            put(s, c.cxy);
        }
    }
    if (st.has_udaf) {
        // A UDAF that fails leaves the error in the state, and the blob short
        // of its states: agg_check tells the caller.
        if (dstd::Result<void> synced = st.udaf_sync(); !synced) {
            st.udaf_note(std::move(synced.error()));
            return s;
        }
        dstd::String bytes;
        for (std::size_t i = 0; i < st.udafs.size(); ++i) {
            const AggState::UdafSlot& slot = st.udafs[i];
            put_flag(s, static_cast<bool>(slot.binding));
            if (!slot.binding) continue;
            put(s, static_cast<std::uint32_t>(slot.arg_types.size()));
            put_all<std::uint8_t>(s, slot.arg_types);
            dstd::Result<UdafStates*> table = st.udaf_table(i);
            if (!table) {
                st.udaf_note(std::move(table.error()));
                return s;
            }
            for (std::int64_t g = 0; g < ng; ++g) {
                bytes.clear();
                if (dstd::Result<void> done = (*table)->serialize(g, bytes);
                    !done) {
                    st.udaf_note(std::move(done.error()));
                    return s;
                }
                put_bytes(s, bytes);
            }
        }
    }
    return s;
}

// A unit above Nano is a corrupt blob: the reader goes bad, as for a short
// read.
static TimeUnit read_time_unit(Reader& r) {
    const std::int32_t u = r.get<std::int32_t>();
    if (u < 0 || u > static_cast<std::int32_t>(TimeUnit::Nano)) {
        r.fail();
        return TimeUnit::Micro;
    }
    return static_cast<TimeUnit>(u);
}

// `n` one-byte codes of a bounded enum, where a code past `last` is corrupt.
template <class E>
static bool read_enum_column(Reader& r, dstd::Vector<E>& out, std::uint32_t n,
                             E last) {
    if (!r.resized(out, n)) return false;
    for (std::uint32_t k = 0; k < n; ++k) {
        const std::uint8_t v = r.get<std::uint8_t>();
        if (v > static_cast<std::uint8_t>(last)) return false;
        out[k] = static_cast<E>(v);
    }
    return true;
}

// `n` fixed-width values read in blob order.
template <class V>
static bool read_i32_column(Reader& r, dstd::Vector<V>& out, std::uint32_t n) {
    if (!r.resized(out, n)) return false;
    for (std::uint32_t k = 0; k < n; ++k)
        out[k] = static_cast<V>(r.get<std::int32_t>());
    return true;
}

// A spec's op code; a code past the last known op is a corrupt blob.
static bool read_op(Reader& r, AggOp& out) {
    const std::int32_t op = r.get<std::int32_t>();
    if (op < 0 || op > static_cast<std::int32_t>(AGG_OP_LAST)) return false;
    out = static_cast<AggOp>(op);
    return true;
}

dstd::Result<AggStatePtr> agg_deserialize(dstd::StringView blob, bool compact,
                                          const AggState* like) {
    Reader r{blob.data(), blob.data() + blob.size()};
    const bool marked =
        blob.size() >= sizeof(COMPACT_MAGIC) &&
        std::memcmp(blob.data(), COMPACT_MAGIC, sizeof(COMPACT_MAGIC)) == 0;
    if (marked != compact)
        return common::make_error(
            common::ErrorCode::Parse,
            "agg_deserialize: the blob is in the other (compact or full) "
            "format");
    if (marked) r.p += sizeof(COMPACT_MAGIC);
    AggStatePtr st(new AggState());
    st->float_bound = std::numeric_limits<double>::max();
    const std::uint32_t ns = r.get<std::uint32_t>();
    const std::uint32_t nkeys = r.get<std::uint32_t>();
    st->nkeys = nkeys;
    if (!r.resized(st->key_is_bytes, nkeys)) return corrupt_blob();
    r.get_all<std::uint8_t>(st->key_is_bytes);
    if (!read_enum_column(r, st->key_domain, nkeys, FieldStatDomain::F64))
        return corrupt_blob();
    if (!read_enum_column(r, st->key_type, nkeys, TypeId::Map))
        return corrupt_blob();
    if (!r.resized(st->key_json, nkeys)) return corrupt_blob();
    for (std::uint32_t k = 0; k < nkeys; ++k)
        st->key_json[k] = r.get<std::uint8_t>() != 0;
    if (!r.resized(st->key_time_unit, nkeys)) return corrupt_blob();
    for (std::uint32_t k = 0; k < nkeys; ++k)
        st->key_time_unit[k] = read_time_unit(r);
    if (!r.resized(st->key_timezone, nkeys)) return corrupt_blob();
    for (std::uint32_t k = 0; k < nkeys; ++k)
        st->key_timezone[k] = r.get_bytes();
    if (!read_i32_column(r, st->key_byte_width, nkeys)) return corrupt_blob();
    if (!read_i32_column(r, st->key_decimal_precision, nkeys))
        return corrupt_blob();
    if (!read_i32_column(r, st->key_decimal_scale, nkeys))
        return corrupt_blob();
    if (!r.resized(st->specs, ns)) return corrupt_blob();
    for (std::uint32_t i = 0; i < ns; ++i) {
        if (!read_op(r, st->specs[i].op)) return corrupt_blob();
        st->specs[i].value_col = r.get<std::int32_t>();
        st->specs[i].out = r.get_bytes();
        st->specs[i].param = r.get<double>();
        st->specs[i].by_col = r.get<std::int32_t>();
        // A SetUnion param below 2 is a typed flag; from 2 up it is 1 + the
        // TypeId of its typed values.
        if (st->specs[i].op == AggOp::SetUnion) {
            const double p = st->specs[i].param;
            if (!(p >= 0.0 && p <= static_cast<double>(TypeId::Map) + 1.0) ||
                (p >= 2.0 && p != static_cast<double>(static_cast<int>(p))))
                return corrupt_blob();
        }
        if (st->specs[i].op == AggOp::Quantile) {
            const std::int32_t word = r.get<std::int32_t>();
            const std::int32_t interp = word & ((1 << QUANTILE_FORM_SHIFT) - 1);
            const std::int32_t form = word >> QUANTILE_FORM_SHIFT;
            if (interp < static_cast<std::int32_t>(Interpolation::Linear) ||
                interp > static_cast<std::int32_t>(Interpolation::Midpoint) ||
                form < static_cast<std::int32_t>(QuantileForm::PandasGroup) ||
                form > static_cast<std::int32_t>(QuantileForm::Numpy))
                return corrupt_blob();
            st->specs[i].interp = static_cast<Interpolation>(interp);
            st->specs[i].form = static_cast<QuantileForm>(form);
        }
        if (st->specs[i].op != AggOp::Udaf) continue;
        st->specs[i].fn = r.get_bytes();
        const std::uint32_t nargs = r.get<std::uint32_t>();
        if (!r.count(std::uint64_t{nargs} * sizeof(std::int32_t)))
            return corrupt_blob();
        st->specs[i].args.resize(nargs);
        for (std::uint32_t a = 0; a < nargs; ++a)
            st->specs[i].args[a] = r.get<std::int32_t>();
    }
    st->init_layout();
    if (!st->init_error.empty())
        return common::make_error(common::ErrorCode::InvalidArgument,
                                  st->init_error);
    const std::uint32_t nf = r.get<std::uint32_t>();
    if (nf != st->nf) return corrupt_blob();
    if (!r.resized(st->field_domain, nf)) return corrupt_blob();
    for (std::uint32_t i = 0; i < nf; ++i)
        st->field_domain[i] =
            static_cast<FieldStatDomain>(r.get<std::uint8_t>());
    if (!r.resized(st->field_type, nf)) return corrupt_blob();
    st->field_time_unit.resize(nf);
    st->field_timezone.resize(nf);
    for (std::uint32_t i = 0; i < nf; ++i) {
        const std::uint8_t t = r.get<std::uint8_t>();
        if (t > static_cast<std::uint8_t>(TypeId::Map)) return corrupt_blob();
        st->field_type[i] = static_cast<TypeId>(t);
        st->field_time_unit[i] = read_time_unit(r);
        st->field_timezone[i] = r.get_bytes();
    }
    if (st->has_fl != r.flag()) return corrupt_blob();
    if (st->has_fl) {
        if (!r.resized(st->field_is_str, nf)) return corrupt_blob();
        r.get_all<std::uint8_t>(st->field_is_str);
    } else {
        // The flag follows the type, so a blob with no first or last keeps
        // only the type.
        for (std::uint32_t i = 0; i < nf; ++i)
            st->field_is_str[i] = is_text_field_type(st->field_type[i]) ? 1 : 0;
    }
    if (!r.resized(st->field_json, nf)) return corrupt_blob();
    r.get_all<std::uint8_t>(st->field_json);
    if (!r.count(st->raw_form.size())) return corrupt_blob();
    for (RawForm& f : st->raw_form) {
        const std::uint8_t v = r.get<std::uint8_t>();
        if (v > static_cast<std::uint8_t>(RawForm::IntBig) ||
            (f == RawForm::None) != (v == 0))
            return corrupt_blob();
        f = static_cast<RawForm>(v);
    }
    const std::int64_t ng = r.get<std::int64_t>();
    if (ng < 0) return corrupt_blob();
    if (!r.all_resized(nkeys, st->ikey_cols, st->skey_cols, st->nkey_cols))
        return corrupt_blob();
    const auto groups = static_cast<std::size_t>(ng);
    for (std::uint32_t k = 0; k < nkeys; ++k) {
        if (st->key_is_bytes[k]) {
            if (!r.resized(st->skey_cols[k], groups)) return corrupt_blob();
            r.get_all_bytes(st->skey_cols[k]);
        } else {
            if (!r.resized(st->ikey_cols[k], groups)) return corrupt_blob();
            r.get_all<std::int64_t>(st->ikey_cols[k]);
        }
        if (!r.resized(st->nkey_cols[k], groups)) return corrupt_blob();
        r.get_all<std::uint8_t>(st->nkey_cols[k]);
    }
    st->rebuild_key_buckets(ng);
    if (!r.resized(st->counts, static_cast<std::size_t>(ng)))
        return corrupt_blob();
    r.get_all<std::uint64_t>(st->counts);
    if (!r.resized(st->fstats, static_cast<std::size_t>(ng) * nf))
        return corrupt_blob();
    for (std::size_t i = 0; i < st->fstats.size(); ++i)
        st->fstats[i] = r.get_stat(compact);
    if (st->has_fl) {
        const std::size_t sz = static_cast<std::size_t>(ng) * nf;
        if (!r.all_resized(sz, st->fl_first, st->fl_last, st->fl_first_idx,
                           st->fl_last_idx, st->fl_first_s, st->fl_last_s))
            return corrupt_blob();
        r.get_all<std::uint64_t>(st->fl_first);
        r.get_all<std::uint64_t>(st->fl_last);
        r.get_all<std::int64_t>(st->fl_first_idx);
        r.get_all<std::int64_t>(st->fl_last_idx);
        r.get_all_bytes(st->fl_first_s);
        r.get_all_bytes(st->fl_last_s);
    }
    if (st->has_sketch) {
        const std::size_t sz = static_cast<std::size_t>(ng) * st->n_sketch;
        if (!r.get_sketches<DDSketch>(st->sketches, sz)) return corrupt_blob();
    }
    if (st->has_msk) {
        const std::size_t sz = static_cast<std::size_t>(ng) * st->n_msk;
        if (!r.get_sketches<MergeSketch>(st->msk, sz)) return corrupt_blob();
    }
    if (st->has_arg != r.flag()) return corrupt_blob();
    if (st->has_arg) {
        const std::size_t sz = static_cast<std::size_t>(ng) * st->n_arg;
        const std::size_t rz = static_cast<std::size_t>(ng) * st->n_arg_repr;
        if (!r.all_resized(sz, st->arg_by, st->arg_has, st->arg_row) ||
            !r.resized(st->arg_repr, rz))
            return corrupt_blob();
        r.get_all<double>(st->arg_by);
        r.get_all<std::uint8_t>(st->arg_has);
        r.get_all<std::int64_t>(st->arg_row);
        r.get_all_bytes(st->arg_repr);
    }
    if (st->has_set != r.flag()) return corrupt_blob();
    if (st->has_set) {
        for (std::size_t slot = 0; slot < st->n_set; ++slot) {
            const std::uint8_t t = r.get<std::uint8_t>();
            if (t > static_cast<std::uint8_t>(TypeId::Map))
                return corrupt_blob();
            DataType& et = st->set_elem_type[slot];
            et.id = static_cast<TypeId>(t);
            et.set_time_unit(read_time_unit(r));
            et.set_timezone(r.get_bytes());
            const std::int32_t precision = r.get<std::int32_t>();
            const std::int32_t scale = r.get<std::int32_t>();
            if (et.id == TypeId::Decimal128 &&
                (precision < 1 || precision > DECIMAL128_MAX_PRECISION ||
                 scale < -DECIMAL128_MAX_PRECISION ||
                 scale > DECIMAL128_MAX_PRECISION))
                return corrupt_blob();
            et.set_decimal(precision, scale);
        }
        // A typed Decimal128 set holds 16 raw bytes per value.
        dstd::Vector<char> raw16(st->n_set, 0);
        for (std::size_t s = 0; s < st->specs.size(); ++s)
            if (st->spec_set[s] >= 0 && st->specs[s].param >= 2.0 &&
                static_cast<TypeId>(static_cast<int>(st->specs[s].param) - 1) ==
                    TypeId::Decimal128)
                raw16[static_cast<std::size_t>(st->spec_set[s])] = 1;
        const std::size_t sz = static_cast<std::size_t>(ng) * st->n_set;
        if (!r.resized(st->sets, sz)) return corrupt_blob();
        for (std::size_t i = 0; i < sz; ++i) {
            const std::uint32_t cnt = r.get<std::uint32_t>();
            if (!r.count(cnt)) return corrupt_blob();
            const bool fixed16 = raw16[i % st->n_set] != 0;
            for (std::uint32_t j = 0; j < cnt; ++j) {
                dstd::String v = r.get_bytes();
                if (fixed16 && v.size() != 16) return corrupt_blob();
                st->sets[i].insert(std::move(v));
            }
        }
    }
    if (st->has_occ != r.flag()) return corrupt_blob();
    if (st->has_occ) {
        const std::size_t sz = static_cast<std::size_t>(ng) * st->n_occ;
        if (!r.all_resized(sz, st->occ_total, st->occ_ts, st->occ_te,
                           st->occ_deltas))
            return corrupt_blob();
        r.get_all<std::uint64_t>(st->occ_total);
        r.get_all<std::uint64_t>(st->occ_ts);
        r.get_all<std::uint64_t>(st->occ_te);
        for (std::size_t i = 0; i < sz; ++i) {
            const std::uint64_t cnt = r.get<std::uint64_t>();
            if (!r.count(static_cast<std::size_t>(cnt))) return corrupt_blob();
            st->occ_deltas[i].reserve(static_cast<std::size_t>(cnt));
            for (std::uint64_t j = 0; j < cnt; ++j) {
                const std::uint64_t t = r.get<std::uint64_t>();
                const std::int64_t dlt = r.get<std::int64_t>();
                st->occ_deltas[i][t] = dlt;
            }
        }
    }
    // The dyn specs ride the blob (init_layout saw none yet), so the flag is
    // checked against them once they are read.
    st->has_dyn = r.get<std::uint8_t>() != 0;
    if (st->has_dyn) {
        const std::uint32_t nd = r.get<std::uint32_t>();
        if (nd == 0) return corrupt_blob();
        if (!r.resized(st->dyn_specs, nd)) return corrupt_blob();
        for (std::uint32_t i = 0; i < nd; ++i) {
            if (!read_op(r, st->dyn_specs[i].op)) return corrupt_blob();
            st->dyn_specs[i].param = r.get<double>();
            st->dyn_specs[i].out_prefix = r.get_bytes();
        }
        bool sketch = false;
        for (const AggDynSpec& d : st->dyn_specs)
            if (d.op == AggOp::Pct) sketch = true;
        if ((r.get<std::uint8_t>() != 0) != sketch) return corrupt_blob();
        st->dyn_has_sketch = sketch;
        // The light record the specs need is derived after them, as init_layout
        // saw none.
        st->dyn_light_layout();
        if (r.left() < sizeof(DYN_FULL_MAGIC)) return corrupt_blob();
        const bool light_cells =
            std::memcmp(r.p, DYN_LIGHT_MAGIC, sizeof(DYN_LIGHT_MAGIC)) == 0;
        if (!r.expect(light_cells ? DYN_LIGHT_MAGIC : DYN_FULL_MAGIC))
            return corrupt_blob();
        if (light_cells && !st->dyn_light_ok) return corrupt_blob();
        const std::uint32_t nnames = r.get<std::uint32_t>();
        if (!r.count(nnames)) return corrupt_blob();
        st->dyn_names.reserve(nnames);
        st->dyn_domain.reserve(nnames);
        for (std::uint32_t i = 0; i < nnames; ++i) {
            const dstd::String name = r.get_bytes();
            const auto dom =
                static_cast<FieldStatDomain>(r.get<std::uint8_t>());
            if (dom > FieldStatDomain::F64) return corrupt_blob();
            // A repeated name would break the id -> name mapping.
            if (st->dyn_intern(name, dom) != i) return corrupt_blob();
        }
        if (!r.count(static_cast<std::size_t>(ng))) return corrupt_blob();
        if (light_cells) {
            const std::uint8_t mask = r.get<std::uint8_t>();
            const std::uint8_t stride = r.get<std::uint8_t>();
            if (mask != st->dyn_light_mask || stride != st->dyn_light_stride)
                return corrupt_blob();
            st->dyn_light_on = true;
            st->dyn_light.resize(static_cast<std::size_t>(ng));
            for (std::int64_t g = 0; g < ng; ++g) {
                DynLightCells& cells =
                    st->dyn_light[static_cast<std::size_t>(g)];
                const std::uint64_t nw = r.get<std::uint64_t>();
                if (!r.count_cells(nw)) return corrupt_blob();
                if (nw % st->dyn_light_stride != 0) return corrupt_blob();
                cells.words.resize(static_cast<std::size_t>(nw));
                std::uint32_t prev = 0;
                for (std::uint64_t j = 0; j < nw; ++j) {
                    cells.words[static_cast<std::size_t>(j)] =
                        r.get<std::uint64_t>();
                    if (j % st->dyn_light_stride != 0) continue;
                    // The cells are written in id order and must stay in it.
                    const auto id = static_cast<std::uint32_t>(
                        cells.words[static_cast<std::size_t>(j)] &
                        DYN_LIGHT_ID);
                    if (id >= nnames || (j != 0 && id <= prev))
                        return corrupt_blob();
                    prev = id;
                }
                const std::uint64_t nc = r.get<std::uint64_t>();
                if (!r.count_cells(nc)) return corrupt_blob();
                cells.carry.reserve(static_cast<std::size_t>(nc));
                for (std::uint64_t j = 0; j < nc; ++j) {
                    const std::uint32_t id = r.get<std::uint32_t>();
                    const std::int64_t wrap = r.get<std::int64_t>();
                    if (id >= nnames || wrap == 0 ||
                        (!cells.carry.empty() &&
                         cells.carry.back().first >= id))
                        return corrupt_blob();
                    cells.carry.emplace_back(id, wrap);
                }
            }
        } else {
            st->dyn_fs.resize(static_cast<std::size_t>(ng));
            for (std::int64_t g = 0; g < ng; ++g) {
                const std::uint64_t cnt = r.get<std::uint64_t>();
                if (!r.count_cells(cnt)) return corrupt_blob();
                dstd::Vector<DynCell>& cells =
                    st->dyn_fs[static_cast<std::size_t>(g)];
                cells.reserve(static_cast<std::size_t>(cnt));
                for (std::uint64_t j = 0; j < cnt; ++j) {
                    const std::uint32_t id = r.get<std::uint32_t>();
                    FieldStat fs = r.get_stat(compact);
                    // The cells are written in id order and must stay in it.
                    if (id >= nnames ||
                        (!cells.empty() && cells.back().id >= id))
                        return corrupt_blob();
                    cells.push_back(DynCell{std::move(fs), id});
                }
            }
        }
        if (st->dyn_has_sketch) {
            if (!r.resized(st->dyn_sketch, static_cast<std::size_t>(ng)))
                return corrupt_blob();
            for (std::int64_t g = 0; g < ng; ++g) {
                const std::uint64_t cnt = r.get<std::uint64_t>();
                if (!r.count_cells(cnt)) return corrupt_blob();
                dstd::Vector<DynSketchCell>& cells =
                    st->dyn_sketch[static_cast<std::size_t>(g)];
                cells.reserve(static_cast<std::size_t>(cnt));
                for (std::uint64_t j = 0; j < cnt; ++j) {
                    const std::uint32_t id = r.get<std::uint32_t>();
                    const std::uint32_t blen = r.get<std::uint32_t>();
                    if (!r.count(blen)) return corrupt_blob();
                    DDSketch sk = DDSketch::deserialize(
                        reinterpret_cast<const std::uint8_t*>(r.p), blen);
                    r.p += blen;
                    if (id >= nnames ||
                        (!cells.empty() && cells.back().id >= id))
                        return corrupt_blob();
                    cells.push_back(DynSketchCell{std::move(sk), id});
                }
            }
        }
    }
    if (st->has_apos) {
        const std::size_t sz = static_cast<std::size_t>(ng) * st->n_apos;
        if (!r.count(sz * 17)) return corrupt_blob();
        st->apos_bits.resize(sz);
        st->apos_rank.resize(sz);
        st->apos_dom.resize(sz);
        r.get_all<std::uint64_t>(st->apos_bits);
        r.get_all<std::int64_t>(st->apos_rank);
        for (std::size_t i = 0; i < sz; ++i) {
            st->apos_dom[i] = r.get<std::uint8_t>();
            if (st->apos_dom[i] > 3) return corrupt_blob();
        }
    }
    if (st->has_bw) {
        const std::size_t sz = static_cast<std::size_t>(ng) * st->n_bw;
        if (!r.count(st->n_bw * 2 + sz * 9)) return corrupt_blob();
        for (std::size_t i = 0; i < st->n_bw; ++i) {
            const std::uint8_t t = r.get<std::uint8_t>();
            if (t > static_cast<std::uint8_t>(TypeId::Map))
                return corrupt_blob();
            st->bw_type[i] = static_cast<TypeId>(t);
        }
        for (std::size_t i = 0; i < st->n_bw; ++i) {
            st->bw_sign[i] = r.get<std::uint8_t>();
            if (st->bw_sign[i] > (BW_NEG | BW_BIG | BW_MIXED))
                return corrupt_blob();
        }
        st->bw_acc.resize(sz);
        st->bw_seen.resize(sz);
        r.get_all<std::uint64_t>(st->bw_acc);
        for (std::size_t i = 0; i < sz; ++i) {
            st->bw_seen[i] = r.get<std::uint8_t>();
            if (st->bw_seen[i] > 1) return corrupt_blob();
        }
    }
    if (st->has_bitor != r.flag()) return corrupt_blob();
    if (st->has_bitor) {
        const std::size_t sz = static_cast<std::size_t>(ng) * st->n_bitor;
        if (!r.resized(st->bitor_acc, sz)) return corrupt_blob();
        r.get_all<std::uint64_t>(st->bitor_acc);
    }
    if (st->has_prod != r.flag()) return corrupt_blob();
    if (st->has_prod) {
        const std::size_t sz = static_cast<std::size_t>(ng) * st->n_prod;
        if (!r.resized(st->prod_acc, sz)) return corrupt_blob();
        r.get_all<double>(st->prod_acc);
    }
    if (st->has_qv != r.flag()) return corrupt_blob();
    if (st->has_qv) {
        const std::size_t sz = static_cast<std::size_t>(ng) * st->n_qv;
        if (!r.resized(st->qv, sz)) return corrupt_blob();
        for (std::size_t i = 0; i < sz; ++i) {
            const std::uint64_t cnt = r.get<std::uint64_t>();
            if (cnt > r.left() / sizeof(double)) return corrupt_blob();
            st->qv[i].resize(static_cast<std::size_t>(cnt));
            for (double& v : st->qv[i]) v = r.get<double>();
        }
    }
    if (st->has_kmv != r.flag()) return corrupt_blob();
    if (st->has_kmv) {
        const std::size_t sz = static_cast<std::size_t>(ng) * st->n_kmv;
        if (!r.resized(st->kmv, sz)) return corrupt_blob();
        for (std::size_t i = 0; i < sz; ++i) {
            const std::uint32_t cnt = r.get<std::uint32_t>();
            if (!r.count(cnt)) return corrupt_blob();
            for (std::uint32_t j = 0; j < cnt; ++j) {
                const std::uint64_t h = r.get<std::uint64_t>();
                st->kmv[i].emplace(h, r.get_bytes());
            }
        }
    }
    if (st->has_lst != r.flag()) return corrupt_blob();
    if (st->has_lst) {
        const std::size_t sz = static_cast<std::size_t>(ng) * st->n_lst;
        if (!r.resized(st->lst, sz)) return corrupt_blob();
        for (std::size_t i = 0; i < sz; ++i) {
            const std::uint32_t cnt = r.get<std::uint32_t>();
            if (!r.count(cnt)) return corrupt_blob();
            st->lst[i].reserve(cnt);
            for (std::uint32_t j = 0; j < cnt; ++j) {
                const double by = r.get<double>();
                st->lst[i].emplace_back(by, r.get_bytes());
            }
        }
    }
    if (st->has_ss != r.flag()) return corrupt_blob();
    if (st->has_ss) {
        const std::size_t sz = static_cast<std::size_t>(ng) * st->n_ss;
        if (!r.resized(st->ss_counters, sz)) return corrupt_blob();
        for (std::size_t i = 0; i < sz; ++i) {
            const std::uint32_t cnt = r.get<std::uint32_t>();
            if (!r.count(cnt)) return corrupt_blob();
            for (std::uint32_t j = 0; j < cnt; ++j) {
                dstd::String v = r.get_bytes();
                st->ss_counters[i].emplace(std::move(v),
                                           r.get<std::uint64_t>());
            }
        }
    }
    if (st->has_co != r.flag()) return corrupt_blob();
    if (st->has_co) {
        const std::size_t sz = static_cast<std::size_t>(ng) * st->n_co;
        if (!r.count(sz * 64)) return corrupt_blob();
        st->co.resize(sz);
        for (std::size_t i = 0; i < sz; ++i) {
            CoStat& c = st->co[i];
            c.n = r.get<std::uint64_t>();
            c.shx = r.get<double>();
            c.cmx = r.get<double>();
            c.shy = r.get<double>();
            c.cmy = r.get<double>();
            c.cxx = r.get<double>();
            c.cyy = r.get<double>();
            c.cxy = r.get<double>();
        }
    }
    for (std::size_t i = 0; st->has_udaf && i < st->udafs.size(); ++i) {
        AggState::UdafSlot& slot = st->udafs[i];
        if (r.get<std::uint8_t>() == 0) continue;
        const std::uint32_t nargs = r.get<std::uint32_t>();
        if (!r.count(nargs)) return corrupt_blob();
        dstd::Vector<DataType> types;
        for (std::uint32_t a = 0; a < nargs; ++a) {
            const std::uint8_t t = r.get<std::uint8_t>();
            if (t > static_cast<std::uint8_t>(TypeId::Map))
                return corrupt_blob();
            slot.arg_types.push_back(static_cast<TypeId>(t));
            types.push_back(scalar(static_cast<TypeId>(t)));
        }
        if (r.bad) return corrupt_blob();
        const AggState::UdafSlot* seen =
            like != nullptr && like->has_udaf && i < like->udafs.size()
                ? &like->udafs[i]
                : nullptr;
        if (seen != nullptr && seen->binding && seen->record == slot.record &&
            seen->arg_types == slot.arg_types) {
            slot.binding = seen->binding;
        } else {
            dstd::Result<UdafBinding> bound = bind_udaf(
                slot.record,
                dstd::Span<const DataType>(types.data(), types.size()), {});
            if (!bound) return dstd::Unexpected(std::move(bound.error()));
            slot.binding =
                dstd::make_shared<const UdafBinding>(std::move(*bound));
        }
        dstd::Result<UdafStates*> table = st->udaf_table(i);
        if (!table) return dstd::Unexpected(std::move(table.error()));
        if (dstd::Result<void> grown = (*table)->grow(ng); !grown)
            return grown.error();
        for (std::int64_t g = 0; g < ng; ++g) {
            const dstd::String bytes = r.get_bytes();
            if (r.bad) return corrupt_blob();
            if (dstd::Result<void> done = (*table)->deserialize(g, bytes);
                !done)
                return done.error();
        }
    }
    if (r.bad || r.p != r.end) return corrupt_blob();
    st->inited = true;
    return st;
}

}  // namespace dftracer::utils::dataframe
