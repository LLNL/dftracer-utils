// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/export.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/float_key.h>
#include <dftracer/utils/dataframe/internal/string_reader.h>
#include <dftracer/utils/dataframe/internal/value_ids.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <atomic>
#include <cstring>
#include <limits>
#include <type_traits>

namespace dftracer::utils::dataframe {

FlatRows flat_rows(const dftu_series& h) {
    if (h.encoding == Encoding::Flat)
        return h.data.block() ? FlatRows{&h, nullptr} : FlatRows{};
    // An imported Arrow dictionary's indices were never checked against its
    // values, so only an engine-made selection is read through.
    if (h.encoding != Encoding::Selection || h.arrow_dictionary ||
        h.validity.block() || !h.child() ||
        h.child()->encoding != Encoding::Flat || !h.child()->data.block() ||
        (h.length > 0 && !h.data.block()))
        return {};
    return {h.child().get(), reinterpret_cast<const std::int64_t*>(
                                 h.length > 0 ? h.data.data() : nullptr)};
}

namespace {

struct U64Hash {
    std::size_t operator()(std::uint64_t k) const noexcept {
        return static_cast<std::size_t>(dstd::hash::splitmix64(k));
    }
};

// Open-addressing table from a key to its id; an empty slot has id -1.
// Doubles at half full.
template <class K, class H>
struct KeyTable {
    struct Slot {
        K key;
        std::int32_t id;
    };
    dstd::Vector<Slot> slots = dstd::Vector<Slot>(1024, Slot{K{}, -1});
    std::size_t mask = 1023;
    std::size_t used = 0;

    void grow() { rehash(slots.size() * 2); }

    /// Makes room for `distinct` values without another rehash.
    void reserve(std::size_t distinct) {
        std::size_t cap = slots.size();
        while (cap < distinct * 2) cap <<= 1;
        if (cap > slots.size()) rehash(cap);
    }

    void rehash(std::size_t cap) {
        dstd::Vector<Slot> old = std::move(slots);
        slots = dstd::Vector<Slot>(cap, Slot{K{}, -1});
        mask = slots.size() - 1;
        for (const Slot& o : old) {
            if (o.id < 0) continue;
            std::size_t h = H{}(o.key) & mask;
            while (slots[h].id >= 0) h = (h + 1) & mask;
            slots[h] = o;
        }
    }

    /// The id of `key`, or -1 when it is not in the table.
    std::int32_t find(const K& key) const {
        std::size_t h = H{}(key)&mask;
        for (;;) {
            const Slot& s = slots[h];
            if (s.id < 0) return -1;
            if (s.key == key) return s.id;
            h = (h + 1) & mask;
        }
    }

    /// The id of `key`, or -1 with the slot taken by `fresh_id`.
    std::int32_t find_or_add(const K& key, std::int32_t fresh_id) {
        return find_or_add(key, fresh_id, H{}(key));
    }

    /// find_or_add with the key's hash already taken.
    std::int32_t find_or_add(const K& key, std::int32_t fresh_id,
                             std::size_t hash) {
        std::size_t h = hash & mask;
        for (;;) {
            Slot& s = slots[h];
            if (s.id < 0) {
                s.key = key;
                s.id = fresh_id;
                if (++used * 2 > slots.size()) grow();
                return -1;
            }
            if (s.key == key) return s.id;
            h = (h + 1) & mask;
        }
    }
};

// A value of at most 8 bytes.
using FixedTable = KeyTable<std::uint64_t, U64Hash>;

// Dense ids of n keys in first-seen order, written to `ids`, and each id's
// first row to `first`. The rows are split by hash into a fixed set of
// parts (not one per thread, so the ids do not depend on the thread count);
// each chunk of rows copies its keys into its stretch of each part, each
// part numbers its keys in row order on its own table, and an id is the
// rank of its first row (`ordered`) or its part's first id plus its local
// id. Either way `first` gets the first rows in row order. Each pass reads
// a part's keys and ids as a stream. `key_of(i, k)` reads row i's key,
// false for a row it cannot key (then nothing is written and this returns
// false). Every key is read before any id is written, so `ids` may be the
// keys' storage.
template <class Table, class KeyOf, class Hash>
bool partitioned_ids(std::int64_t n, KeyOf key_of, Hash hash, std::int32_t* ids,
                     dstd::Vector<std::int64_t>& first, bool ordered) {
    using Key = decltype(Table{}.slots[0].key);
    constexpr unsigned PART_BITS = 8;
    constexpr std::size_t PARTS = std::size_t{1} << PART_BITS;
    constexpr std::uint32_t NEW = std::uint32_t{1} << 31;
    const std::int64_t chunks = std::max<std::int64_t>(
        1, std::min<std::int64_t>(64, (n + (1 << 16) - 1) >> 16));
    const std::int64_t chunk_rows = (n + chunks - 1) / chunks;
    const auto for_each_chunk = [&](auto body) {
        parallel_for(chunks, 1, [&](std::int64_t c0, std::int64_t c1) {
            for (std::int64_t c = c0; c < c1; ++c)
                body(c, c * chunk_rows, std::min(n, (c + 1) * chunk_rows));
        });
    };
    Scratch<std::uint8_t> part_of(static_cast<std::size_t>(n));
    dstd::Vector<std::size_t> base(static_cast<std::size_t>(chunks) * PARTS, 0);
    std::atomic<bool> unkeyed{false};
    for_each_chunk([&](std::int64_t c, std::int64_t lo, std::int64_t hi) {
        std::size_t* hist = base.data() + static_cast<std::size_t>(c) * PARTS;
        for (std::int64_t i = lo; i < hi; ++i) {
            Key k;
            if (!key_of(i, k)) {
                unkeyed.store(true, std::memory_order_relaxed);
                return;
            }
            const auto p = static_cast<std::uint8_t>(
                static_cast<std::uint64_t>(hash(k)) >> (64 - PART_BITS));
            part_of[static_cast<std::size_t>(i)] = p;
            ++hist[p];
        }
    });
    if (unkeyed.load()) return false;
    // base[c * PARTS + p]: where chunk c's stretch of part p starts.
    dstd::Vector<std::size_t> start(PARTS + 1, 0);
    for (std::size_t p = 0; p < PARTS; ++p) {
        std::size_t total = start[p];
        for (std::int64_t c = 0; c < chunks; ++c) {
            std::size_t& at = base[static_cast<std::size_t>(c) * PARTS + p];
            const std::size_t count = at;
            at = total;
            total += count;
        }
        start[p + 1] = total;
    }
    // A chunk's walk of its rows in order, with each row's place in its
    // part.
    const auto replay = [&](auto body) {
        for_each_chunk([&](std::int64_t c, std::int64_t lo, std::int64_t hi) {
            std::size_t at[PARTS];
            std::memcpy(at, base.data() + static_cast<std::size_t>(c) * PARTS,
                        sizeof(at));
            body(c, lo, hi, at);
        });
    };
    Scratch<Key> keys(static_cast<std::size_t>(n));
    replay(
        [&](std::int64_t, std::int64_t lo, std::int64_t hi, std::size_t* at) {
            for (std::int64_t i = lo; i < hi; ++i)
                key_of(i, keys[at[part_of[static_cast<std::size_t>(i)]]++]);
        });
    // Each place's local id, with NEW on the place that opened it, and how
    // many ids each chunk's stretch of each part opened.
    // A part's table is sized for its rows; the parts' rows add up to n, so
    // the tables held at once never pass one table for every row.
    Scratch<std::uint32_t> local(static_cast<std::size_t>(n));
    dstd::Vector<std::size_t> part_groups(PARTS, 0);
    dstd::Vector<std::size_t> opens(PARTS * static_cast<std::size_t>(chunks),
                                    0);
    parallel_for(
        static_cast<std::int64_t>(PARTS), 1,
        [&](std::int64_t p0, std::int64_t p1) {
            for (std::int64_t p = p0; p < p1; ++p) {
                const auto pu = static_cast<std::size_t>(p);
                Table table;
                table.reserve(start[pu + 1] - start[pu]);
                std::int32_t used = 0;
                for (std::int64_t c = 0; c < chunks; ++c) {
                    const auto cu = static_cast<std::size_t>(c);
                    const std::size_t b = base[cu * PARTS + pu];
                    const std::size_t e = c + 1 < chunks
                                              ? base[(cu + 1) * PARTS + pu]
                                              : start[pu + 1];
                    const std::int32_t before = used;
                    for (std::size_t j = b; j < e; ++j) {
                        const Key& k = keys[j];
                        const std::int32_t id =
                            table.find_or_add(k, used, hash(k));
                        if (id < 0)
                            local[j] = static_cast<std::uint32_t>(used++) | NEW;
                        else
                            local[j] = static_cast<std::uint32_t>(id);
                    }
                    opens[pu * static_cast<std::size_t>(chunks) + cu] =
                        static_cast<std::size_t>(used - before);
                }
                part_groups[pu] = static_cast<std::size_t>(used);
            }
        });
    keys.reset();
    dstd::Vector<std::size_t> opened(static_cast<std::size_t>(chunks) + 1, 0);
    for (std::int64_t c = 0; c < chunks; ++c) {
        std::size_t count = 0;
        for (std::size_t p = 0; p < PARTS; ++p)
            count += opens[p * static_cast<std::size_t>(chunks) +
                           static_cast<std::size_t>(c)];
        opened[static_cast<std::size_t>(c) + 1] =
            opened[static_cast<std::size_t>(c)] + count;
    }
    first.resize(opened[static_cast<std::size_t>(chunks)]);
    if (!ordered) {
        // An id is its part's first id plus its local id; the first rows
        // come out in row order all the same.
        dstd::Vector<std::int32_t> part_base(PARTS + 1, 0);
        for (std::size_t p = 0; p < PARTS; ++p)
            part_base[p + 1] =
                part_base[p] + static_cast<std::int32_t>(part_groups[p]);
        replay([&](std::int64_t c, std::int64_t lo, std::int64_t hi,
                   std::size_t* at) {
            std::size_t rank = opened[static_cast<std::size_t>(c)];
            for (std::int64_t i = lo; i < hi; ++i) {
                const std::uint8_t p = part_of[static_cast<std::size_t>(i)];
                const std::uint32_t l = local[at[p]++];
                ids[i] = part_base[p] + static_cast<std::int32_t>(l & ~NEW);
                if (l & NEW) first[rank++] = i;
            }
        });
        return true;
    }
    dstd::Vector<dstd::Vector<std::int32_t>> global(PARTS);
    for (std::size_t p = 0; p < PARTS; ++p) global[p].resize(part_groups[p]);
    replay(
        [&](std::int64_t c, std::int64_t lo, std::int64_t hi, std::size_t* at) {
            std::size_t rank = opened[static_cast<std::size_t>(c)];
            for (std::int64_t i = lo; i < hi; ++i) {
                const std::uint8_t p = part_of[static_cast<std::size_t>(i)];
                const std::uint32_t l = local[at[p]++];
                if (!(l & NEW)) continue;
                global[p][l & ~NEW] = static_cast<std::int32_t>(rank);
                first[rank++] = i;
            }
        });
    replay(
        [&](std::int64_t, std::int64_t lo, std::int64_t hi, std::size_t* at) {
            for (std::int64_t i = lo; i < hi; ++i) {
                const std::uint8_t p = part_of[static_cast<std::size_t>(i)];
                ids[i] = global[p][local[at[p]++] & ~NEW];
            }
        });
    return true;
}

struct Builder {
    dstd::HashMap<dstd::StringView, std::int32_t> map;
    // A value of 1 to 8 bytes that is not text keys by its bytes as a number,
    // a float by its canonical bits (-0.0 is +0.0, every NaN is one value).
    FixedTable table;
    ValueIds& out;
    bool is_string;
    bool is_bool;
    bool is_float;
    std::size_t width;

    bool uses_table() const { return !is_string && width >= 1 && width <= 8; }

    std::int32_t intern_key(std::uint64_t key, std::int64_t row) {
        const auto fresh_id = static_cast<std::int32_t>(out.first.size());
        const std::int32_t id = table.find_or_add(key, fresh_id);
        if (id >= 0) return id;
        out.first.push_back(row);
        return fresh_id;
    }

    std::int32_t intern(dstd::StringView s, std::int64_t row) {
        if (uses_table()) {
            if (is_float)
                return intern_key(
                    canonical_float_at(s.data(),
                                       static_cast<unsigned>(s.size())),
                    row);
            std::uint64_t key = 0;
            std::memcpy(&key, s.data(), s.size());
            return intern_key(key, row);
        }
        auto [it, fresh] =
            map.try_emplace(s, static_cast<std::int32_t>(out.first.size()));
        if (fresh) out.first.push_back(row);
        return it->second;
    }

    std::int32_t null(std::int64_t row) {
        if (out.null_id < 0) {
            out.null_id = static_cast<std::int32_t>(out.first.size());
            out.first.push_back(row);
        }
        return out.null_id;
    }

    // One run of a column: its own index of the values it met, those values
    // in first-seen order with the row of each, the local id of its null and,
    // after merging, the global id of each local id.
    template <class Index, class Key>
    struct ValueRun {
        Index index;
        dstd::Vector<Key> keys;
        dstd::Vector<std::int64_t> first;
        std::int32_t null_local = -1;
        dstd::Vector<std::int32_t> global;
    };

    // The local id of the null of `run`, added at row `row` when it is the
    // first null.
    template <class Run>
    static std::int32_t run_null(Run& run, std::int64_t row) {
        if (run.null_local < 0) {
            run.null_local = static_cast<std::int32_t>(run.keys.size());
            run.keys.push_back({});
            run.first.push_back(row);
        }
        return run.null_local;
    }

    // The runs of a column cut after its first `serial` rows: `rows` rows per
    // run, `count` runs.
    struct RunSplit {
        std::int64_t rows;
        std::int64_t count;
    };

    static RunSplit split_runs(std::int64_t n, std::int64_t serial,
                               std::int64_t min_rows) {
        const std::int64_t rest = n - serial;
        const std::int64_t rows =
            std::max<std::int64_t>(min_rows, (rest + 63) / 64);
        return {rows, (rest + rows - 1) / rows};
    }

    // Gives each run key its global id, in run order: the null id for the
    // run's null, else what `intern_at(key, row)` returns.
    template <class Runs, class InternAt>
    void number_runs(Runs& state, std::int64_t base, InternAt intern_at) {
        for (auto& run : state) {
            run.global.resize(run.keys.size());
            for (std::size_t j = 0; j < run.keys.size(); ++j) {
                const std::int64_t row = base + run.first[j];
                run.global[j] = static_cast<std::int32_t>(j) == run.null_local
                                    ? null(row)
                                    : intern_at(run.keys[j], row);
            }
        }
    }

    // Calls `body(run, lo, hi)` for each run, in parallel, with the row range
    // of the run in a column of `n` rows cut after `serial`.
    template <class Runs, class Body>
    static void for_each_run(Runs& state, std::int64_t serial, std::int64_t n,
                             const RunSplit& split, Body body) {
        parallel_for(split.count, 1, [&](std::int64_t r0, std::int64_t r1) {
            for (std::int64_t r = r0; r < r1; ++r) {
                const std::int64_t lo = serial + r * split.rows;
                body(state[static_cast<std::size_t>(r)], lo,
                     std::min(n, lo + split.rows));
            }
        });
    }

    // Replaces the run-local ids of the rows after `serial` by global ids.
    template <class Runs>
    static void globalize_runs(const Runs& state, std::int32_t* ids,
                               std::int64_t serial, std::int64_t n,
                               const RunSplit& split) {
        for_each_run(state, serial, n, split,
                     [&](const auto& run, std::int64_t lo, std::int64_t hi) {
                         for (std::int64_t i = lo; i < hi; ++i)
                             ids[i] =
                                 run.global[static_cast<std::size_t>(ids[i])];
                     });
    }

    std::uint64_t key_of(const std::uint8_t* d, std::int64_t i) const {
        const std::uint8_t* at = d + static_cast<std::size_t>(i) * width;
        if (is_float)
            return canonical_float_at(at, static_cast<unsigned>(width));
        std::uint64_t key = 0;
        std::memcpy(&key, at, width);
        return key;
    }

    // Rows `from` .. n-1 of a FLAT column with no nulls whose first rows were
    // mostly new, the whole column of this call: the values are split into
    // partitions by hash, each partition (small enough to stay in cache) is
    // numbered on its own table in row order, and the numbers are then put in
    // first-seen order by one scan over the rows that first hold a value that
    // rows before `from` did not. The shared table is not updated: nothing
    // reads it after this column.
    void fill_partitioned(const std::uint8_t* d, std::int64_t from,
                          std::int64_t n) {
        constexpr unsigned PART_BITS = 6;
        constexpr std::size_t PARTS = std::size_t{1} << PART_BITS;
        std::int32_t* ids = out.ids.data();
        const std::int64_t rest = n - from;
        const std::int64_t chunks =
            std::min<std::int64_t>(64, (rest + (1 << 16) - 1) >> 16);
        const std::int64_t chunk_rows = (rest + chunks - 1) / chunks;
        auto chunk_range = [&](std::int64_t c, std::int64_t& lo,
                               std::int64_t& hi) {
            lo = from + c * chunk_rows;
            hi = std::min(n, lo + chunk_rows);
        };
        const auto for_each_chunk = [&](auto body) {
            parallel_for(chunks, 1, [&](std::int64_t c0, std::int64_t c1) {
                for (std::int64_t c = c0; c < c1; ++c) {
                    std::int64_t lo, hi;
                    chunk_range(c, lo, hi);
                    body(c, lo, hi);
                }
            });
        };
        dstd::Vector<std::uint8_t> part_of(static_cast<std::size_t>(n));
        dstd::Vector<std::size_t> cursor(
            static_cast<std::size_t>(chunks) * PARTS, 0);
        for_each_chunk([&](std::int64_t c, std::int64_t lo, std::int64_t hi) {
            std::size_t* hist =
                cursor.data() + static_cast<std::size_t>(c) * PARTS;
            for (std::int64_t i = lo; i < hi; ++i) {
                const auto p = static_cast<std::uint8_t>(
                    dstd::hash::splitmix64(key_of(d, i)) >> (64 - PART_BITS));
                part_of[static_cast<std::size_t>(i)] = p;
                ++hist[p];
            }
        });
        dstd::Vector<std::size_t> start(PARTS + 1, 0);
        for (std::size_t p = 0; p < PARTS; ++p) {
            std::size_t total = start[p];
            for (std::int64_t c = 0; c < chunks; ++c) {
                std::size_t& at =
                    cursor[static_cast<std::size_t>(c) * PARTS + p];
                const std::size_t count = at;
                at = total;
                total += count;
            }
            start[p + 1] = total;
        }
        dstd::Vector<std::uint32_t> rows(static_cast<std::size_t>(rest));
        for_each_chunk([&](std::int64_t c, std::int64_t lo, std::int64_t hi) {
            std::size_t* at =
                cursor.data() + static_cast<std::size_t>(c) * PARTS;
            for (std::int64_t i = lo; i < hi; ++i)
                rows[at[part_of[static_cast<std::size_t>(i)]]++] =
                    static_cast<std::uint32_t>(i);
        });
        struct Part {
            dstd::Vector<std::uint64_t> keys;
            dstd::Vector<std::int64_t> first;
            dstd::Vector<std::int32_t> global;
        };
        dstd::Vector<Part> parts(PARTS);
        dstd::Vector<std::uint8_t> opens(static_cast<std::size_t>(n), 0);
        parallel_for(
            static_cast<std::int64_t>(PARTS), 1,
            [&](std::int64_t p0, std::int64_t p1) {
                for (std::int64_t p = p0; p < p1; ++p) {
                    Part& part = parts[static_cast<std::size_t>(p)];
                    FixedTable local;
                    local.reserve(start[static_cast<std::size_t>(p) + 1] -
                                  start[static_cast<std::size_t>(p)]);
                    for (std::size_t k = start[static_cast<std::size_t>(p)];
                         k < start[static_cast<std::size_t>(p) + 1]; ++k) {
                        const std::int64_t i = rows[k];
                        const std::uint64_t key = key_of(d, i);
                        const auto fresh_id =
                            static_cast<std::int32_t>(part.keys.size());
                        std::int32_t id = local.find_or_add(key, fresh_id);
                        if (id < 0) {
                            id = fresh_id;
                            part.keys.push_back(key);
                            part.first.push_back(i);
                        }
                        ids[i] = id;
                    }
                    part.global.resize(part.keys.size());
                    for (std::size_t j = 0; j < part.keys.size(); ++j) {
                        part.global[j] = table.find(part.keys[j]);
                        if (part.global[j] < 0)
                            opens[static_cast<std::size_t>(part.first[j])] = 1;
                    }
                }
            });
        dstd::Vector<std::int32_t> row_id(static_cast<std::size_t>(n), -1);
        for (std::int64_t i = from; i < n; ++i)
            if (opens[static_cast<std::size_t>(i)]) {
                row_id[static_cast<std::size_t>(i)] =
                    static_cast<std::int32_t>(out.first.size());
                out.first.push_back(i);
            }
        parallel_for(
            static_cast<std::int64_t>(PARTS), 1,
            [&](std::int64_t p0, std::int64_t p1) {
                for (std::int64_t p = p0; p < p1; ++p) {
                    Part& part = parts[static_cast<std::size_t>(p)];
                    for (std::size_t j = 0; j < part.keys.size(); ++j)
                        if (part.global[j] < 0)
                            part.global[j] =
                                row_id[static_cast<std::size_t>(part.first[j])];
                }
            });
        for_each_chunk([&](std::int64_t, std::int64_t lo, std::int64_t hi) {
            for (std::int64_t i = lo; i < hi; ++i)
                ids[i] = parts[part_of[static_cast<std::size_t>(i)]]
                             .global[static_cast<std::size_t>(ids[i])];
        });
    }

    // A FLAT column of values of 1 to 8 bytes. The first rows go one at a time
    // into the table. A column whose first rows are nearly all new is sized for
    // the rest at once, as growing the table row by row costs more than the
    // lookups (and a long one with no nulls goes to fill_partitioned). A column
    // whose first rows repeat a few values is split into runs, each numbered on
    // its own table, and the runs merged in row order, so the ids stay in
    // first-seen order.
    void fill_fixed(const dftu_series* c, std::int64_t base) {
        std::int32_t* ids = out.ids.data() + base;
        const std::uint8_t* d = c->data.data();
        const std::uint8_t* valid =
            c->validity.block() ? c->validity.data() : nullptr;
        constexpr std::int64_t PROBE_ROWS = 1 << 16;
        const std::int64_t n = c->length;
        const std::int64_t serial = std::min(n, PROBE_ROWS);
        for (std::int64_t i = 0; i < serial; ++i) {
            if (valid && !((valid[i >> 3] >> (i & 7)) & 1))
                ids[i] = null(base + i);
            else
                ids[i] = intern_key(key_of(d, i), base + i);
        }
        if (serial == n) return;
        const bool repeats =
            table.used * 8 < static_cast<std::size_t>(serial) * 7;
        constexpr std::int64_t PARTITION_ROWS = std::int64_t{1} << 18;
        if (!repeats && !valid && base == 0 &&
            static_cast<std::size_t>(n) == out.ids.size() &&
            n - serial >= PARTITION_ROWS && n < (std::int64_t{1} << 31) &&
            parallel_backend_installed()) {
            fill_partitioned(d, serial, n);
            return;
        }
        if (!repeats || !parallel_backend_installed()) {
            if (!repeats) table.reserve(static_cast<std::size_t>(n));
            for (std::int64_t i = serial; i < n; ++i) {
                if (valid && !((valid[i >> 3] >> (i & 7)) & 1))
                    ids[i] = null(base + i);
                else
                    ids[i] = intern_key(key_of(d, i), base + i);
            }
            return;
        }
        using Run = ValueRun<FixedTable, std::uint64_t>;
        const RunSplit split = split_runs(n, serial, PROBE_ROWS);
        dstd::Vector<Run> state(static_cast<std::size_t>(split.count));
        for_each_run(state, serial, n, split,
                     [&](Run& run, std::int64_t lo, std::int64_t hi) {
                         for (std::int64_t i = lo; i < hi; ++i) {
                             std::int32_t id;
                             const auto fresh_id =
                                 static_cast<std::int32_t>(run.keys.size());
                             if (valid && !((valid[i >> 3] >> (i & 7)) & 1)) {
                                 id = run_null(run, i);
                             } else {
                                 const std::uint64_t key = key_of(d, i);
                                 id = run.index.find_or_add(key, fresh_id);
                                 if (id < 0) {
                                     run.keys.push_back(key);
                                     run.first.push_back(i);
                                     id = fresh_id;
                                 }
                             }
                             ids[i] = id;
                         }
                     });
        number_runs(state, base, [&](std::uint64_t key, std::int64_t row) {
            return intern_key(key, row);
        });
        globalize_runs(state, ids, serial, n, split);
    }

    // A FLAT text column, as fill_fixed does for short values: the first
    // rows go one at a time into the map, and a column whose first rows
    // repeat a few values is split into runs, each numbered on its own map,
    // and the runs merged in row order, so the ids stay in first-seen order.
    void fill_strings(const dftu_series* c, std::int64_t base) {
        std::int32_t* ids = out.ids.data() + base;
        constexpr std::int64_t PROBE_ROWS = 1 << 16;
        const std::int64_t n = c->length;
        const std::int64_t serial = std::min(n, PROBE_ROWS);
        const std::size_t before = out.first.size();
        auto one = [&](std::int64_t i, dstd::StringView& s) {
            return key_bytes(*c, i, true, false, width, s) ? intern(s, base + i)
                                                           : null(base + i);
        };
        dstd::StringView s;
        for (std::int64_t i = 0; i < serial; ++i) ids[i] = one(i, s);
        if (serial == n) return;
        const bool repeats = (out.first.size() - before) * 8 <
                             static_cast<std::size_t>(serial) * 7;
        if (!repeats || n - serial < PROBE_ROWS ||
            !parallel_backend_installed()) {
            for (std::int64_t i = serial; i < n; ++i) ids[i] = one(i, s);
            return;
        }
        using Run = ValueRun<dstd::HashMap<dstd::StringView, std::int32_t>,
                             dstd::StringView>;
        const RunSplit split = split_runs(n, serial, PROBE_ROWS);
        dstd::Vector<Run> state(static_cast<std::size_t>(split.count));
        for_each_run(state, serial, n, split,
                     [&](Run& run, std::int64_t lo, std::int64_t hi) {
                         run.index.reserve(64);
                         dstd::StringView v;
                         for (std::int64_t i = lo; i < hi; ++i) {
                             const auto fresh_id =
                                 static_cast<std::int32_t>(run.keys.size());
                             if (!key_bytes(*c, i, true, false, width, v)) {
                                 ids[i] = run_null(run, i);
                                 continue;
                             }
                             auto [it, fresh] =
                                 run.index.try_emplace(v, fresh_id);
                             if (fresh) {
                                 run.keys.push_back(v);
                                 run.first.push_back(i);
                             }
                             ids[i] = it->second;
                         }
                     });
        number_runs(state, base, [&](dstd::StringView key, std::int64_t row) {
            return intern(key, row);
        });
        globalize_runs(state, ids, serial, n, split);
    }

    void fill(const dftu_series* c, std::int64_t base) {
        std::int32_t* ids = out.ids.data() + base;
        dstd::StringView s;
        if (c->is_chunked()) {
            const auto* starts =
                reinterpret_cast<const std::int64_t*>(c->data.data());
            for (std::size_t k = 0; k < c->nested.size(); ++k)
                fill(c->nested[k].series.get(), base + starts[k]);
            return;
        }
        if (c->encoding == Encoding::Dictionary && c->child()) {
            const dftu_series* dict = c->child().get();
            const auto k = static_cast<std::uint32_t>(dict->length);
            const auto* codes =
                reinterpret_cast<const std::int32_t*>(c->data.data());
            dstd::Vector<std::int32_t> entry(k, -2);
            for (std::int64_t i = 0; i < c->length; ++i) {
                const std::int64_t row = base + i;
                if (c->validity.block() &&
                    !((c->validity.data()[i >> 3] >> (i & 7)) & 1)) {
                    ids[i] = null(row);
                    continue;
                }
                const auto code = static_cast<std::uint32_t>(codes[i]);
                if (code >= k) {
                    ids[i] = null(row);
                    continue;
                }
                std::int32_t& e = entry[code];
                if (e == -2)
                    e = key_bytes(*dict, code, is_string, is_bool, width, s)
                            ? intern(s, row)
                            : null(row);
                ids[i] = e;
            }
            return;
        }
        if (c->encoding == Encoding::Flat && !is_bool && uses_table()) {
            fill_fixed(c, base);
            return;
        }
        if ((c->encoding == Encoding::Flat || c->encoding == Encoding::View) &&
            is_string) {
            fill_strings(c, base);
            return;
        }
        for (std::int64_t i = 0; i < c->length; ++i)
            ids[i] = key_bytes(*c, i, is_string, is_bool, width, s)
                         ? intern(s, base + i)
                         : null(base + i);
    }
};

// The span of an integer key column (FLAT, or a SELECTION over one) whose
// present values span less than `limit`: `lo` is the lowest value and
// `width` the ids, the null id past the range last. False for any other
// column.
template <class T>
bool range_span(const dftu_series& h, std::int64_t n, std::int64_t limit,
                KeyRange& out) {
    const FlatRows rows = flat_rows(h);
    if (!rows.base) return false;
    const T* base = reinterpret_cast<const T*>(rows.base->data.data());
    const std::int64_t* idx = rows.idx;
    const std::uint8_t* m =
        rows.base->validity.block() ? rows.base->validity.data() : nullptr;
    auto ok = [&](std::int64_t r) {
        const std::int64_t j = idx ? idx[r] : r;
        return j >= 0 && (!m || ((m[j >> 3] >> (j & 7)) & 1));
    };
    struct Span2 {
        T lo, hi;
        bool any;
    };
    // The span in unsigned arithmetic, so no signed difference overflows.
    using U = std::make_unsigned_t<T>;
    auto span_of = [](T lo, T hi) {
        return static_cast<std::uint64_t>(
            static_cast<U>(static_cast<U>(hi) - static_cast<U>(lo)));
    };
    // The rows of a sample span no more than all of them: a sample that
    // spans `limit` already shows that the column does, with no pass over it.
    {
        constexpr std::int64_t SAMPLE = 512;
        const std::int64_t stride = std::max<std::int64_t>(1, n / SAMPLE);
        Span2 s{T{}, T{}, false};
        for (std::int64_t r = 0; r < n; r += stride) {
            if (!ok(r)) continue;
            const T x = base[idx ? idx[r] : r];
            if (!s.any) s = Span2{x, x, true};
            s.lo = std::min(s.lo, x);
            s.hi = std::max(s.hi, x);
        }
        if (s.any && span_of(s.lo, s.hi) >= static_cast<std::uint64_t>(limit))
            return false;
    }
    const std::int64_t chunks = (n + 0xFFFF) >> 16;
    dstd::Vector<Span2> part(static_cast<std::size_t>(chunks),
                             Span2{T{}, T{}, false});
    // A chunk that spans `limit` alone ends the scan of the chunks after it.
    std::atomic<bool> wide{false};
    parallel_for(chunks, 1, [&](std::int64_t c0, std::int64_t c1) {
        for (std::int64_t c = c0; c < c1; ++c) {
            if (wide.load(std::memory_order_relaxed)) return;
            const std::int64_t e = std::min(n, (c + 1) << 16);
            Span2 s{T{}, T{}, false};
            const bool scan_rows = idx || m;
            if (!scan_rows) {
                T lo = base[c << 16];
                T hi = lo;
                for (std::int64_t r = c << 16; r < e; ++r) {
                    lo = std::min(lo, base[r]);
                    hi = std::max(hi, base[r]);
                }
                s = Span2{lo, hi, true};
            } else {
                for (std::int64_t r = c << 16; r < e; ++r) {
                    if (!ok(r)) continue;
                    const T x = base[idx ? idx[r] : r];
                    if (!s.any) s = Span2{x, x, true};
                    s.lo = std::min(s.lo, x);
                    s.hi = std::max(s.hi, x);
                }
            }
            part[static_cast<std::size_t>(c)] = s;
            if (s.any &&
                span_of(s.lo, s.hi) >= static_cast<std::uint64_t>(limit))
                wide.store(true, std::memory_order_relaxed);
        }
    });
    if (wide.load(std::memory_order_relaxed)) return false;
    Span2 all{T{}, T{}, false};
    for (const Span2& s : part) {
        if (!s.any) continue;
        if (!all.any) all = s;
        all.lo = std::min(all.lo, s.lo);
        all.hi = std::max(all.hi, s.hi);
    }
    const std::uint64_t span = all.any ? span_of(all.lo, all.hi) : 0;
    if (span >= static_cast<std::uint64_t>(limit)) return false;
    out.rows = rows;
    out.type = h.type;
    out.lo = static_cast<std::uint64_t>(static_cast<U>(all.lo));
    out.width = static_cast<std::size_t>(all.any ? span + 1 : 0) + 1;
    return true;
}

// An integer key column whose values span a short range: each row's id is
// its value less the minimum, a null the id past the range. False for any
// other column.
template <class T>
bool range_ids(const dftu_series& h, std::int64_t n, std::int64_t limit,
               IdVector& gid, std::size_t& width) {
    KeyRange kr;
    if (!range_span<T>(h, n, limit, kr)) return false;
    width = kr.width;
    gid.resize(static_cast<std::size_t>(n));
    const RangeIds<T> ids(kr);
    parallel_for(n, std::int64_t{1} << 16, [&](std::int64_t b, std::int64_t e) {
        std::int32_t* out = gid.data();
        if (ids.plain()) {
            for (std::int64_t r = b; r < e; ++r) out[r] = ids.plain_id(r);
            return;
        }
        for (std::int64_t r = b; r < e; ++r) out[r] = ids(r);
    });
    return true;
}

struct ShortTextHash {
    using is_avalanching = void;
    std::size_t operator()(const ShortText& k) const noexcept {
        return static_cast<std::size_t>(dstd::hash::splitmix64(
            k.a ^ dstd::hash::splitmix64(k.b ^ (k.len << 56))));
    }
};

// Ids of a string key column of short values: each chunk numbers its rows,
// then the chunks' values meet one shared table. False for a long value or
// many values over all chunks. With IDS false only `width` (a null is one
// value); with `rows`, the first row of each id, ascending.
template <bool IDS>
bool short_text_numbering(const dftu_series& h, std::int64_t n, IdVector& gid,
                          std::size_t& width,
                          dstd::Vector<std::int64_t>* rows = nullptr) {
    switch (h.type) {
        case TypeId::String:
        case TypeId::Binary:
        case TypeId::LargeString:
        case TypeId::LargeBinary:
            break;
        default:
            return false;
    }
    const std::uint8_t* views =
        h.encoding == Encoding::View ? h.data.data() : nullptr;
    if (!views && h.encoding != Encoding::Flat) return false;
    if (!all_short_text(h, n, SHORT_VIEW_BYTES)) return false;
    const std::uint8_t* m = h.validity.block() ? h.validity.data() : nullptr;
    constexpr std::int64_t CHUNK = std::int64_t{1} << 16;
    const std::int64_t chunks = (n + CHUNK - 1) / CHUNK;
    // Past this many values the serial merge of the chunks' tables costs more
    // than one split by hash. A chunk adds to the count PUBLISH values at a
    // time, so chunks with many do not wait on one counter.
    constexpr std::size_t PUBLISH = 512;
    const std::int64_t value_budget =
        std::max(3 * CHUNK / 16, std::max(CHUNK, n) / 16);
    std::atomic<std::int64_t> values_seen{0};
    struct Local {
        dstd::Vector<ShortText> keys;
        dstd::Vector<std::int64_t> rows;
        std::int32_t null_local = -1;
        dstd::Vector<std::int32_t> global;
    };
    dstd::Vector<Local> locals(static_cast<std::size_t>(chunks));
    if constexpr (IDS) gid.resize(static_cast<std::size_t>(n));
    std::atomic<bool> long_value{false};
    std::atomic<bool> many{false};
    parallel_for(chunks, 1, [&](std::int64_t c0, std::int64_t c1) {
        // A sparse table, and in front of it one slot per hash of the last
        // value seen there: a few distinct values mostly hit their slot with
        // one compare.
        dstd::HashMap<ShortText, std::int32_t, ShortTextHash> table;
        table.max_load_factor(0.25F);
        struct Slot {
            ShortText key;
            std::int32_t id;
        };
        constexpr std::size_t SLOTS = 2048;
        static_assert(sizeof(std::size_t) == 8, "the slot is the top 11 bits");
        dstd::Vector<Slot> cache(SLOTS);
        for (std::int64_t c = c0; c < c1; ++c) {
            if (long_value.load(std::memory_order_relaxed) ||
                many.load(std::memory_order_relaxed))
                return;
            Local& loc = locals[static_cast<std::size_t>(c)];
            table.clear();
            for (Slot& sl : cache) sl.id = -1;
            const std::int64_t e = std::min(n, (c + 1) * CHUNK);
            for (std::int64_t r = c * CHUNK; r < e; ++r) {
                std::int32_t id;
                if (m && !((m[r >> 3] >> (r & 7)) & 1)) {
                    if (loc.null_local < 0) {
                        loc.null_local =
                            static_cast<std::int32_t>(loc.keys.size());
                        loc.keys.push_back(ShortText{~std::uint64_t{0}, 0, 0});
                        if (rows) loc.rows.push_back(r);
                    }
                    id = loc.null_local;
                } else {
                    ShortText k;
                    if (!short_text(h, views, r, k)) {
                        long_value.store(true, std::memory_order_relaxed);
                        return;
                    }
                    const std::size_t hk = ShortTextHash{}(k);
                    Slot& sl = cache[hk >> 53];
                    if (sl.id >= 0 && sl.key == k) {
                        id = sl.id;
                    } else {
                        auto [it, fresh] = table.try_emplace(
                            k, static_cast<std::int32_t>(loc.keys.size()));
                        if (fresh) {
                            loc.keys.push_back(k);
                            if (rows) loc.rows.push_back(r);
                            if (loc.keys.size() % PUBLISH == 0 &&
                                values_seen.fetch_add(
                                    static_cast<std::int64_t>(PUBLISH),
                                    std::memory_order_relaxed) >=
                                    value_budget) {
                                many.store(true, std::memory_order_relaxed);
                                return;
                            }
                        }
                        id = it->second;
                        sl = Slot{k, id};
                    }
                }
                if constexpr (IDS) gid[static_cast<std::size_t>(r)] = id;
            }
        }
    });
    if (long_value.load() || (!IDS && many.load())) {
        gid.clear();
        return false;
    }
    if (IDS && many.load()) {
        dstd::Vector<std::int64_t> first;
        const bool keyed = partitioned_ids<KeyTable<ShortText, ShortTextHash>>(
            n,
            [&](std::int64_t r, ShortText& k) {
                if (m && !((m[r >> 3] >> (r & 7)) & 1)) {
                    k = ShortText{~std::uint64_t{0}, 0, 0};
                    return true;
                }
                return short_text(h, views, r, k);
            },
            ShortTextHash{}, gid.data(), first, false);
        if (!keyed) {
            gid.clear();
            return false;
        }
        width = first.size();
        if (rows) *rows = std::move(first);
        return true;
    }
    // The null key is the length no value has, so it meets the table too.
    dstd::HashMap<ShortText, std::int32_t, ShortTextHash> shared;
    std::size_t most = 0, all_keys = 0;
    for (const Local& loc : locals) {
        most = std::max(most, loc.keys.size());
        all_keys += loc.keys.size();
    }
    shared.reserve(std::min(all_keys, 2 * most));
    for (Local& loc : locals) {
        if constexpr (IDS) loc.global.resize(loc.keys.size());
        for (std::size_t j = 0; j < loc.keys.size(); ++j) {
            const auto placed = shared.try_emplace(
                loc.keys[j], static_cast<std::int32_t>(shared.size()));
            if constexpr (IDS) {
                loc.global[j] = placed.first->second;
                if (rows && placed.second) rows->push_back(loc.rows[j]);
            }
        }
    }
    width = shared.size();
    if constexpr (!IDS) return true;
    parallel_for(chunks, 1, [&](std::int64_t c0, std::int64_t c1) {
        for (std::int64_t c = c0; c < c1; ++c) {
            const Local& loc = locals[static_cast<std::size_t>(c)];
            const std::int64_t e = std::min(n, (c + 1) * CHUNK);
            for (std::int64_t r = c * CHUNK; r < e; ++r) {
                std::int32_t& g = gid[static_cast<std::size_t>(r)];
                g = loc.global[static_cast<std::size_t>(g)];
            }
        }
    });
    return true;
}

bool short_text_ids(const dftu_series& h, std::int64_t n, IdVector& gid,
                    std::size_t& width,
                    dstd::Vector<std::int64_t>* rows = nullptr) {
    return short_text_numbering<true>(h, n, gid, width, rows);
}

// The longest span a raw-id key column may have.
std::int64_t raw_id_limit(std::int64_t n) {
    return std::max<std::int64_t>(std::int64_t{1} << 16, n / 8);
}

// Raw ids of a long FLAT integer column (or a SELECTION over one) of a short
// range, or of a FLAT or VIEW string column of short values, below `width`;
// equal values share an id. False for any other column.
bool raw_ids(const dftu_series& c, std::int64_t n, IdVector& gid,
             std::size_t& width, dstd::Vector<std::int64_t>* rows = nullptr) {
    const std::int64_t limit = raw_id_limit(n);
    switch (c.type) {
        case TypeId::Int8:
            return range_ids<std::int8_t>(c, n, limit, gid, width);
        case TypeId::Int16:
            return range_ids<std::int16_t>(c, n, limit, gid, width);
        case TypeId::Int32:
            return range_ids<std::int32_t>(c, n, limit, gid, width);
        case TypeId::Int64:
            return range_ids<std::int64_t>(c, n, limit, gid, width);
        case TypeId::Uint8:
            return range_ids<std::uint8_t>(c, n, limit, gid, width);
        case TypeId::Uint16:
            return range_ids<std::uint16_t>(c, n, limit, gid, width);
        case TypeId::Uint32:
            return range_ids<std::uint32_t>(c, n, limit, gid, width);
        case TypeId::Uint64:
            return range_ids<std::uint64_t>(c, n, limit, gid, width);
        default:
            return short_text_ids(c, n, gid, width, rows);
    }
}

// value_ids of a long column that raw_ids takes: its raw ids put in
// first-seen order.
constexpr std::int64_t FAST_ROWS = std::int64_t{1} << 17;

bool fast_value_ids(const dftu_series& v, ValueIds& out) {
    const std::int64_t n = v.length;
    if (n < FAST_ROWS || n > std::numeric_limits<std::int32_t>::max() ||
        !parallel_backend_installed() || v.encoding == Encoding::Selection)
        return false;
    IdVector raw;
    std::size_t width = 0;
    if (!raw_ids(v, n, raw, width)) return false;
    dstd::Vector<std::int64_t> first = first_rows_of_ids(raw, width);
    dstd::Vector<std::int32_t> dense(width, -1);
    const std::uint8_t* m = v.validity.block() ? v.validity.data() : nullptr;
    out.null_id = -1;
    for (std::size_t k = 0; k < first.size(); ++k) {
        const std::int64_t r = first[k];
        dense[static_cast<std::size_t>(raw[static_cast<std::size_t>(r)])] =
            static_cast<std::int32_t>(k);
        if (m && !((m[r >> 3] >> (r & 7)) & 1))
            out.null_id = static_cast<std::int32_t>(k);
    }
    parallel_for(n, std::int64_t{1} << 16, [&](std::int64_t b, std::int64_t e) {
        for (std::int64_t r = b; r < e; ++r) {
            std::int32_t& g = raw[static_cast<std::size_t>(r)];
            g = dense[static_cast<std::size_t>(g)];
        }
    });
    out.ids = std::move(raw);
    out.first = std::move(first);
    return true;
}

// combine_value_ids over many rows, with the pair of ids as one key.
void combine_partitioned(IdVector& comb, dstd::Span<const std::int32_t> next,
                         dstd::Vector<std::int64_t>& first, bool ordered) {
    std::int32_t* ids = comb.data();
    const std::int32_t* nx = next.data();
    partitioned_ids<FixedTable>(
        static_cast<std::int64_t>(comb.size()),
        [&](std::int64_t i, std::uint64_t& k) {
            k = (static_cast<std::uint64_t>(static_cast<std::uint32_t>(ids[i]))
                 << 32) |
                static_cast<std::uint32_t>(nx[i]);
            return true;
        },
        U64Hash{}, ids, first, ordered);
}

struct U128 {
    std::uint64_t a, b;
    bool operator==(const U128& o) const { return a == o.a && b == o.b; }
};

struct U128Hash {
    std::size_t operator()(const U128& k) const noexcept {
        return static_cast<std::size_t>(
            dstd::hash::splitmix64(k.a ^ dstd::hash::splitmix64(k.b)));
    }
};

// combine_value_ids of `comb` with two or three more columns of ids at
// once, the ids of a row as one 128-bit key, dense but not in first-seen
// order.
void combine_partitioned_wide(IdVector& comb,
                              dstd::Span<const std::int32_t* const> next,
                              dstd::Vector<std::int64_t>& first) {
    std::int32_t* ids = comb.data();
    const std::int32_t* n1 = next[0];
    const std::int32_t* n2 = next[1];
    const std::int32_t* n3 = next.size() > 2 ? next[2] : nullptr;
    auto pack = [](std::int32_t hi, std::int32_t lo) {
        return (static_cast<std::uint64_t>(static_cast<std::uint32_t>(hi))
                << 32) |
               static_cast<std::uint32_t>(lo);
    };
    partitioned_ids<KeyTable<U128, U128Hash>>(
        static_cast<std::int64_t>(comb.size()),
        [&](std::int64_t i, U128& k) {
            k = U128{pack(ids[i], n1[i]), pack(n2[i], n3 ? n3[i] : 0)};
            return true;
        },
        U128Hash{}, ids, first, false);
}

}  // namespace

bool all_short_text(const dftu_series& h, std::int64_t n,
                    std::uint32_t view_bytes) {
    switch (h.type) {
        case TypeId::String:
        case TypeId::Binary:
        case TypeId::LargeString:
        case TypeId::LargeBinary:
            break;
        default:
            return false;
    }
    constexpr std::int64_t CHUNK = std::int64_t{1} << 16;
    std::atomic<bool> long_cell{false};
    auto scan = [&](auto&& over_long) {
        parallel_for(
            (n + CHUNK - 1) / CHUNK, 1, [&](std::int64_t c0, std::int64_t c1) {
                for (std::int64_t c = c0; c < c1; ++c) {
                    if (long_cell.load(std::memory_order_relaxed)) return;
                    if (over_long(c * CHUNK, std::min(n, (c + 1) * CHUNK)))
                        long_cell.store(true, std::memory_order_relaxed);
                }
            });
        return !long_cell.load();
    };
    if (h.encoding == Encoding::View) {
        if (!h.data.block()) return false;
        const std::uint8_t* views = h.data.data();
        return scan([&](std::int64_t b, std::int64_t e) {
            std::uint32_t over = 0;
            for (std::int64_t r = b; r < e; ++r) {
                std::uint32_t len;
                std::memcpy(&len, views + static_cast<std::size_t>(r) * 16, 4);
                over |= len > view_bytes;
            }
            return over != 0;
        });
    }
    if (h.encoding != Encoding::Flat || !h.offsets.block()) return false;
    auto offsets = [&](const auto* off) {
        return scan([&](std::int64_t b, std::int64_t e) {
            std::uint32_t over = 0;
            for (std::int64_t r = b; r < e; ++r)
                over |= static_cast<std::uint64_t>(off[r + 1] - off[r]) >
                        SHORT_TEXT_BYTES;
            return over != 0;
        });
    };
    return h.wide_offsets()
               ? offsets(
                     reinterpret_cast<const std::int64_t*>(h.offsets.data()))
               : offsets(
                     reinterpret_cast<const std::int32_t*>(h.offsets.data()));
}

bool short_text_distinct(const dftu_series& h, std::size_t& count) {
    if (h.length < FAST_ROWS ||
        h.length > std::numeric_limits<std::int32_t>::max() ||
        !parallel_backend_installed())
        return false;
    IdVector none;
    return short_text_numbering<false>(h, h.length, none, count);
}

void combine_value_ids(IdVector& comb, dstd::Span<const std::int32_t> next,
                       dstd::Vector<std::int64_t>& first, bool ordered) {
    constexpr std::size_t PARTITION_ROWS = std::size_t{1} << 18;
    if (comb.size() >= PARTITION_ROWS && comb.size() < (std::size_t{1} << 31) &&
        parallel_backend_installed()) {
        combine_partitioned(comb, next, first, ordered);
        return;
    }
    FixedTable table;
    table.reserve(first.size());
    first.clear();
    const std::size_t n = comb.size();
    for (std::size_t i = 0; i < n; ++i) {
        const std::uint64_t key = (static_cast<std::uint64_t>(comb[i]) << 32) |
                                  static_cast<std::uint32_t>(next[i]);
        const auto fresh_id = static_cast<std::int32_t>(first.size());
        const std::int32_t id = table.find_or_add(key, fresh_id);
        if (id < 0) {
            first.push_back(static_cast<std::int64_t>(i));
            comb[i] = fresh_id;
        } else {
            comb[i] = id;
        }
    }
}

bool value_ids(const dftu_series& v, ValueIds& out) {
    if (value_domain(v.type) == ValueDomain::None) return false;
    if (fast_value_ids(v, out)) return true;
    out.ids.assign(static_cast<std::size_t>(v.length), 0);
    out.first.clear();
    out.null_id = -1;
    const TypeId narrow = narrow_varwidth_type(v.type);
    Builder b{{},
              {},
              out,
              narrow == TypeId::String || narrow == TypeId::Binary,
              v.type == TypeId::Bool,
              v.type == TypeId::Float16 || v.type == TypeId::Float32 ||
                  v.type == TypeId::Float64,
              0};
    if (v.type == TypeId::FixedSizeBinary)
        b.width = static_cast<std::size_t>(v.fixed_size());
    else
        b.width = byte_width(v.type).value_or(0);
    b.map.reserve(64);
    b.fill(&v, 0);
    return true;
}

bool add_value_ids_column(const dftu_series& col, std::size_t c, std::int64_t n,
                          IdVector& comb, dstd::Vector<std::int64_t>& first) {
    ValueIds ids;
    value_ids(col, ids);
    // A column of values that all differ leaves nothing to tell apart.
    if (c == 0 || static_cast<std::int64_t>(ids.first.size()) == n) {
        comb = std::move(ids.ids);
        first = std::move(ids.first);
        return static_cast<std::int64_t>(first.size()) == n;
    }
    combine_value_ids(comb, ids.ids, first);
    return false;
}

dstd::Vector<std::int64_t> first_rows_of_ids(dstd::Span<const std::int32_t> gid,
                                             std::size_t groups) {
    const auto n = static_cast<std::int64_t>(gid.size());
    const auto G = static_cast<std::int64_t>(groups);
    // One table of groups per chunk, at most n cells in all.
    std::int64_t chunks = std::max<std::int64_t>(1, n >> 16);
    chunks = std::max<std::int64_t>(
        1, std::min(chunks, n / std::max<std::int64_t>(1, G)));
    if (!parallel_backend_installed()) chunks = 1;
    const std::int64_t step = (n + chunks - 1) / chunks;
    // Each chunk sets its own table, in parallel.
    Scratch<std::int32_t> seen(static_cast<std::size_t>(chunks * G));
    parallel_for(chunks, 1, [&](std::int64_t c0, std::int64_t c1) {
        for (std::int64_t c = c0; c < c1; ++c) {
            std::int32_t* f = seen.data() + c * G;
            std::fill(f, f + G, -1);
            const std::int64_t e = std::min(n, (c + 1) * step);
            for (std::int64_t r = c * step; r < e; ++r) {
                std::int32_t& x = f[gid[static_cast<std::size_t>(r)]];
                if (x < 0) x = static_cast<std::int32_t>(r);
            }
        }
    });
    // Chunks run in row order, so the first chunk that saw an id holds its
    // first row.
    dstd::Vector<std::int64_t> first;
    for (std::int64_t g = 0; g < G; ++g)
        for (std::int64_t c = 0; c < chunks; ++c) {
            const std::int32_t x = seen[static_cast<std::size_t>(c * G + g)];
            if (x < 0) continue;
            first.push_back(x);
            break;
        }
    std::sort(first.begin(), first.end());
    return first;
}

bool key_range(const dftu_series& h, std::int64_t n, std::size_t most_width,
               KeyRange& out) {
    if (n < FAST_ROWS || n > std::numeric_limits<std::int32_t>::max() ||
        !parallel_backend_installed() || most_width < 2)
        return false;
    // A span under `limit` takes span + 2 ids, the null id last.
    const std::int64_t limit =
        static_cast<std::int64_t>(std::min<std::uint64_t>(
            static_cast<std::uint64_t>(raw_id_limit(n)), most_width - 1));
    switch (h.type) {
        case TypeId::Int8:
            return range_span<std::int8_t>(h, n, limit, out);
        case TypeId::Int16:
            return range_span<std::int16_t>(h, n, limit, out);
        case TypeId::Int32:
            return range_span<std::int32_t>(h, n, limit, out);
        case TypeId::Int64:
            return range_span<std::int64_t>(h, n, limit, out);
        case TypeId::Uint8:
            return range_span<std::uint8_t>(h, n, limit, out);
        case TypeId::Uint16:
            return range_span<std::uint16_t>(h, n, limit, out);
        case TypeId::Uint32:
            return range_span<std::uint32_t>(h, n, limit, out);
        case TypeId::Uint64:
            return range_span<std::uint64_t>(h, n, limit, out);
        default:
            return false;
    }
}

bool key_group_ids(dstd::Span<const dftu_series* const> keys, std::int64_t n,
                   IdVector& gid, std::size_t& groups,
                   dstd::Vector<std::int64_t>* first_seen,
                   bool raw_only_selection) {
    if (keys.empty()) return false;
    const bool fast = n >= FAST_ROWS &&
                      n <= std::numeric_limits<std::int32_t>::max() &&
                      parallel_backend_installed();
    // A column's ids: raw ones where raw_ids takes it (no first-seen order
    // is needed to pair them), else value_ids, whose ids are dense.
    dstd::Vector<std::int64_t> first;
    auto column = [&](const dftu_series& c, IdVector& ids, std::size_t& width,
                      bool& dense) {
        if (fast) {
            dstd::Vector<std::int64_t> rows;
            if (raw_ids(c, n, ids, width, &rows)) {
                dense = !rows.empty();
                if (dense) first = std::move(rows);
                return true;
            }
        }
        // value_ids reads a selection row by row; its caller gathers it.
        if (raw_only_selection && c.encoding == Encoding::Selection)
            return false;
        ValueIds v;
        if (!value_ids(c, v)) return false;
        ids = std::move(v.ids);
        width = v.first.size();
        first = std::move(v.first);
        dense = true;
        return true;
    };
    bool dense = false;
    if (!column(*keys[0], gid, groups, dense)) return false;
    for (std::size_t k = 1; k < keys.size(); ++k) {
        // Dense ids number distinct keys, so `groups == n` means every row is
        // its own group and later columns cannot split them.
        if (dense && groups == static_cast<std::size_t>(n)) break;
        IdVector next;
        std::size_t width = 0;
        bool next_dense = false;
        if (!column(*keys[k], next, width, next_dense)) return false;
        // Few pairs: the id of a pair is its place in the product.
        if (groups * width <= static_cast<std::size_t>(n) &&
            groups * width <= static_cast<std::size_t>(
                                  std::numeric_limits<std::int32_t>::max())) {
            const std::int32_t* b = next.data();
            const auto w = static_cast<std::int32_t>(width);
            parallel_for(n, std::int64_t{1} << 16,
                         [&](std::int64_t lo, std::int64_t hi) {
                             for (std::int64_t r = lo; r < hi; ++r)
                                 gid[static_cast<std::size_t>(r)] =
                                     gid[static_cast<std::size_t>(r)] * w +
                                     b[r];
                         });
            groups *= width;
            dense = false;
            continue;
        }
        // Many pairs: up to two more columns join this pass, with no
        // product left to try once the pairs are this many.
        IdVector more[2];
        std::size_t joined = 0;
        // The split by hash ranks rows below 2^31.
        const bool split = n >= (std::int64_t{1} << 18) &&
                           n < (std::int64_t{1} << 31) &&
                           parallel_backend_installed();
        if (split)
            while (joined < 2 && k + 1 < keys.size()) {
                std::size_t w = 0;
                bool d = false;
                if (!column(*keys[k + 1], more[joined], w, d)) return false;
                ++joined;
                ++k;
            }
        if (joined == 0 && split) {
            combine_partitioned(gid, next, first, false);
        } else if (joined == 0) {
            combine_value_ids(gid, next, first);
        } else {
            const std::int32_t* cols[3] = {
                next.data(), more[0].data(),
                joined > 1 ? more[1].data() : nullptr};
            combine_partitioned_wide(
                gid, dstd::Span<const std::int32_t* const>(cols, joined + 1),
                first);
        }
        groups = first.size();
        dense = true;
    }
    if (dense && first_seen) *first_seen = std::move(first);
    return true;
}

}  // namespace dftracer::utils::dataframe
