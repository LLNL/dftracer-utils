// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/external_sort.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/agg/lower.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/internal/budget_share.h>
#include <dftracer/utils/dataframe/internal/quantile_lerp.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/bits.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstddef>
#include <limits>
#include <utility>

namespace dftracer::utils::dataframe {

namespace {
std::atomic<std::uint64_t> group_by_spills_{0};
}  // namespace

std::uint64_t lazy_internal::group_by_spills() {
    return group_by_spills_.load(std::memory_order_relaxed);
}

namespace ops {

using namespace lazy_internal;

namespace {

// A piece of fewer bytes leaves joined with the next ones.
constexpr std::size_t MIN_PIECE_BYTES = std::size_t{64} << 10;

// What a column of a piece takes to hold besides its values and its name.
constexpr std::size_t PIECE_COLUMN_BYTES = 512;

constexpr int GROUP_SPILL_MAX_DEPTH = 3;

constexpr std::size_t GROUP_SPILL_PARTS = 64;

// The least a sort of kept values holds. Its merge reads 1 KiB of each run, so
// a share of a small budget would hold too few runs.
constexpr std::uint64_t MIN_SORT_BYTES = std::uint64_t{1} << 20;

// The fewest values of a slice, whatever the room.
constexpr std::size_t MIN_SLICE = 1024;

// The sorted values read at a time.
constexpr std::size_t SORTED_BLOCK = 4096;

// A value an exact quantile keeps. `key` is its sortable_key(), NaN last.
struct KeptValue {
    std::uint32_t group;
    std::uint32_t slot;
    std::uint64_t key;
};
struct KeptOrder {
    bool operator()(const KeptValue& x, const KeptValue& y) const {
        if (x.group != y.group) return x.group < y.group;
        if (x.slot != y.slot) return x.slot < y.slot;
        return x.key < y.key;
    }
};

std::size_t kept_bytes(dstd::Span<const dstd::Vector<double>> lists) {
    std::size_t bytes = 0;
    for (const dstd::Vector<double>& values : lists)
        bytes += values.size() * sizeof(double);
    return bytes;
}

int max_depth() {
#if DFTRACER_UTILS_TEST_PROBES
    if (const int set = group_by_probe().max_depth; set >= 0) return set;
#endif
    return GROUP_SPILL_MAX_DEPTH;
}

std::uint64_t sort_bytes(std::uint64_t budget) {
#if DFTRACER_UTILS_TEST_PROBES
    if (const std::uint64_t set = group_by_probe().sort_bytes) return set;
#endif
    return std::max(budget / share::SMALL, MIN_SORT_BYTES);
}

// A part that cannot be opened stays closed, and its first write fails.
dstd::File open_part(dstd::PathView path) {
    auto file = spill::open_run_file(path, dstd::Access::Write);
    return file ? std::move(*file) : dstd::File();
}

bool close_part(dstd::File& file) {
    return file.is_open() && file.close().has_value();
}

dstd::Unexpected<dstd::Error> part_write_error() {
    return common::make_error<"group_by spill: cannot write a part file">(
        common::ErrorCode::Io);
}

// Appends a blob of `groups` groups: its length, its group count, its bytes.
dstd::Result<void> append_blob(dstd::File& out, std::uint64_t& bytes,
                               common::SpillCharge& charge,
                               dstd::StringView blob, std::size_t groups) {
    if (blob.size() > std::numeric_limits<std::uint32_t>::max())
        return common::make_error<
            "group_by spill: a part holds over 4 GiB of group states">(
            common::ErrorCode::Io);
    const auto len = static_cast<std::uint32_t>(blob.size());
    const auto ng = static_cast<std::uint32_t>(groups);
    const dstd::ByteView parts[] = {
        {reinterpret_cast<const char*>(&len), sizeof len},
        {reinterpret_cast<const char*>(&ng), sizeof ng},
        dstd::ByteView(blob)};
    coro::BlockingRegion blocking;
    if (!out.is_open() || !out.write_all_vectored_at(bytes, parts))
        return part_write_error();
    bytes += sizeof len + sizeof ng + blob.size();
    charge.add(sizeof len + sizeof ng + blob.size());
    return {};
}

#if DFTRACER_UTILS_TEST_PROBES
struct WriteCount {
    WriteCount() {
        GroupByProbe& probe = group_by_probe();
        probe.states_written.fetch_add(1);
        const std::uint64_t now = probe.writing.fetch_add(1) + 1;
        probe.most_writing = std::max(probe.most_writing.load(), now);
    }
    ~WriteCount() { group_by_probe().writing.fetch_sub(1); }
    WriteCount(const WriteCount&) = delete;
    WriteCount& operator=(const WriteCount&) = delete;
};
#endif

}  // namespace

// A spilled state is cut into hash parts, each appended to its part file as
// one blob, so equal keys from every flush end up in the same part and a
// part can later be merged in memory on its own.
dstd::Result<void> GroupByOp::spill_state(const AggState& state) {
    if (!spilled_) {
        auto dir = spill::Dir::create();
        if (!dir) return dir.error();
        dir_ = std::move(*dir);
        spilled_ = true;
        if (in_.range.step != 0) {
            const dstd::Vector<std::int64_t>& keys = state.ikey_cols.front();
            const auto [least, most] =
                std::minmax_element(keys.begin(), keys.end());
            range_.first = *least;
            range_.last =
                std::max({range_.last, *most,
                          dstd::bits::add_sat(range_.first, in_.range.width)});
        }
        group_by_spills_.fetch_add(1, std::memory_order_relaxed);
        coro::BlockingRegion blocking;
        for (std::size_t p = 0; p < GROUP_SPILL_PARTS; ++p) {
            part_paths_.push_back(dir_->run_path(dir_->next_run()));
            part_out_.push_back(open_part(part_paths_.back()));
            part_bytes_.push_back(0);
            part_spans_.emplace_back();
        }
    }
    agg_dyn_layout_add(layout_, state);
    return write_split(state, part_out_, part_bytes_, part_spans_, 0, range_);
}

// Closes the parts after the last write and lists the ones that hold groups.
dstd::Result<void> GroupByOp::close_parts() {
    coro::BlockingRegion blocking;
    for (std::size_t p = 0; p < part_out_.size(); ++p) {
        if (!close_part(part_out_[p])) return part_write_error();
        if (part_bytes_[p])
            todo_.push_back(
                {part_paths_[p], part_bytes_[p], 0, part_spans_[p]});
    }
    // The last one is merged first.
    if (in_.range.step != 0) std::reverse(todo_.begin(), todo_.end());
    return {};
}

// The groups of each part: by a salted hash of the key, or with a KeyRange by
// the place of the key in `span`. The span of a part is that of the keys it
// holds, so a gap between them, however wide, leaves no split with one part.
dstd::Vector<dstd::Vector<std::int64_t>> GroupByOp::split_groups(
    const AggState& state, std::size_t parts, int salt,
    const KeySpan& span) const {
    if (in_.range.step == 0) return agg_split_groups(state, parts, salt);
    constexpr int LEVEL_BITS = std::countr_zero(GROUP_SPILL_PARTS);
    // Unsigned, as the distance of two keys can pass INT64_MAX.
    const auto place_of = [&](std::int64_t key) {
        return (static_cast<std::uint64_t>(key) -
                static_cast<std::uint64_t>(span.first)) /
               static_cast<std::uint64_t>(in_.range.step);
    };
    const std::uint64_t count = place_of(span.last);
    const int shift =
        std::max(static_cast<int>(std::bit_width(count)) - LEVEL_BITS, 0);
    dstd::Vector<dstd::Vector<std::int64_t>> out(parts);
    const dstd::Vector<std::int64_t>& keys = state.ikey_cols.front();
    for (std::size_t g = 0; g < keys.size(); ++g) {
        const std::uint64_t place =
            keys[g] <= span.first ? 0 : std::min(place_of(keys[g]), count);
        out[place >> shift].push_back(static_cast<std::int64_t>(g));
    }
    return out;
}

dstd::Result<void> GroupByOp::write_split(const AggState& state,
                                          dstd::Vector<dstd::File>& out,
                                          dstd::Vector<std::uint64_t>& bytes,
                                          dstd::Vector<KeySpan>& spans,
                                          int salt, const KeySpan& span) const {
    if (auto merged = agg_check(state); !merged) return merged;
#if DFTRACER_UTILS_TEST_PROBES
    const WriteCount counted;
#endif
    // Each piece and its blob are made with no way to fail, so under a
    // hard cap their room is asked first: for all pieces at once, at most
    // twice the state, or, with other states still held, for one piece
    // at a time.
    const bool capped = memory::explicit_hard_cap() != 0;
    const std::size_t groups = agg_group_count(state);
    const std::size_t fixed = agg_group_bytes(state.specs);
    // A group that keeps more than `limit` bytes of values goes out in slices,
    // so no piece holds them.
    dstd::Vector<std::int64_t> large;
    std::size_t state_bytes = 0;
    std::size_t heavy = 0;
    auto lists_of = [&](std::size_t g) {
        return dstd::Span<const dstd::Vector<double>>(state.qv).subspan(
            g * state.n_qv, state.n_qv);
    };
    auto list_bytes = [&](std::size_t g) {
        std::size_t total = 0;
        for (const dstd::Vector<double>& list : lists_of(g))
            total += list.capacity() * sizeof(double);
        return total;
    };
    auto set_large = [&](std::size_t limit) {
        large.clear();
        state_bytes = agg_approx_bytes(state);
        for (std::size_t g = 0; state.has_qv && g < groups; ++g) {
            if (kept_bytes(lists_of(g)) <= limit) continue;
            large.push_back(static_cast<std::int64_t>(g));
            state_bytes -= list_bytes(g);
        }
        heavy = state_bytes -
                std::min(state_bytes, dstd::bits::mul_sat(fixed, groups));
    };
    set_large(batch_bytes());
    memory::Reservation room;
    bool each = false;
    if (capped) {
        // A cell can take its full size in a piece.
        const std::size_t need = dstd::bits::mul_sat<std::size_t>(
            2, std::max(state_bytes,
                        dstd::bits::add_sat(dstd::bits::mul_sat(fixed, groups),
                                            heavy)));
#if DFTRACER_UTILS_TEST_PROBES
        group_by_probe().split_room = need;
#endif
        room = memory::detail::current_pool().try_reserve(need);
        if (!room) {
            const std::size_t lists = groups * sizeof(std::int64_t);
            room = memory::detail::current_pool().try_reserve(lists);
            if (!room) return merge_out_of_memory(lists);
            each = true;
            // A slice can be cut to the room there is, and a piece cannot.
            if (state.has_qv) set_large(MIN_SLICE * sizeof(double));
            // A piece asks for its own keys, texts and lists.
            heavy =
                state_bytes -
                std::min(state_bytes,
                         dstd::bits::add_sat(
                             agg_cell_bytes(state),
                             dstd::bits::mul_sat(
                                 agg_udaf_group_bytes(state.specs), groups)));
        }
    }
    const std::size_t group_bytes =
        fixed + state.nkeys * (sizeof(std::int64_t) + sizeof(std::uint8_t));
    auto split = split_groups(state, out.size(), salt, span);
    if (in_.range.step != 0) {
        const dstd::Vector<std::int64_t>& keys = state.ikey_cols.front();
        for (std::size_t p = 0; p < split.size(); ++p)
            for (const std::int64_t g : split[p]) {
                const std::int64_t key = keys[static_cast<std::size_t>(g)];
                spans[p].first = std::min(spans[p].first, key);
                spans[p].last = std::max(spans[p].last, key);
            }
    }
    dstd::Vector<dstd::Vector<std::int64_t>> sliced(
        large.empty() ? 0 : split.size());
    for (std::size_t p = 0; p < sliced.size(); ++p) {
        const auto at = std::stable_partition(
            split[p].begin(), split[p].end(), [&](std::int64_t g) {
                return !std::binary_search(large.begin(), large.end(), g);
            });
        sliced[p].assign(at, split[p].end());
        split[p].erase(at, split[p].end());
    }
    // A part can get most of the groups when their keys are close, so they are
    // cut into pieces that each read back within a batch.
    struct Piece {
        std::size_t part;
        dstd::Span<const std::int64_t> groups;
        // What its texts and lists hold, with `each`.
        std::size_t own = 0;
    };
    const auto most = static_cast<std::size_t>(
        std::max<std::uint64_t>(batch_bytes() / group_bytes, 1));
    dstd::Vector<Piece> pieces;
    pieces.reserve(split.size() + groups / most);
    for (std::size_t p = 0; p < split.size(); ++p) {
        const dstd::Span<const std::int64_t> all(split[p]);
        for (std::size_t at = 0; at < all.size(); at += most)
            pieces.push_back(
                {p, all.subspan(at, std::min(most, all.size() - at))});
    }
    if (each) {
        std::size_t owned = 0;
        for (Piece& piece : pieces) {
            piece.own = agg_text_bytes(state, piece.groups);
            for (const std::int64_t g : piece.groups)
                piece.own += list_bytes(static_cast<std::size_t>(g));
            owned += piece.own;
        }
        owned += agg_text_bytes(state, large);
        heavy -= std::min(heavy, owned);
    }
    dstd::Vector<dstd::String> blobs(pieces.size());
    dstd::Vector<dstd::Optional<dstd::Error>> failed(pieces.size());
#if DFTRACER_UTILS_TEST_PROBES
    std::atomic<std::uint64_t> made{0};
#endif
    auto make_blob = [&](std::size_t p) {
        const AggStatePtr piece = agg_extract_groups(state, pieces[p].groups);
        blobs[p] = agg_serialize(*piece, true);
#if DFTRACER_UTILS_TEST_PROBES
        made.fetch_add(agg_approx_bytes(*piece) + blobs[p].capacity());
#endif
        if (dstd::Result<void> checked = agg_check(*piece); !checked)
            failed[p] = checked.error();
    };
    // Light cells and integer keys are of one size, so the bytes of a piece
    // follow from its groups, and several can be made at once.
    const bool together =
        !capped && state.light_on &&
        std::none_of(state.key_is_bytes.begin(), state.key_is_bytes.end(),
                     [](char text) { return text != 0; });
    std::size_t end = 0;
    for (std::size_t at = 0; at < pieces.size(); at = end) {
        // Pieces are made at once while they and their blobs stay within a
        // small share of the budget.
        std::size_t held = 0;
        do {
            held += pieces[end++].groups.size();
        } while (together && end < pieces.size() &&
                 2 * group_bytes * (held + pieces[end].groups.size()) <=
                     budget_ / share::SMALL);
        memory::Reservation piece_room;
        if (each) {
            // A piece holds what is its groups' own and, at most, every other
            // byte the state holds past its slots, such as one group's sketch.
            const std::size_t slots =
                fixed + GROUP_KEY_BYTES + KEY_CELL_BYTES * state.nkeys;
            const std::size_t need = dstd::bits::mul_sat<std::size_t>(
                2,
                dstd::bits::add_sat(
                    dstd::bits::mul_sat(slots, held) + pieces[at].own, heavy));
            piece_room = memory::detail::current_pool().try_reserve(need);
            if (!piece_room) return merge_out_of_memory(need);
        }
        parallel_for(static_cast<std::int64_t>(end - at), 1,
                     [&](std::int64_t b, std::int64_t e) {
                         for (std::int64_t z = b; z < e; ++z)
                             make_blob(at + static_cast<std::size_t>(z));
                     });
#if DFTRACER_UTILS_TEST_PROBES
        GroupByProbe& probe = group_by_probe();
        const std::uint64_t bytes_made = made.exchange(0);
        if (end - at > 1) {
            probe.piece_batches.fetch_add(1);
            probe.most_piece_bytes =
                std::max(probe.most_piece_bytes.load(), bytes_made);
        }
#endif
        for (std::size_t z = at; z < end; ++z) {
            if (failed[z]) return *failed[z];
            const std::size_t p = pieces[z].part;
            const dstd::String blob = std::move(blobs[z]);
            auto wrote = append_blob(out[p], bytes[p], dir_->charge(), blob,
                                     pieces[z].groups.size());
            if (!wrote) return wrote;
        }
    }
    room.release();
    for (std::size_t p = 0; p < sliced.size(); ++p)
        for (const std::int64_t g : sliced[p]) {
            const std::size_t others =
                heavy + (each ? agg_text_bytes(state, {&g, 1}) : 0);
            auto wrote = write_slices(state, g, others, out[p], bytes[p]);
            if (!wrote) return wrote;
        }
    return {};
}

// Writes group `g` as blobs of at most batch_bytes() of its kept values. The
// first one also has the rest of the group, so it merges one time. `others` is
// what the state holds past its fixed cells and the values of large groups.
dstd::Result<void> GroupByOp::write_slices(const AggState& state,
                                           std::int64_t g, std::size_t others,
                                           dstd::File& out,
                                           std::uint64_t& bytes) const {
    // Small under the hard cap, which may leave less room when it is read back.
    const std::uint64_t longest = memory::explicit_hard_cap() != 0
                                      ? std::min(batch_bytes(), MIN_SORT_BYTES)
                                      : batch_bytes();
    std::size_t most = longest / sizeof(double);
    const std::size_t fixed = agg_group_bytes(state.specs);
    bool rest = true;
#if DFTRACER_UTILS_TEST_PROBES
    group_by_probe().sliced_groups.fetch_add(1);
#endif
    for (std::size_t slot = 0; slot < state.n_qv; ++slot) {
        const std::size_t count =
            state.qv[static_cast<std::size_t>(g) * state.n_qv + slot].size();
        std::size_t end = 0;
        for (std::size_t at = 0; at < count; at = end) {
            end = std::min(at + most, count);
            memory::Reservation room;
            while (memory::explicit_hard_cap() != 0) {
                const std::size_t need = dstd::bits::mul_sat<std::size_t>(
                    2, dstd::bits::add_sat(fixed + (end - at) * sizeof(double),
                                           others));
                room = memory::detail::current_pool().try_reserve(need);
                if (room) break;
                // With no room for the slice, it and the next ones are smaller.
                if (end - at <= MIN_SLICE) return merge_out_of_memory(need);
                most = (end - at) / 2;
                end = at + most;
            }
            const AggStatePtr piece =
                agg_extract_slice(state, g, slot, at, end, rest);
            rest = false;
            const dstd::String blob = agg_serialize(*piece, true);
            if (dstd::Result<void> checked = agg_check(*piece); !checked)
                return checked;
            auto wrote = append_blob(out, bytes, dir_->charge(), blob, 1);
            if (!wrote) return wrote;
#if DFTRACER_UTILS_TEST_PROBES
            group_by_probe().slices.fetch_add(1);
#endif
        }
    }
    return {};
}

// Reads blobs in batches of about `limit` bytes, deserializes each batch
// in parallel (in turn for a UDAF that is not parallel safe) and calls
// `fn` on it until it returns false. An empty batch asks `fn` to let go of
// what it merged, as the hard cap has no room for the next blob.
template <class F>
dstd::Result<void> GroupByOp::read_batches(const Part& part,
                                           std::uint64_t limit, F&& fn) const {
    const dstd::CStringView path = part.path;
    dstd::File is;
    std::uint64_t file_size = 0;
    {
        auto opened = spill::open_run_file(path, dstd::Access::Read);
        if (!opened)
            return common::make_error<
                "group_by spill: cannot open part file {}">(
                common::ErrorCode::Io, path);
        is = std::move(*opened);
        coro::BlockingRegion blocking;
        const auto sized = is.size();
        if (!sized)
            return common::make_error<
                "group_by spill: cannot stat part file {}">(
                common::ErrorCode::Io, path);
        file_size = *sized;
        // A cut after a whole blob looks like the end of the part.
        if (file_size < part.bytes)
            return common::make_error<"group_by spill: truncated part file">(
                common::ErrorCode::Io);
    }
    std::uint64_t consumed = 0;
    dstd::Vector<dstd::String> raw;
    // The groups each blob of `raw` holds.
    dstd::Vector<std::uint32_t> raw_groups;
    std::uint64_t have = 0;
    // Returns whether to keep reading; `failed` holds an error that ended
    // the read.
    dstd::Optional<dstd::Error> failed;
    const bool capped = memory::explicit_hard_cap() != 0;
    // A UDAF without DFTU_AGG_PARALLEL_SAFE runs on one thread at a time,
    // bind and deserialize included, so its blobs are read in turn. Under
    // the hard cap they are read in turn too: each worker that loads one
    // takes heap pages of its own, which the room asked does not count.
    const bool serial = agg_specs_serial(specs_) || capped;
    const bool has_udaf =
        std::any_of(specs_.begin(), specs_.end(),
                    [](const AggSpec& sp) { return sp.op == AggOp::Udaf; });
    // An empty state that holds the bindings of the first blob, so the
    // other blobs do not bind again.
    AggStatePtr bound;
    const std::size_t group_bytes = agg_group_bytes(specs_);
    // Each blob reads back into a state of its own.
    const std::size_t state_bytes = capped ? agg_empty_bytes(specs_) : 0;
    // A dyn stat cell grows more than a dyn sketch cell when read back.
    const bool dyn_stat =
        std::any_of(in_.dyn.begin(), in_.dyn.end(),
                    [](const AggDynSpec& d) { return d.op != AggOp::Pct; });
    const std::size_t growth = dyn_stat           ? DYN_GROWTH
                               : !in_.dyn.empty() ? DYN_SKETCH_GROWTH
                                                  : DESERIALIZE_GROWTH;
    // Loads blobs [at, end) into states and hands them to `fn`. The room
    // asked for them is let go first: the heap counts the states now, and
    // `fn` asks for its own room.
    auto load_some = [&](std::size_t at, std::size_t end,
                         memory::Reservation& room) {
        dstd::Vector<AggStatePtr> states(end - at);
        dstd::Vector<dstd::Optional<dstd::Error>> bad(end - at);
        auto load = [&](std::size_t z) {
            auto state = agg_deserialize(raw[at + z], true, bound.get());
            if (state)
                states[z] = std::move(*state);
            else
                bad[z] = state.error();
            dstd::String().swap(raw[at + z]);
            return state.has_value();
        };
        std::size_t first = 0;
        if (has_udaf && !bound) {
            first = load(0) ? 1 : states.size();
            if (first == 1) bound = agg_extract_groups(*states[0], {});
        }
        if (serial) {
            for (std::size_t z = first; z < states.size(); ++z)
                if (!load(z)) break;
        } else {
            parallel_for(static_cast<std::int64_t>(states.size() - first), 1,
                         [&](std::int64_t b, std::int64_t e) {
                             for (std::int64_t j = b; j < e; ++j)
                                 load(first + static_cast<std::size_t>(j));
                         });
        }
        for (auto& b : bad)
            if (b) {
                failed = std::move(b);
                return false;
            }
        room.release();
        return fn(states);
    };
    // Room for one blob, or for its state.
    auto admit_one = [&](std::size_t bytes) {
        auto room = memory::detail::current_pool().try_reserve(bytes);
        if (room) return room;
        dstd::Vector<AggStatePtr> none;
        if (!fn(none)) return room;
        room = memory::detail::current_pool().try_reserve(bytes);
        if (!room) failed = merge_out_of_memory(bytes).error();
        return room;
    };
    // Under the hard cap the states are admitted before they are made: as
    // many blobs as the room takes, down to one, are loaded at a time.
    auto flush = [&] {
        std::size_t at = 0;
        bool more = true;
        while (more && at < raw.size()) {
            std::size_t end = raw.size();
            memory::Reservation room;
            while (capped) {
                std::size_t bytes = 0;
                std::size_t groups = 0;
                for (std::size_t z = at; z < end; ++z) {
                    bytes += raw[z].size();
                    groups += raw_groups[z];
                }
                // The first UDAF blob also makes the empty state that
                // binds the others.
                const std::size_t states =
                    end - at + (has_udaf && !bound ? 1 : 0);
                const std::size_t need = dstd::bits::add_sat(
                    dstd::bits::add_sat(
                        dstd::bits::mul_sat(bytes, growth),
                        dstd::bits::mul_sat(groups, group_bytes)),
                    dstd::bits::mul_sat(states, state_bytes));
                const bool last = end - at == 1;
                room = last ? admit_one(need)
                            : memory::detail::current_pool().try_reserve(need);
                if (room) break;
                if (last) {
                    raw.clear();
                    raw_groups.clear();
                    have = 0;
                    return false;
                }
                end = at + (end - at) / 2;
            }
            more = load_some(at, end, room);
            at = end;
        }
        raw.clear();
        raw_groups.clear();
        have = 0;
        return more;
    };
    // A blob starts with its length and its group count.
    std::uint32_t head[2] = {0, 0};
    while (true) {
        dstd::String blob;
        {
            const auto got = spill::read_full(
                is, consumed,
                {reinterpret_cast<std::uint8_t*>(head), sizeof head});
            if (!got) return dstd::Unexpected(got.error());
            if (*got == 0 && consumed == file_size) break;
            if (*got != sizeof head)
                return common::make_error<
                    "group_by spill: truncated part file">(
                    common::ErrorCode::Io);
            const std::uint32_t len = head[0];
            const std::uint64_t blob_at = consumed + sizeof head;
            consumed = blob_at;
            if (len > file_size - consumed)
                return common::make_error<"group_by spill: corrupt part file">(
                    common::ErrorCode::Io);
            consumed += len;
            // The blob is read whole, so under the hard cap its room is
            // asked first.
            memory::Reservation blob_room;
            if (capped) {
                // Blobs are read ahead while they can be loaded together.
                if (!raw.empty() &&
                    !memory::detail::current_pool().try_reserve(
                        dstd::bits::add_sat<std::size_t>(
                            len, dstd::bits::mul_sat<std::size_t>(have + len,
                                                                  growth))) &&
                    !flush()) {
                    if (failed) return *failed;
                    return {};
                }
                blob_room = admit_one(len);
                if (!blob_room) {
                    if (failed) return *failed;
                    return {};
                }
            }
            blob.assign(len, '\0');
            const auto read = spill::read_full(
                is, blob_at,
                {reinterpret_cast<std::uint8_t*>(blob.data()), len});
            if (!read) return dstd::Unexpected(read.error());
            if (*read != len)
                return common::make_error<
                    "group_by spill: truncated part file">(
                    common::ErrorCode::Io);
        }
        // The groups of a range are many and light, and take several times
        // their blob's bytes when they are read back.
        have += in_.range.step == 0
                    ? blob.size()
                    : std::max<std::size_t>(blob.size(),
                                            dstd::bits::mul_sat<std::size_t>(
                                                head[1], group_bytes));
#if DFTRACER_UTILS_TEST_PROBES
        GroupByProbe& probe = group_by_probe();
        probe.longest_blob =
            std::max<std::uint64_t>(probe.longest_blob.load(), blob.size());
#endif
        raw.push_back(std::move(blob));
        raw_groups.push_back(head[1]);
        if (have >= limit && !flush()) {
            if (failed) return *failed;
            return {};
        }
    }
    flush();
    if (failed) return *failed;
    return {};
}

AggStatePtr GroupByOp::merge_batch(AggStatePtr acc,
                                   dstd::Vector<AggStatePtr>& batch) const {
    for (const AggStatePtr& st : batch) agg_merge(*acc, *st);
    return acc;
}

std::uint64_t GroupByOp::batch_bytes() const {
    return std::max<std::uint64_t>(budget_ / share::SMALL, 1 << 16);
}

namespace {

// The rows of `pieces`, of `bytes` bytes, as one frame, or none when there is
// no room for it. The join only saves the column headers.
dstd::Optional<DataFrame> join_pieces(dstd::Span<const DataFrame> pieces,
                                      std::size_t bytes) {
    memory::Reservation room;
    if (memory::explicit_hard_cap() != 0) {
        room = memory::detail::current_pool().try_reserve(bytes);
        if (!room) return dstd::nullopt;
    }
    DataFrame out;
    out.names = pieces.front().names;
    out.columns.reserve(out.names.size());
    dstd::Vector<const Series*> chunks(pieces.size());
    for (std::size_t c = 0; c < out.names.size(); ++c) {
        for (std::size_t p = 0; p < pieces.size(); ++p)
            chunks[p] = &pieces[p].columns[c];
        auto column = concat_flat_columns(chunks);
        if (!column) return dstd::nullopt;
        out.columns.push_back(std::move(*column));
    }
    return out;
}

// Whether a join of `a` and `b` changes no value. JSON makes the text next to
// it JSON too.
bool same_types(const DataFrame& a, const DataFrame& b) {
    if (a.names != b.names || a.columns.size() != b.columns.size())
        return false;
    for (std::size_t c = 0; c < a.columns.size(); ++c)
        if (a.columns[c].data_type() != b.columns[c].data_type()) return false;
    return true;
}

}  // namespace

// Gives the groups of the next part, those of small parts as one piece.
dstd::Result<dstd::Optional<DataFrame>> GroupByOp::next_piece(
    std::int64_t rows) {
    if (ready_.empty()) queue_pieces(rows);
    if (ready_.empty()) return dstd::Optional<DataFrame>{};
    dstd::Result<DataFrame> piece = std::move(ready_.front());
    ready_.pop_front();
    if (!piece) return piece.error();
    return dstd::Optional<DataFrame>(std::move(*piece));
}

// Queues the groups of small parts up to the first part that cannot join them,
// which is large, of other column types or an error, and then that one. It
// stops once they hold `rows` groups.
void GroupByOp::queue_pieces(std::int64_t rows) {
    dstd::Vector<DataFrame> small;
    dstd::Optional<dstd::Result<DataFrame>> last;
    std::size_t bytes = 0;
    std::int64_t held = 0;
    while (!last && bytes < MIN_PIECE_BYTES && held < rows) {
        auto piece = merge_next();
        if (!piece) {
            last.emplace(piece.error());
            break;
        }
        if (!*piece) break;
        const std::size_t size = spill::columns_bytes((*piece)->columns);
        if (size >= MIN_PIECE_BYTES) {
            last.emplace(std::move(**piece));
            break;
        }
        held += (*piece)->num_rows();
        bytes += size + (*piece)->columns.size() * PIECE_COLUMN_BYTES;
        for (const auto& name : (*piece)->names) bytes += name.size();
        small.push_back(std::move(**piece));
        // Such as a dyn column that has another type in this part.
        if (small.size() > 1 && !same_types(small.front(), small.back())) {
            last.emplace(std::move(small.back()));
            small.pop_back();
        }
    }
    dstd::Optional<DataFrame> joined;
    if (small.size() > 1) joined = join_pieces(small, bytes);
    if (joined)
        ready_.emplace_back(std::move(*joined));
    else
        for (DataFrame& piece : small) ready_.emplace_back(std::move(piece));
    if (last) ready_.push_back(std::move(*last));
}

// A part whose merged state does not fit the budget is split again by a salted
// hash, so the same keys spread over new parts. Blobs are folded into one state
// first, so the pieces written are as large as a flush. A split that fails
// removes the part files it made.
dstd::Result<void> GroupByOp::split_part(const Part& part) {
    dstd::Vector<dstd::Path> paths;
    dstd::Vector<dstd::File> out;
    const std::size_t todo_before = todo_.size();
    dstd::Result<void> split = split_part_into(part, paths, out);
    if (!split) {
        todo_.erase(todo_.begin() + static_cast<std::ptrdiff_t>(todo_before),
                    todo_.end());
        out.clear();
        for (const dstd::Path& p : paths) dir_->remove_run(p.view());
    }
    return split;
}

dstd::Result<void> GroupByOp::split_part_into(const Part& part,
                                              dstd::Vector<dstd::Path>& paths,
                                              dstd::Vector<dstd::File>& out) {
    dstd::Vector<std::uint64_t> bytes(GROUP_SPILL_PARTS, 0);
    dstd::Vector<KeySpan> spans(GROUP_SPILL_PARTS);
    for (std::size_t p = 0; p < GROUP_SPILL_PARTS; ++p) {
        paths.push_back(dir_->run_path(dir_->next_run()));
        out.push_back(open_part(paths.back()));
    }
    AggStatePtr acc = agg_new(specs_, in_.dyn);
    auto write_acc = [&]() -> dstd::Result<void> {
        // As in spill(), the write needs the room the governor holds.
        if (memory::explicit_hard_cap() != 0) gov_.spilled(0);
        auto split =
            write_split(*acc, out, bytes, spans, part.depth + 1, part.span);
        if (!split) return split;
        acc = agg_new(specs_, in_.dyn);
        gov_.spilled(0);
        return {};
    };
    dstd::Optional<dstd::Error> write_failed;
    auto read = read_batches(
        part, batch_bytes(), [&](dstd::Vector<AggStatePtr>& batch) {
            if (batch.empty()) {
                if (agg_group_count(*acc) == 0) return true;
                auto split = write_acc();
                if (!split) write_failed = split.error();
                return split.has_value();
            }
            // With no room under the hard cap to merge the batch, the
            // state so far is written first; with none even then, each
            // state of the batch is split on its own, unmerged.
            std::size_t batch_held = 0;
            std::size_t batch_growth = 0;
            for (const AggStatePtr& st : batch) {
                batch_held += agg_approx_bytes(*st);
                batch_growth = dstd::bits::add_sat(
                    batch_growth, agg_sketch_growth_bytes(*st));
            }
            memory::Reservation room;
            if (!admit_merge(room, agg_approx_bytes(*acc) + batch_held,
                             dstd::bits::add_sat(agg_sketch_growth_bytes(*acc),
                                                 batch_growth))) {
                if (agg_group_count(*acc) > 0) {
                    if (auto split = write_acc(); !split) {
                        write_failed = split.error();
                        return false;
                    }
                }
                if (!admit_merge(room, batch_held, batch_growth)) {
                    for (const AggStatePtr& st : batch) {
                        auto split = write_split(*st, out, bytes, spans,
                                                 part.depth + 1, part.span);
                        if (!split) {
                            write_failed = split.error();
                            return false;
                        }
                    }
                    gov_.spilled(0);
                    return true;
                }
            }
            acc = merge_batch(std::move(acc), batch);
            // The merge is done, so its room is free for the split.
            room.release();
            const std::uint64_t held = agg_approx_bytes(*acc);
            if (held > budget_ / share::SPILL_STATE ||
                (has_cap(budget_) && gov_.check(held) != 0)) {
                if (auto split = write_acc(); !split) {
                    write_failed = split.error();
                    return false;
                }
            }
            return true;
        });
    if (write_failed) return *write_failed;
    if (!read) return read;
    if (dstd::Result<void> checked = agg_check(*acc); !checked) return checked;
    if (agg_group_count(*acc) > 0)
        if (auto split = write_acc(); !split) return split;
    coro::BlockingRegion blocking;
    const auto before = static_cast<std::ptrdiff_t>(todo_.size());
    for (std::size_t p = 0; p < out.size(); ++p) {
        if (!close_part(out[p])) return part_write_error();
        if (bytes[p])
            todo_.push_back({paths[p], bytes[p], part.depth + 1, spans[p]});
    }
    if (in_.range.step != 0) std::reverse(todo_.begin() + before, todo_.end());
    dir_->remove_run(part.path);
    return {};
}

// The groups of a merged part. With dyn columns every part finalizes under the
// union of the names the flushed states held, noted as they were written.
dstd::Result<DataFrame> GroupByOp::finalize_part(const AggState& merged) const {
    DataFrame r = in_.dyn.empty() ? agg_finalize(merged, in_.keys)
                                  : agg_finalize(merged, in_.keys, layout_);
    if (dstd::Result<void> checked = agg_check(merged); !checked)
        return checked.error();
    flatten(r);
    return r;
}

// Merges a part a blob at a time. The kept values go from the merged state to
// a sort on disk, and each group's quantiles are read from the sorted values.
dstd::Result<DataFrame> GroupByOp::merge_sorted(const Part& part) {
    using Sorter = common::ExternalSorter<KeptValue, KeptOrder>;
    const bool capped = memory::explicit_hard_cap() != 0;
    std::uint64_t share = sort_bytes(budget_);
    // The cap may leave less room than its share, so the sort takes less, down
    // to what merges the runs of the part. A record is two values long.
    while (capped && share / 2 >= MIN_SORT_BYTES &&
           Sorter::merge_fits(2 * part.bytes, share / 2) &&
           !memory::detail::current_pool().try_reserve(4 * share))
        share /= 2;
    Sorter sorter({}, share);
    AggStatePtr merged = agg_new(specs_, in_.dyn);
    const std::size_t slots = merged->n_qv;
    // How many values each group has in each slot.
    dstd::Vector<std::size_t> counts;
    auto take = [&](const AggState& st) -> dstd::Result<void> {
        memory::Reservation room;
        if (capped) {
            const std::size_t values = kept_bytes(st.qv);
            const std::size_t others =
                agg_approx_bytes(*merged) + agg_approx_bytes(st) - values;
            // The sort's buffer doubles until its first run is out.
            const std::size_t buffer = sorter.runs() == 0 ? 2 * share : 0;
            const std::size_t need = dstd::bits::add_sat(
                merge_room_bytes(others, dstd::bits::add_sat(
                                             agg_sketch_growth_bytes(*merged),
                                             agg_sketch_growth_bytes(st))),
                values + buffer);
            room = memory::detail::current_pool().try_reserve(need);
            if (!room) return merge_out_of_memory(need);
        }
        agg_merge(*merged, st);
        counts.resize(merged->qv.size());
        for (std::size_t i = 0; i < counts.size(); ++i) {
            dstd::Vector<double> values = std::move(merged->qv[i]);
            for (const double v : values) {
                auto added = sorter.add({static_cast<std::uint32_t>(i / slots),
                                         static_cast<std::uint32_t>(i % slots),
                                         sortable_key(v)});
                if (!added) return added;
            }
            counts[i] += values.size();
        }
        if (!sorter.merge_fits())
            return dstd::Unexpected(
                dstd::Error::from_format<"group by: no memory to merge {} "
                                         "sorted runs in {} bytes">(
                    dstd::Condition::OutOfMemory, sorter.runs(), share));
        if (has_cap(budget_) && !capped)
            gov_.check(agg_approx_bytes(*merged) + share, 0);
        return {};
    };
    dstd::Optional<dstd::Error> failed;
    auto read = read_batches(part, 1, [&](dstd::Vector<AggStatePtr>& batch) {
        for (AggStatePtr& st : batch) {
            auto taken = take(*st);
            st.reset();
            if (taken) continue;
            failed = taken.error();
            return false;
        }
        return true;
    });
    if (failed) return *failed;
    if (!read) return read.error();
    dir_->remove_run(part.path);

    memory::Reservation sort_room;
    if (capped) {
        sort_room = memory::detail::current_pool().try_reserve(share);
        if (!sort_room) return merge_out_of_memory(share);
    }
    memory::Reservation out_room;
    if (!admit_finalize(out_room, *merged))
        return merge_out_of_memory(dstd::bits::mul_sat<std::size_t>(
            FINALIZE_COPIES, agg_approx_bytes(*merged)));
    auto out = finalize_part(*merged);
    if (!out) return out;

    dstd::Vector<KeptValue> records(SORTED_BLOCK);
    dstd::Vector<double> values(SORTED_BLOCK);
    std::size_t left = 0;
    auto next = [&]() -> dstd::Result<dstd::Span<const double>> {
        auto got = sorter.next(dstd::Span<KeptValue>(
            records.data(), std::min(left, records.size())));
        if (!got) return dstd::Unexpected(got.error());
        left -= *got;
        for (std::size_t i = 0; i < *got; ++i)
            values[i] = key_value(records[i].key);
        return dstd::Span<const double>(values.data(), *got);
    };
    const auto groups = static_cast<std::size_t>(agg_group_count(*merged));
    dstd::Vector<dstd::Vector<double>> cells(specs_.size());
    dstd::Vector<dstd::Vector<std::uint8_t>> valid(specs_.size());
    for (std::size_t s = 0; s < specs_.size(); ++s) {
        if (merged->spec_qv[s] < 0) continue;
        cells[s].resize(groups);
        valid[s].resize((groups + 7) / 8);
    }
    dstd::Vector<dstd::Optional<double>> row(specs_.size());
    for (std::size_t g = 0; g < groups; ++g) {
        std::fill(row.begin(), row.end(), dstd::nullopt);
        for (std::size_t slot = 0; slot < slots; ++slot) {
            left = counts[g * slots + slot];
            if (left == 0) continue;
            auto done = agg_finalize_sorted(*merged, slot, left, next, row);
            if (!done) return done.error();
        }
        for (std::size_t s = 0; s < row.size(); ++s) {
            if (!row[s]) continue;
            cells[s][g] = *row[s];
            valid[s][g >> 3] |= static_cast<std::uint8_t>(1U << (g & 7));
        }
    }
    for (std::size_t s = 0; s < specs_.size(); ++s)
        if (merged->spec_qv[s] >= 0)
            out->columns[in_.keys.size() + s] = Series::flat_f64(
                cells[s].data(), static_cast<std::int64_t>(groups),
                valid[s].data());
    gov_.spilled(0);
#if DFTRACER_UTILS_TEST_PROBES
    group_by_probe().sorted_parts.fetch_add(1);
    group_by_probe().sorted_runs.fetch_add(sorter.runs());
#endif
    return out;
}

// Merges one part of the spill at a time and emits its groups.
dstd::Result<dstd::Optional<DataFrame>> GroupByOp::merge_next() {
    const auto sorted =
        [&](const Part& part) -> dstd::Result<dstd::Optional<DataFrame>> {
        auto out = merge_sorted(part);
        if (!out) return out.error();
        return dstd::Optional<DataFrame>(std::move(*out));
    };
    while (true) {
        // The groups of the part before have left.
        gov_.spilled(0);
        if (todo_.empty()) return dstd::Optional<DataFrame>{};
        const Part part = std::move(todo_.back());
        todo_.pop_back();
        AggStatePtr merged = agg_new(specs_, in_.dyn);
        const bool splits = part.depth < max_depth();
        const bool sorts = !splits && merged->has_qv;
        // Values of fewer bytes than their sort holds merge in memory.
        const std::uint64_t least = sorts ? sort_bytes(budget_) : 0;
        bool too_big = false;
        dstd::Optional<std::size_t> no_room;
        auto read = read_batches(
            part, batch_bytes(), [&](dstd::Vector<AggStatePtr>& batch) {
                if (batch.empty()) {
                    too_big = splits || sorts;
                    return !too_big;
                }
                // With no room under the hard cap to merge the batch,
                // the part splits again or sorts its values, as a merged
                // state past the budget does.
                std::size_t merging = agg_approx_bytes(*merged);
                std::size_t growth = agg_sketch_growth_bytes(*merged);
                for (const AggStatePtr& st : batch) {
                    merging += agg_approx_bytes(*st);
                    growth = dstd::bits::add_sat(growth,
                                                 agg_sketch_growth_bytes(*st));
                }
                memory::Reservation room;
                if (!admit_merge(room, merging, growth)) {
                    too_big = splits || sorts;
                    if (!too_big) no_room = merge_room_bytes(merging, growth);
                    return false;
                }
                merged = merge_batch(std::move(merged), batch);
                const std::uint64_t held = agg_approx_bytes(*merged);
                too_big = (splits || (sorts && held > least)) &&
                          (held > budget_ ||
                           (has_cap(budget_) && gov_.check(held) != 0));
                return !too_big;
            });
        if (!read) return read.error();
        if (no_room) return merge_out_of_memory(*no_room);
        if (too_big) {
            merged.reset();
            gov_.spilled(0);
            if (sorts) return sorted(part);
            auto split = split_part(part);
            if (!split) return split.error();
            continue;
        }
        gov_.settle();
        if (agg_group_count(*merged) == 0) continue;
        memory::Reservation out_room;
        if (!admit_finalize(out_room, *merged)) {
            const std::size_t need = dstd::bits::mul_sat<std::size_t>(
                FINALIZE_COPIES, agg_approx_bytes(*merged));
            if (!splits && !sorts) return merge_out_of_memory(need);
            merged.reset();
            if (sorts) return sorted(part);
            auto split = split_part(part);
            if (!split) return split.error();
            continue;
        }
        auto r = finalize_part(*merged);
        if (!r) return r.error();
        return dstd::Optional<DataFrame>(std::move(*r));
    }
}

}  // namespace ops

}  // namespace dftracer::utils::dataframe
