// SPDX-License-Identifier: MIT
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/agg/lower.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/internal/budget_share.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/bits.h>

#include <algorithm>
#include <atomic>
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
        group_by_spills_.fetch_add(1, std::memory_order_relaxed);
        coro::BlockingRegion blocking;
        for (std::size_t p = 0; p < GROUP_SPILL_PARTS; ++p) {
            part_paths_.push_back(dir_->run_path(dir_->next_run()));
            part_out_.push_back(open_part(part_paths_.back()));
            part_bytes_.push_back(0);
        }
    }
    agg_dyn_layout_add(layout_, state);
    return write_split(state, part_out_, part_bytes_, 0);
}

// Closes the parts after the last write and lists the ones that hold groups.
dstd::Result<void> GroupByOp::close_parts() {
    coro::BlockingRegion blocking;
    for (std::size_t p = 0; p < part_out_.size(); ++p) {
        if (!close_part(part_out_[p])) return part_write_error();
        if (part_bytes_[p])
            todo_.push_back({part_paths_[p], part_bytes_[p], 0});
    }
    return {};
}

dstd::Result<void> GroupByOp::write_split(const AggState& state,
                                          dstd::Vector<dstd::File>& out,
                                          dstd::Vector<std::uint64_t>& bytes,
                                          int salt) const {
    if (auto merged = agg_check(state); !merged) return merged;
#if DFTRACER_UTILS_TEST_PROBES
    const WriteCount counted;
#endif
    // Each piece and its blob are made with no way to fail, so under a
    // hard cap their room is asked first: for all pieces at once, at most
    // twice the state, or, with other states still held, for one piece
    // at a time.
    const bool capped = memory::explicit_hard_cap() != 0;
    const std::size_t state_bytes = agg_approx_bytes(state);
    const std::size_t groups = agg_group_count(state);
    const std::size_t fixed = agg_group_bytes(state.specs);
    const std::size_t heavy =
        state_bytes - std::min(state_bytes, dstd::bits::mul_sat(fixed, groups));
    memory::Reservation room;
    bool each = false;
    if (capped) {
        // The first piece makes each cell of the state its full size.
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
        }
    }
    const auto split = agg_split_groups(state, out.size(), salt);
    dstd::Vector<dstd::String> blobs(split.size());
    dstd::Vector<dstd::Optional<dstd::Error>> failed(split.size());
#if DFTRACER_UTILS_TEST_PROBES
    std::atomic<std::uint64_t> made{0};
#endif
    auto make_blob = [&](std::size_t p) {
        if (split[p].empty()) return;
        const AggStatePtr piece = agg_extract_groups(state, split[p]);
        blobs[p] = agg_serialize(*piece, true);
#if DFTRACER_UTILS_TEST_PROBES
        made.fetch_add(agg_approx_bytes(*piece) + blobs[p].capacity());
#endif
        if (dstd::Result<void> checked = agg_check(*piece); !checked)
            failed[p] = checked.error();
    };
    // With `each`, a piece asks for its own keys, texts and lists, and for
    // every other byte the state holds past its slots, such as one group's
    // sketch.
    dstd::Vector<std::size_t> own(each ? split.size() : 0);
    std::size_t others =
        state_bytes -
        std::min(state_bytes,
                 dstd::bits::add_sat(
                     agg_cell_bytes(state),
                     dstd::bits::mul_sat(agg_udaf_group_bytes(state.specs),
                                         groups)));
    for (std::size_t p = 0; p < own.size(); ++p) {
        own[p] = agg_text_bytes(state, split[p]);
        for (const std::int64_t g : split[p])
            for (std::size_t q = 0; q < state.n_qv; ++q)
                own[p] += state.qv[static_cast<std::size_t>(g) * state.n_qv + q]
                              .capacity() *
                          sizeof(double);
        others -= std::min(others, own[p]);
    }
    // Light cells and integer keys are of one size, so the bytes of a piece
    // follow from its groups, and several can be made at once. The threads that
    // copy the groups must not settle the state.
    const bool together =
        !capped && state.light_on &&
        std::none_of(state.key_is_bytes.begin(), state.key_is_bytes.end(),
                     [](char text) { return text != 0; });
    const std::size_t group_bytes =
        fixed + state.nkeys * (sizeof(std::int64_t) + sizeof(std::uint8_t));
    if (together) settled(state);
    std::size_t end = 0;
    for (std::size_t at = 0; at < split.size(); at = end) {
        // Pieces are made at once while they and their blobs stay within a
        // small share of the budget.
        std::size_t held = 0;
        do {
            held += split[end++].size();
        } while (together && end < split.size() &&
                 2 * group_bytes * (held + split[end].size()) <=
                     budget_ / share::SMALL);
        memory::Reservation piece_room;
        if (each && held > 0) {
            // A piece holds its groups' fixed slots and, at most, every
            // byte that is its own or no group's.
            const std::size_t slots =
                fixed + GROUP_KEY_BYTES + KEY_CELL_BYTES * state.nkeys;
            const std::size_t need = dstd::bits::mul_sat<std::size_t>(
                2, dstd::bits::add_sat(
                       dstd::bits::mul_sat(slots, held) + own[at], others));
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
        for (std::size_t p = at; p < end; ++p) {
            if (failed[p]) return *failed[p];
            if (split[p].empty()) continue;
            const dstd::String blob = std::move(blobs[p]);
            if (blob.size() > std::numeric_limits<std::uint32_t>::max())
                return common::make_error<
                    "group_by spill: a part holds over 4 GiB of group "
                    "states">(common::ErrorCode::Io);
            // A blob is its length, its group count and its bytes.
            const auto len = static_cast<std::uint32_t>(blob.size());
            const auto ng = static_cast<std::uint32_t>(split[p].size());
            const dstd::ByteView parts[] = {
                {reinterpret_cast<const char*>(&len), sizeof len},
                {reinterpret_cast<const char*>(&ng), sizeof ng},
                dstd::ByteView(blob)};
            coro::BlockingRegion blocking;
            if (!out[p].is_open() ||
                !out[p].write_all_vectored_at(bytes[p], parts))
                return part_write_error();
            bytes[p] += sizeof len + sizeof ng + blob.size();
            dir_->charge().add(sizeof len + sizeof ng + blob.size());
        }
    }
    return {};
}

// Reads blobs in batches of about `limit` bytes, deserializes each batch
// in parallel (in turn for a UDAF that is not parallel safe) and calls
// `fn` on it until it returns false.
template <class F>
dstd::Result<void> GroupByOp::read_batches(dstd::CStringView path,
                                           std::uint64_t limit, F&& fn) const {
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
    const std::size_t group_bytes = capped ? agg_group_bytes(specs_) : 0;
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
                room = memory::detail::current_pool().try_reserve(need);
                if (room) break;
                if (end - at == 1) {
                    failed = merge_out_of_memory(need).error();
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
            if (*got == 0) break;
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
                blob_room = memory::detail::current_pool().try_reserve(len);
                if (!blob_room) return merge_out_of_memory(len);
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
        have += blob.size();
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
    for (std::size_t p = 0; p < GROUP_SPILL_PARTS; ++p) {
        paths.push_back(dir_->run_path(dir_->next_run()));
        out.push_back(open_part(paths.back()));
    }
    AggStatePtr acc = agg_new(specs_, in_.dyn);
    dstd::Optional<dstd::Error> write_failed;
    auto read = read_batches(
        part.path, batch_bytes(), [&](dstd::Vector<AggStatePtr>& batch) {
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
                    auto split = write_split(*acc, out, bytes, part.depth + 1);
                    if (!split) {
                        write_failed = split.error();
                        return false;
                    }
                    acc = agg_new(specs_, in_.dyn);
                    gov_.spilled(0);
                }
                if (!admit_merge(room, batch_held, batch_growth)) {
                    for (const AggStatePtr& st : batch) {
                        auto split =
                            write_split(*st, out, bytes, part.depth + 1);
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
                auto split = write_split(*acc, out, bytes, part.depth + 1);
                if (!split) {
                    write_failed = split.error();
                    return false;
                }
                acc = agg_new(specs_, in_.dyn);
                gov_.spilled(0);
            }
            return true;
        });
    if (write_failed) return *write_failed;
    if (!read) return read;
    if (dstd::Result<void> checked = agg_check(*acc); !checked) return checked;
    if (agg_group_count(*acc) > 0) {
        auto split = write_split(*acc, out, bytes, part.depth + 1);
        if (!split) return split;
    }
    coro::BlockingRegion blocking;
    for (std::size_t p = 0; p < out.size(); ++p) {
        if (!close_part(out[p])) return part_write_error();
        if (bytes[p]) todo_.push_back({paths[p], bytes[p], part.depth + 1});
    }
    dir_->remove_run(part.path);
    return {};
}

// Merges one part of the spill at a time and emits its groups. With dyn
// columns every part finalizes under the union of the names the flushed
// states held, noted as they were written.
dstd::Result<dstd::Optional<DataFrame>> GroupByOp::merge_next() {
    while (true) {
        if (todo_.empty()) return dstd::Optional<DataFrame>{};
        const Part part = std::move(todo_.back());
        todo_.pop_back();
        AggStatePtr merged = agg_new(specs_, in_.dyn);
        bool too_big = false;
        dstd::Optional<std::size_t> no_room;
        auto read = read_batches(
            part.path, batch_bytes(), [&](dstd::Vector<AggStatePtr>& batch) {
                // With no room under the hard cap to merge the batch,
                // the part splits again, as a merged state past the
                // budget does.
                std::size_t merging = agg_approx_bytes(*merged);
                std::size_t growth = agg_sketch_growth_bytes(*merged);
                for (const AggStatePtr& st : batch) {
                    merging += agg_approx_bytes(*st);
                    growth = dstd::bits::add_sat(growth,
                                                 agg_sketch_growth_bytes(*st));
                }
                memory::Reservation room;
                if (!admit_merge(room, merging, growth)) {
                    too_big = part.depth < GROUP_SPILL_MAX_DEPTH;
                    if (!too_big) no_room = merge_room_bytes(merging, growth);
                    return false;
                }
                merged = merge_batch(std::move(merged), batch);
                const std::uint64_t held = agg_approx_bytes(*merged);
                too_big = part.depth < GROUP_SPILL_MAX_DEPTH &&
                          (held > budget_ ||
                           (has_cap(budget_) && gov_.check(held) != 0));
                return !too_big;
            });
        if (!read) return read.error();
        if (no_room) return merge_out_of_memory(*no_room);
        if (too_big) {
            merged.reset();
            gov_.spilled(0);
            auto split = split_part(part);
            if (!split) return split.error();
            continue;
        }
        if (agg_group_count(*merged) == 0) continue;
        memory::Reservation out_room;
        if (!admit_finalize(out_room, *merged)) {
            const std::size_t need = dstd::bits::mul_sat<std::size_t>(
                FINALIZE_COPIES, agg_approx_bytes(*merged));
            if (part.depth >= GROUP_SPILL_MAX_DEPTH)
                return merge_out_of_memory(need);
            merged.reset();
            auto split = split_part(part);
            if (!split) return split.error();
            continue;
        }
        DataFrame r = in_.dyn.empty()
                          ? agg_finalize(*merged, in_.keys)
                          : agg_finalize(*merged, in_.keys, layout_);
        if (dstd::Result<void> checked = agg_check(*merged); !checked)
            return checked.error();
        flatten(r);
        return dstd::Optional<DataFrame>(std::move(r));
    }
}

}  // namespace ops

}  // namespace dftracer::utils::dataframe
