// SPDX-License-Identifier: MIT
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/agg/lower.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/governor.h>
#include <dftracer/utils/dataframe/internal/wrapping.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <iterator>

namespace dftracer::utils::dataframe {

using namespace lazy_internal;

namespace {

std::atomic<std::uint64_t> group_by_spills_{0};

// The key index a window adds beside its state's arrays: its key, the hash
// entry and bucket, the chain link and its first row.
constexpr std::size_t WINDOW_INDEX_BYTES = 6 * sizeof(std::int64_t);

// Ops whose state is a few running numbers.
constexpr AggOp MOMENT_OPS[] = {
    AggOp::Count, AggOp::Sum,   AggOp::Min,          AggOp::Max,
    AggOp::Mean,  AggOp::Var,   AggOp::Std,          AggOp::Skew,
    AggOp::Kurt,  AggOp::SumSq, AggOp::SkewUnbiased, AggOp::KurtUnbiased,
    AggOp::Prod,
};

// Ops whose state is a fixed sketch, bin array or word.
constexpr AggOp SKETCH_OPS[] = {AggOp::Pct, AggOp::Hist, AggOp::SketchQuantile,
                                AggOp::CountValid, AggOp::BitOr};

template <std::size_t N>
bool listed(const AggOp (&ops)[N], AggOp op) {
    return std::find(std::begin(ops), std::end(ops), op) != std::end(ops);
}

// Whether a state of these specs keeps a copy of the values it folds, such
// as a first, a list or an exact quantile, not only numbers it sums up. The
// co-moment and occupancy ops read a second column but keep fixed slots.
bool keeps_values(dstd::Span<const AggSpec> specs) {
    return std::any_of(specs.begin(), specs.end(), [](const AggSpec& sp) {
        const AggOp op = sp.op;
        const bool fixed = listed(MOMENT_OPS, op) || listed(SKETCH_OPS, op) ||
                           agg_is_bitwise(op) ||
                           (agg_uses_by_col(op) && !agg_uses_raw_value(op));
        return !fixed;
    });
}

// A budget no larger than the hard cap, so a batch is cut to fit under it.
std::uint64_t within_hard_cap(std::uint64_t budget) {
    const std::uint64_t cap = memory::explicit_hard_cap();
    if (cap == 0) return budget;
    return has_cap(budget) ? std::min(budget, cap) : cap;
}

constexpr int GROUP_SPILL_MAX_DEPTH = 3;

// The output a state finalizes to, and the copy to_morsel may make of it,
// each at most about the state's size.
constexpr std::size_t FINALIZE_COPIES = 2;

constexpr std::size_t GROUP_SPILL_PARTS = 64;

constexpr std::int64_t FIRST_SLICE_ROWS = 1024;

// The rows of `in` in slices of at most `cap` rows, counting the rows taken,
// so a group-by whose state grows fast per row (many dyn names) is checked
// against its budget before one morsel has outgrown it.
class SlicedRows : public Cursor {
   public:
    SlicedRows(Cursor& in, const std::int64_t& cap, std::int64_t& taken)
        : in_(in), cap_(cap), taken_(taken) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        auto fill_task = feed_.fill(in_, max_rows);
        const auto fill_ok = co_await std::move(fill_task).or_fail();
        if (!fill_ok) co_return MorselResult(dstd::nullopt);
        auto m = feed_.try_take(std::min(max_rows, cap_));
        if (!m) co_return m.error();
        taken_ += m->rows;
        co_return MorselResult(std::move(*m));
    }

   private:
    Cursor& in_;
    const std::int64_t& cap_;
    std::int64_t& taken_;
    MorselFeed feed_;
};

// One run: single-group AggState blobs (agg_extract_group + agg_serialize),
// length-prefixed, in ascending composite-key order (agg_sort_groups). The
// on-disk unit a bounded k-way merge reads back one group at a time.
// Streaming group-by: fold every morsel into one mergeable AggState. While the
// state stays under half the budget the result is that one state, finalized
// directly. Past it, the state is cut by a hash of the group key into
// GROUP_SPILL_PARTS part files and a fresh state starts, so every flush of a
// key lands in the same part; each part is then merged in memory on its own
// (split again by a salted hash when its merged state still exceeds the
// budget) and its groups are emitted, at most max_rows per call.
class GroupByCursor : public Cursor {
   public:
    GroupByCursor(dstd::UniquePtr<Cursor> in, dstd::Vector<dstd::String> sch,
                  dstd::Vector<dstd::String> keys, dstd::Vector<GroupAgg> aggs,
                  std::uint64_t budget, dstd::Vector<AggDynSpec> dyn = {},
                  dstd::String dyn_prefix = {}, TypedInput typed = {})
        : in_(std::move(in)),
          sch_(std::move(sch)),
          keys_(std::move(keys)),
          aggs_(std::move(aggs)),
          budget_(within_hard_cap(budget)),
          dyn_specs_(std::move(dyn)),
          dyn_prefix_(std::move(dyn_prefix)),
          typed_(std::move(typed)) {}

    dstd::Optional<dstd::Vector<dstd::String>> out_names() const override {
        return out_names_;
    }

    std::uint64_t resident_bytes() const override { return gov_.reserved(); }

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (!built_) {
            auto building = build(max_rows);
            auto built = co_await std::move(building);
            if (!built) co_return built.error();
        }
        if (!spilled_) {
            if (!done_) {
                done_ = true;
                chunks_.set(std::move(result_));
            }
            if (chunks_.empty()) co_return MorselResult(dstd::nullopt);
            co_return MorselResult(
                chunks_.next(max_rows, output_share(budget_)));
        }
        co_return merge_next(max_rows);
    }

   private:
    static dstd::Result<int> index_in(dstd::Span<const dstd::String> s,
                                      dstd::StringView n) {
        return require_col(s, n, "group_by");
    }

    // A part that cannot be opened stays closed, and its first write fails.
    static dstd::File open_part(dstd::PathView path) {
        auto file = spill::open_run_file(path, dstd::Access::Write);
        return file ? std::move(*file) : dstd::File();
    }

    static bool close_part(dstd::File& file) {
        return file.is_open() && file.close().has_value();
    }

    static dstd::Unexpected<dstd::Error> part_write_error() {
        return common::make_error<"group_by spill: cannot write a part file">(
            common::ErrorCode::Io);
    }

    static Morsel to_morsel(const DataFrame& r) {
        Morsel out;
        out.rows = r.num_rows();
        out.columns.reserve(r.columns.size());
        for (const Series& c : r.columns)
            out.columns.push_back(c.materialize());
        return out;
    }

    // Under the hard cap, room for the output a state finalizes to and the
    // copy to_morsel may make of it, asked before either is made. The
    // governor's hold on the state is let go first, as the room covers it.
    bool admit_finalize(memory::Reservation& room, const AggState& state) {
        if (memory::explicit_hard_cap() == 0) return true;
        gov_.spilled(0);
        const std::size_t need = dstd::bits::mul_sat<std::size_t>(
            FINALIZE_COPIES, agg_approx_bytes(state));
        room = memory::detail::current_pool().try_reserve(need);
        return static_cast<bool>(room);
    }

    // A morsel of no row with the typed columns at `at`, or false when the plan
    // gives one of them no type.
    bool empty_input(dstd::Span<const int> at, Morsel& out) {
        if (!typed_) return false;
        const dstd::Vector<Field> fields = typed_();
        out.rows = 0;
        out.columns.resize(sch_.size());
        for (int i : at) {
            const dstd::String& name = sch_[static_cast<std::size_t>(i)];
            const auto f =
                std::find_if(fields.begin(), fields.end(),
                             [&](const Field& g) { return g.name == name; });
            if (f == fields.end() || f->type.id == TypeId::Unknown)
                return false;
            auto column =
                null_column_of(*f, 0, "group_by", "the input has no rows");
            if (!column) return false;
            out.columns[static_cast<std::size_t>(i)] = std::move(*column);
        }
        return true;
    }

    coro::CoroTask<dstd::Result<void>> build(std::int64_t max_rows) {
        dstd::Vector<int> key_idx;
        key_idx.reserve(keys_.size());
        for (const dstd::String& k : keys_) {
            auto at = index_in(sch_, k);
            if (!at) co_return at.error();
            key_idx.push_back(*at);
        }
        dstd::Vector<int>
            value_idx;  // sch indices of the deduped value columns
        dstd::HashMap<dstd::String, std::int32_t> dedup;
        dstd::Optional<dstd::Error> resolve_error;
        auto resolve = [&](dstd::StringView name, bool raw) -> std::int32_t {
            dstd::String key = agg_value_key(name, raw);
            auto it = dedup.find(key);
            if (it != dedup.end()) return it->second;
            const std::int32_t idx =
                static_cast<std::int32_t>(value_idx.size());
            auto at = index_in(sch_, name);
            if (!at) {
                if (!resolve_error) resolve_error = at.error();
                return 0;
            }
            value_idx.push_back(*at);
            dedup.emplace(std::move(key), idx);
            return idx;
        };
        specs_.reserve(aggs_.size());
        for (const GroupAgg& a : aggs_)
            specs_.push_back(*lower_group_agg(a, resolve));
        if (resolve_error) co_return *resolve_error;

        // Dyn columns are the prefix-tagged plan columns, and the
        // prefix-tagged fields of the rest column.
        dstd::Vector<dstd::Pair<int, dstd::String>> sch_dyn;
        if (!dyn_specs_.empty() && !dyn_prefix_.empty())
            for (std::size_t i = 0; i < sch_.size(); ++i)
                if (sch_[i].rfind(dyn_prefix_, 0) == 0)
                    sch_dyn.emplace_back(static_cast<int>(i),
                                         sch_[i].substr(dyn_prefix_.size()));
        const bool rest_dyn =
            !dyn_specs_.empty() && !dyn_prefix_.empty() && has_rest(sch_);

        AggStatePtr state = agg_new(specs_, dyn_specs_);
        // The key and value columns of a morsel, in spec order.
        auto pick = [](const Morsel& m, dstd::Span<const int> at) {
            dstd::Vector<const Series*> out;
            out.reserve(at.size());
            for (int i : at) out.push_back(&m.columns[i]);
            return out;
        };
        std::atomic<bool> any_morsel{false};
        // The dyn inputs of a morsel; `rest` holds the fields read out of its
        // rest column and must outlive them.
        auto dyn_inputs = [&](const Morsel& m, DataFrame& rest) {
            dstd::Vector<AggDynInput> dyn;
            if (rest_dyn) rest = rest_fields(m.columns.back());
            dyn.reserve(sch_dyn.size() + rest.columns.size());
            for (const auto& [ci, name] : sch_dyn)
                dyn.push_back({name, &m.columns[static_cast<std::size_t>(ci)]});
            for (std::size_t i = 0; i < rest.columns.size(); ++i)
                if (rest.names[i].view().rfind(dyn_prefix_, 0) == 0)
                    dyn.push_back({dstd::String{rest.names[i].view().substr(
                                       dyn_prefix_.size())},
                                   &rest.columns[i]});
            return dyn;
        };
        bool dyn_sums = false;
        for (const AggDynSpec& d : dyn_specs_)
            if (d.op == AggOp::Sum || d.op == AggOp::Mean) dyn_sums = true;
        auto accumulate = [&](AggState& st, const Morsel& m,
                              std::int64_t row_base) -> dstd::Result<void> {
            any_morsel.store(true, std::memory_order_relaxed);
            agg_set_row_base(st, row_base);
            const dstd::Vector<const Series*> keys = pick(m, key_idx);
            const dstd::Vector<const Series*> values = pick(m, value_idx);
            if (dyn_specs_.empty())
                return agg_accumulate(st, keys, values, 0, m.rows);
            DataFrame rest;
            const dstd::Vector<AggDynInput> dyn = dyn_inputs(m, rest);
            return agg_accumulate(st, keys, values, dyn, 0, m.rows);
        };
        const dstd::Vector<std::int32_t> sum_cols =
            agg_float_sum_columns(specs_);
        // Rows per slice: what keeps a slice's state within an eighth of the
        // spill threshold, from the state bytes per row seen so far; few rows
        // until the first batch has shown it.
        std::int64_t cap = has_cap(budget_) ? std::min<std::int64_t>(
                                                  max_rows, FIRST_SLICE_ROWS)
                                            : max_rows;
        std::int64_t taken = 0;
        SlicedRows sliced(*in_, cap, taken);
        const std::uint64_t threshold = budget_ / share::SPILL_STATE;
        std::uint64_t state_bytes = 0;
        std::uint64_t batch_bytes = 0;
        // The most a fresh partial grows to when it folds `m`.
        auto fold_need = [&](const AggState& st, const Morsel& m) {
            std::size_t dyn_names = sch_dyn.size();
            std::size_t name_bytes = 0;
            for (const auto& [ci, name] : sch_dyn) name_bytes += name.size();
            // A rest column's fields are read as flat columns, with the
            // gather index of each field when the rest is not FLAT.
            std::size_t rest_bytes = 0;
            if (rest_dyn && !m.columns.empty()) {
                const Series& rest = m.columns.back();
                const std::int64_t fields = rest.num_children();
                dyn_names += static_cast<std::size_t>(fields);
                for (std::int64_t f = 0; f < fields; ++f)
                    name_bytes += rest.field_name(f).size();
                if (rest.encoding() != Encoding::Flat)
                    rest_bytes =
                        dstd::bits::add_sat(spill::flat_bytes(rest),
                                            spill::child_index_bytes(rest));
            }
            return dstd::bits::add_sat(
                spill::fold_bytes(st, m.rows, pick(m, key_idx),
                                  pick(m, value_idx), dyn_names, name_bytes),
                rest_bytes);
        };
        // A morsel whose float sums can pass the largest double in one fold.
        auto fold_wide = [&](AggState& st, const Morsel& m,
                             std::int64_t row_base) -> dstd::Result<void> {
            memory::Reservation room;
            if (memory::explicit_hard_cap() != 0) {
                const std::size_t need =
                    dstd::bits::mul_sat(fold_need(st, m), std::size_t{2});
                room = memory::detail::current_pool().try_reserve(need);
                if (!room)
                    return dstd::Unexpected(dstd::Error::from_format<
                                            "group by: no memory to sum floats "
                                            "in two parts ({} bytes)">(
                        dstd::Condition::OutOfMemory, need));
            }
            any_morsel.store(true, std::memory_order_relaxed);
            agg_set_row_base(st, row_base);
            const dstd::Vector<const Series*> keys = pick(m, key_idx);
            const dstd::Vector<const Series*> values = pick(m, value_idx);
            DataFrame rest;
            dstd::Vector<AggDynInput> dyn;
            if (!dyn_specs_.empty()) dyn = dyn_inputs(m, rest);
            return agg_fold_wide(st, keys, values, dyn, m.rows);
        };
        auto accumulating = accumulate_batches(
            sliced, max_rows, budget_, state,
            [&] { return agg_new(specs_, dyn_specs_); }, accumulate,
            [&](dstd::Vector<Morsel>&, AggStatePtr& st) -> dstd::Result<void> {
                if (budget_ == 0) return {};
                const std::uint64_t bytes = agg_approx_bytes(*st);
                if (taken > 0 && has_cap(budget_)) {
                    const std::uint64_t per_row = std::max<std::uint64_t>(
                        bytes / static_cast<std::uint64_t>(taken), 1);
                    cap = rows_within(threshold / 8, per_row, max_rows);
                }
                state_bytes = bytes;
                if (bytes > threshold || asked_ ||
                    (has_cap(budget_) && gov_.check(bytes) != 0)) {
                    auto spilled = spill_state(*st);
                    if (!spilled) return spilled;
                    st = agg_new(specs_, dyn_specs_);
                    taken = 0;
                    asked_ = false;
                    state_bytes = 0;
                    gov_.spilled(0);
                }
                return {};
            },
            [] { return true; },
            [&](dstd::Span<const Morsel> batch) {
                if (!has_cap(budget_)) return false;
                if (batch.size() == 1) batch_bytes = 0;
                batch_bytes += spill::columns_bytes(batch.back().columns);
                asked_ = gov_.check(state_bytes + batch_bytes) != 0;
                return asked_;
            },
            [&](const AggState& st) -> dstd::Result<bool> {
                auto spilled = spill_state(st);
                if (!spilled) return spilled.error();
                taken = 0;
                state_bytes = 0;
                asked_ = false;
                gov_.spilled(0);
                return true;
            },
            fold_need,
            [&](const Morsel& m) {
                double growth = 0.0;
                for (const std::int32_t c : sum_cols)
                    growth = std::max(
                        growth,
                        agg_float_sum_growth(
                            m.columns[static_cast<std::size_t>(
                                value_idx[static_cast<std::size_t>(c)])],
                            m.rows));
                if (!dyn_sums) return growth;
                DataFrame rest;
                const dstd::Vector<AggDynInput> dyn = dyn_inputs(m, rest);
                return std::max(growth, agg_dyn_sum_growth(dyn, m.rows));
            },
            fold_wide);
        auto accumulated = co_await std::move(accumulating);
        if (!accumulated) co_return accumulated;
        if (keys_.empty() && !spilled_ &&
            !any_morsel.load(std::memory_order_relaxed)) {
            // No row came: the one group binds to the types the plan gives its
            // columns, as the eager group-by binds to the frame's.
            Morsel none;
            if (dyn_specs_.empty() && empty_input(value_idx, none)) {
                auto bound = accumulate(*state, none, 0);
                if (!bound) co_return bound;
            } else {
                agg_open_global_group(*state);
            }
        }

        // With no room for the output under the hard cap, the state goes to
        // disk and the parts finalize one at a time.
        memory::Reservation out_room;
        if (!spilled_ && !admit_finalize(out_room, *state)) {
            auto spilled = spill_state(*state);
            if (!spilled) co_return spilled;
            state.reset();
        }
        if (!spilled_) {
            DataFrame r = agg_finalize(*state, keys_);
            if (dstd::Result<void> checked = agg_check(*state); !checked)
                co_return checked;
            out_names_ = dstd::to_strings(r.names);
            result_ = to_morsel(r);
        } else {
            if (state && agg_group_count(*state) > 0) {
                auto spilled = spill_state(*state);
                if (!spilled) co_return spilled;
            }
            state.reset();
            gov_.spilled(0);
            coro::BlockingRegion blocking;
            for (std::size_t p = 0; p < part_out_.size(); ++p) {
                if (!close_part(part_out_[p])) co_return part_write_error();
                if (part_bytes_[p])
                    todo_.push_back({part_paths_[p], part_bytes_[p], 0});
            }
        }
        built_ = true;
        co_return dstd::Result<void>{};
    }

    // A spilled state is cut into hash parts, each appended to its part file as
    // one blob, so equal keys from every flush end up in the same part and a
    // part can later be merged in memory on its own.
    dstd::Result<void> spill_state(const AggState& state) {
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

    dstd::Result<void> write_split(const AggState& state,
                                   dstd::Vector<dstd::File>& out,
                                   dstd::Vector<std::uint64_t>& bytes,
                                   int salt) const {
        // A merge keeps its error in the state, and no piece of it has it.
        if (auto merged = agg_check(state); !merged) return merged;
        // Each piece and its blob are made with no way to fail, so under a
        // hard cap their room is asked first: for all pieces at once, at most
        // twice the state, or, with other states still held, for one piece
        // at a time.
        const bool capped = memory::explicit_hard_cap() != 0;
        const std::size_t state_bytes = agg_approx_bytes(state);
        const std::size_t groups = agg_group_count(state);
        const std::size_t fixed = agg_group_bytes(state.specs);
        const std::size_t heavy =
            state_bytes -
            std::min(state_bytes, dstd::bits::mul_sat(fixed, groups));
        memory::Reservation room;
        bool each = false;
        if (capped) {
            const std::size_t need = 2 * state_bytes;
            room = memory::detail::current_pool().try_reserve(need);
            if (!room) {
                const std::size_t lists = groups * sizeof(std::int64_t);
                room = memory::detail::current_pool().try_reserve(lists);
                if (!room) return merge_out_of_memory(lists);
                each = true;
            }
        }
        const auto split = agg_split_groups(state, out.size(), salt);
        for (std::size_t p = 0; p < split.size(); ++p) {
            if (split[p].empty()) continue;
            memory::Reservation piece_room;
            if (each) {
                // A piece holds its groups' fixed slots and, at most, every
                // byte the state holds past those slots, such as one group's
                // long list.
                const std::size_t need = dstd::bits::mul_sat<std::size_t>(
                    2, dstd::bits::add_sat(
                           dstd::bits::mul_sat(fixed, split[p].size()), heavy));
                piece_room = memory::detail::current_pool().try_reserve(need);
                if (!piece_room) return merge_out_of_memory(need);
            }
            const AggStatePtr piece = agg_extract_groups(state, split[p]);
            const dstd::String blob = agg_serialize(*piece, true);
            if (dstd::Result<void> checked = agg_check(*piece); !checked)
                return checked;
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
        return {};
    }

    // Reads blobs in batches of about `limit` bytes, deserializes each batch
    // in parallel (in turn for a UDAF that is not parallel safe) and calls
    // `fn` on it until it returns false.
    template <class F>
    dstd::Result<void> read_batches(dstd::CStringView path, std::uint64_t limit,
                                    F&& fn) const {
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
            std::any_of(dyn_specs_.begin(), dyn_specs_.end(),
                        [](const AggDynSpec& d) { return d.op != AggOp::Pct; });
        const std::size_t growth = dyn_stat              ? DYN_GROWTH
                                   : !dyn_specs_.empty() ? DYN_SKETCH_GROWTH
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
                parallel_for(static_cast<std::int64_t>(states.size() - first),
                             1, [&](std::int64_t b, std::int64_t e) {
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
                    return common::make_error<
                        "group_by spill: corrupt part file">(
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

    AggStatePtr fold(AggStatePtr acc, dstd::Vector<AggStatePtr>& batch) const {
        for (const AggStatePtr& st : batch) agg_merge(*acc, *st);
        return acc;
    }

    std::uint64_t batch_bytes() const {
        return std::max<std::uint64_t>(budget_ / share::SMALL, 1 << 16);
    }

    struct Part {
        dstd::Path path;
        std::uint64_t bytes;
        int depth;
    };

    // A part whose merged state does not fit the budget is split again by a
    // salted hash, so the same keys spread over new parts. Blobs are folded
    // into one state first, so the pieces written are as large as a flush.
    // A split that fails removes the part files it made, so they do not wait
    // on disk for the query to end.
    dstd::Result<void> split_part(const Part& part) {
        dstd::Vector<dstd::Path> paths;
        dstd::Vector<dstd::File> out;
        const std::size_t todo_before = todo_.size();
        dstd::Result<void> split = split_part_into(part, paths, out);
        if (!split) {
            todo_.erase(
                todo_.begin() + static_cast<std::ptrdiff_t>(todo_before),
                todo_.end());
            out.clear();
            for (const dstd::Path& p : paths) dir_->remove_run(p.view());
        }
        return split;
    }

    dstd::Result<void> split_part_into(const Part& part,
                                       dstd::Vector<dstd::Path>& paths,
                                       dstd::Vector<dstd::File>& out) {
        dstd::Vector<std::uint64_t> bytes(GROUP_SPILL_PARTS, 0);
        for (std::size_t p = 0; p < GROUP_SPILL_PARTS; ++p) {
            paths.push_back(dir_->run_path(dir_->next_run()));
            out.push_back(open_part(paths.back()));
        }
        AggStatePtr acc = agg_new(specs_, dyn_specs_);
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
                if (!admit_merge(
                        room, agg_approx_bytes(*acc) + batch_held,
                        dstd::bits::add_sat(agg_sketch_growth_bytes(*acc),
                                            batch_growth))) {
                    if (agg_group_count(*acc) > 0) {
                        auto split =
                            write_split(*acc, out, bytes, part.depth + 1);
                        if (!split) {
                            write_failed = split.error();
                            return false;
                        }
                        acc = agg_new(specs_, dyn_specs_);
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
                acc = fold(std::move(acc), batch);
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
                    acc = agg_new(specs_, dyn_specs_);
                    gov_.spilled(0);
                }
                return true;
            });
        if (write_failed) return *write_failed;
        if (!read) return read;
        if (dstd::Result<void> checked = agg_check(*acc); !checked)
            return checked;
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
    MorselResult merge_next(std::int64_t max_rows) {
        while (true) {
            if (!chunks_.empty())
                return MorselResult(
                    chunks_.next(max_rows, output_share(budget_)));
            if (todo_.empty()) return MorselResult(dstd::nullopt);
            const Part part = std::move(todo_.back());
            todo_.pop_back();
            AggStatePtr merged = agg_new(specs_, dyn_specs_);
            bool too_big = false;
            dstd::Optional<std::size_t> no_room;
            auto read = read_batches(
                part.path, batch_bytes(),
                [&](dstd::Vector<AggStatePtr>& batch) {
                    // With no room under the hard cap to merge the batch,
                    // the part splits again, as a merged state past the
                    // budget does.
                    std::size_t merging = agg_approx_bytes(*merged);
                    std::size_t growth = agg_sketch_growth_bytes(*merged);
                    for (const AggStatePtr& st : batch) {
                        merging += agg_approx_bytes(*st);
                        growth = dstd::bits::add_sat(
                            growth, agg_sketch_growth_bytes(*st));
                    }
                    memory::Reservation room;
                    if (!admit_merge(room, merging, growth)) {
                        too_big = part.depth < GROUP_SPILL_MAX_DEPTH;
                        if (!too_big)
                            no_room = merge_room_bytes(merging, growth);
                        return false;
                    }
                    merged = fold(std::move(merged), batch);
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
            DataFrame r = dyn_specs_.empty()
                              ? agg_finalize(*merged, keys_)
                              : agg_finalize(*merged, keys_, layout_);
            if (dstd::Result<void> checked = agg_check(*merged); !checked)
                return checked.error();
            out_names_ = dstd::to_strings(r.names);
            chunks_.set(to_morsel(r));
        }
    }

    dstd::UniquePtr<Cursor> in_;
    dstd::Vector<dstd::String> sch_;
    dstd::Vector<dstd::String> keys_;
    dstd::Vector<GroupAgg> aggs_;
    std::uint64_t budget_;
    dstd::Vector<AggDynSpec> dyn_specs_;
    dstd::String dyn_prefix_;
    TypedInput typed_;
    dstd::Vector<AggSpec> specs_;
    dstd::Optional<dstd::Vector<dstd::String>> out_names_;
    bool built_ = false;
    bool done_ = false;
    bool spilled_ = false;
    AggDynLayout layout_;
    Morsel result_;
    dstd::SharedPtr<spill::Dir> dir_;
    dstd::Vector<dstd::Path> part_paths_;
    dstd::Vector<dstd::File> part_out_;
    dstd::Vector<std::uint64_t> part_bytes_;
    dstd::Vector<Part> todo_;
    ResultChunks chunks_;
    Governor gov_{"group_by"};
    // The governor asked for bytes while a batch was read, so spill after it.
    bool asked_ = false;
};

// Tumbling/sliding time windows over an ascending Int64 time column, grid
// anchored on the first event (the minimum, as the time ascends), matching
// DataFrame::group_by_dynamic. A window [s, s + period) is final once a time of
// s + period has been seen, so it leaves then: the state holds only the open
// windows, about period / every of them. A time below the one before refuses
// the input, since a window it belongs to may have left already.
class GroupByDynamicCursor : public Cursor {
   public:
    GroupByDynamicCursor(dstd::UniquePtr<Cursor> in, dstd::String time_col,
                         int time_idx, dstd::Vector<int> value_idx,
                         dstd::Vector<AggSpec> specs, std::int64_t every,
                         std::int64_t period, std::int64_t origin,
                         bool origin_min, std::uint64_t budget)
        : in_(std::move(in)),
          time_col_(std::move(time_col)),
          time_idx_(time_idx),
          value_idx_(std::move(value_idx)),
          specs_(std::move(specs)),
          every_(every),
          period_(period),
          origin_(origin),
          origin_min_(origin_min),
          budget_(within_hard_cap(budget)),
          state_(agg_new(specs_)),
          keeps_values_(keeps_values(specs_)),
          window_bytes_(has_cap(budget) || memory::explicit_hard_cap() != 0
                            ? AGG_GROWTH_COPIES * (agg_group_bytes(specs_) +
                                                   WINDOW_INDEX_BYTES) +
                                  state_->n_msk * MergeSketch::MAX_BINS *
                                      sizeof(std::uint32_t)
                            : 0) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        // Each row opens up to period / every windows, so a batch is cut to
        // the rows whose windows fit a share of the budget.
        const std::uint64_t per_row = window_bytes_ * windows_per_row();
        const std::int64_t pull =
            has_cap(budget_)
                ? rows_within(budget_ / share::SPILL_STATE, per_row, max_rows)
                : max_rows;
        while (chunks_.empty()) {
            if (eof_) co_return MorselResult(dstd::nullopt);
            auto task = in_->next(pull);
            auto m = co_await std::move(task).or_fail();
            if (!m) {
                eof_ = true;
                // With windows sent and none open, nothing is left: an empty
                // state would type its window column by no key and turn the
                // windows sent before to text.
                if (sent_ && agg_group_count(*state_) == 0)
                    co_return MorselResult(dstd::nullopt);
                // The open windows, or a typed result with no rows. Under a
                // hard cap the output and its sorted copy are admitted first.
                memory::Reservation out_room;
                if (memory::explicit_hard_cap() != 0) {
                    const std::size_t need = dstd::bits::mul_sat<std::size_t>(
                        FINALIZE_COPIES, agg_approx_bytes(*state_));
                    out_room = memory::detail::current_pool().try_reserve(need);
                    if (!out_room) co_return windows_out_of_memory(need);
                }
                auto sorted =
                    agg_finalize(*state_, time_col_).sort_by(time_col_, false);
                if (dstd::Result<void> checked = agg_check(*state_); !checked)
                    co_return checked.error();
                if (!sorted) co_return sorted.error();
                chunks_.set(morsel_of(std::move(*sorted)));
                break;
            }
            auto accumulated = accumulate(*m);
            if (!accumulated) co_return accumulated.error();
            auto closed = close_windows();
            if (!closed) co_return closed.error();
        }
        co_return MorselResult(chunks_.next(max_rows, output_share(budget_)));
    }

   private:
    dstd::Result<void> accumulate(const Morsel& m) {
        const Series& tc = m.columns[static_cast<std::size_t>(time_idx_)];
        if (tc.type() != TypeId::Int64)
            return invalid_argument<
                "group_by_dynamic: {} must be an Int64 column">(time_col_);
        const std::int64_t* t = tc.data<std::int64_t>();
        // Under a hard cap the window starts and rows of the batch, at most
        // windows_per_row() a row, are admitted before they are listed.
        const bool capped = memory::explicit_hard_cap() != 0;
        memory::Reservation list_room;
        if (capped) {
            const std::size_t need = dstd::bits::mul_sat<std::size_t>(
                static_cast<std::size_t>(m.rows),
                dstd::bits::mul_sat<std::size_t>(windows_per_row(),
                                                 2 * sizeof(std::int64_t)));
            list_room = memory::detail::current_pool().try_reserve(need);
            if (!list_room) return windows_out_of_memory(need);
        }
        dstd::Vector<std::int64_t> keyv, rowsv;
        for (std::int64_t i = 0; i < m.rows; ++i) {
            if (tc.is_null(i)) continue;
            const std::int64_t ts = t[i];
            if (seen_ && ts < last_)
                return invalid_argument<
                    "group_by_dynamic: {} must ascend, {} follows {}">(
                    time_col_, ts, last_);
            if (!seen_) {
                if (origin_min_) origin_ = ts;
                start0_ = wrap_add(
                    origin_, floor_to_multiple(wrap_sub(ts, origin_), every_));
                seen_ = true;
            }
            last_ = ts;
            for (std::int64_t k = wrap_sub(ts, start0_) / every_; k >= 0; --k) {
                const std::int64_t s = wrap_add(start0_, wrap_mul(k, every_));
                if (s <= wrap_sub(ts, period_)) break;
                keyv.push_back(s);
                rowsv.push_back(i);
            }
        }
        if (keyv.empty()) return {};
        // The lists are made: the heap counts them now. The windows, the
        // key column and the gathered values are admitted next, since a
        // window's state grows with no way to fail. A row is gathered once
        // per window it opens, so the values cost at most their bytes that
        // many times, also when one long value sits among short ones, and
        // twice that while a window's state keeps a copy of the gathered text.
        list_room.release();
        memory::Reservation room;
        if (capped) {
            std::size_t value_bytes = 0;
            for (int vi : value_idx_) {
                const Series& c = m.columns[static_cast<std::size_t>(vi)];
                value_bytes =
                    dstd::bits::add_sat(value_bytes, spill::flat_bytes(c));
            }
            // A state that keeps values copies the gathered ones again, and
            // the open windows' arrays may double as the new ones join.
            bool text = false;
            for (int vi : value_idx_)
                text |=
                    !byte_width(m.columns[static_cast<std::size_t>(vi)].type());
            const std::size_t copies = keeps_values_ || text ? 2 : 1;
            using dstd::bits::add_sat;
            using dstd::bits::mul_sat;
            // The fold reads a gathered Decimal value as a Float64 copy.
            std::size_t cast_bytes = 0;
            for (std::size_t i = 0; i < value_idx_.size(); ++i)
                if (agg_decimal_as_f64(
                        state_->specs, static_cast<std::int32_t>(i),
                        m.columns[static_cast<std::size_t>(value_idx_[i])]
                            .type()))
                    cast_bytes = add_sat(
                        cast_bytes, mul_sat(rowsv.size(), sizeof(double) + 1));
            const std::size_t need = add_sat<std::size_t>(
                add_sat<std::size_t>(
                    add_sat<std::size_t>(
                        mul_sat<std::size_t>(
                            keyv.size(), window_bytes_ + sizeof(std::int64_t)),
                        mul_sat<std::size_t>(mul_sat(copies, value_bytes),
                                             windows_per_row())),
                    agg_approx_bytes(*state_)),
                cast_bytes);
            room = memory::detail::current_pool().try_reserve(need);
            if (!room) return windows_out_of_memory(need);
        }
        const Series keyc = Series::flat_i64(
            keyv.data(), static_cast<std::int64_t>(keyv.size()));
        dstd::Vector<Series> gathered;
        gathered.reserve(value_idx_.size());
        for (int vi : value_idx_)
            gathered.push_back(
                m.columns[static_cast<std::size_t>(vi)].take(rowsv));
        dstd::Vector<const Series*> values;
        values.reserve(gathered.size());
        for (const Series& g : gathered) values.push_back(&g);
        agg_set_row_base(*state_, rows_seen_);
        rows_seen_ += static_cast<std::int64_t>(rowsv.size());
        const Series* const key = &keyc;
        return agg_accumulate_exact(
            *state_, dstd::Span<const Series* const>(&key, 1), values,
            dstd::Span<const AggDynInput>{}, keyc.length());
    }

    // Hands on the windows no later row can reach and keeps the others.
    dstd::Result<void> close_windows() {
        if (!seen_ || agg_group_count(*state_) == 0) return {};
        // Under a hard cap the finalized windows, the kept copy of the open
        // ones and the closed rows taken and sorted are admitted first, at
        // most three copies of the state.
        memory::Reservation room;
        if (memory::explicit_hard_cap() != 0) {
            const std::size_t need = 3 * agg_approx_bytes(*state_);
            room = memory::detail::current_pool().try_reserve(need);
            if (!room) return windows_out_of_memory(need);
        }
        DataFrame all = agg_finalize(*state_, time_col_);
        if (dstd::Result<void> checked = agg_check(*state_); !checked)
            return checked;
        const std::int64_t* start = all.columns.front().data<std::int64_t>();
        dstd::Vector<std::int64_t> closed, open;
        for (std::int64_t g = 0; g < all.num_rows(); ++g)
            (start[g] <= last_ - period_ ? closed : open).push_back(g);
        if (closed.empty()) return {};
        AggStatePtr kept = agg_new(specs_);
        if (!open.empty()) agg_merge(*kept, *state_, open);
        if (dstd::Result<void> checked = agg_check(*kept); !checked)
            return checked;
        state_ = std::move(kept);
        DataFrame done;
        done.names = all.names;
        for (const Series& c : all.columns)
            done.columns.push_back(c.take(closed));
        auto sorted = done.sort_by(time_col_, false);
        if (!sorted) return sorted.error();
        chunks_.set(morsel_of(std::move(*sorted)));
        sent_ = true;
        return {};
    }

    std::size_t windows_per_row() const {
        // Held to 32 bits; in practice a count that large finds no room.
        const auto n = static_cast<std::uint64_t>((period_ - 1) / every_ + 1);
        return static_cast<std::size_t>(
            std::min<std::uint64_t>(n + 1, UINT32_MAX));
    }

    static dstd::Unexpected<dstd::Error> windows_out_of_memory(
        std::size_t bytes) {
        return dstd::Unexpected(
            dstd::Error::from_format<"group_by_dynamic: no memory for {} "
                                     "bytes of windows">(
                dstd::Condition::OutOfMemory, bytes));
    }

    dstd::UniquePtr<Cursor> in_;
    dstd::String time_col_;
    int time_idx_;
    dstd::Vector<int> value_idx_;
    dstd::Vector<AggSpec> specs_;
    std::int64_t every_, period_;
    std::int64_t origin_;
    bool origin_min_;
    std::uint64_t budget_;
    AggStatePtr state_;
    // Whether a window's state keeps copies of the values it sees.
    bool keeps_values_;
    // The bytes one window adds to the state at most, its arrays growing,
    // and a growing sketch a row can widen to its full size; 0 with no cap
    // and no budget, which never reads it.
    std::size_t window_bytes_;
    ResultChunks chunks_;
    bool seen_ = false;
    bool eof_ = false;
    // Whether closed windows were sent.
    bool sent_ = false;
    std::int64_t start0_ = 0;
    std::int64_t last_ = 0;
    std::int64_t rows_seen_ = 0;
};

}  // namespace

namespace lazy_internal {

std::uint64_t group_by_spills() {
    return group_by_spills_.load(std::memory_order_relaxed);
}

CursorResult make_group_by(dstd::UniquePtr<Cursor> in,
                           dstd::Vector<dstd::String> sch,
                           dstd::Vector<dstd::String> keys,
                           dstd::Vector<GroupAgg> aggs, std::uint64_t budget,
                           dstd::Vector<AggDynSpec> dyn,
                           dstd::String dyn_prefix, TypedInput typed) {
    return dstd::make_unique<GroupByCursor>(
        std::move(in), std::move(sch), std::move(keys), std::move(aggs), budget,
        std::move(dyn), std::move(dyn_prefix), std::move(typed));
}

CursorResult make_group_by_dynamic(dstd::UniquePtr<Cursor> in,
                                   dstd::Vector<dstd::String> sch,
                                   dstd::String time_col, std::int64_t every,
                                   std::int64_t period,
                                   dstd::Vector<GroupAgg> aggs,
                                   std::int64_t origin, bool origin_min,
                                   std::uint64_t budget) {
    if (every <= 0)
        return invalid_argument<"group_by_dynamic: every must be > 0">();
    for (const GroupAgg& a : aggs)
        if (a.out == time_col)
            return invalid_argument<
                "group_by_dynamic: the aggregate {} has the time column's "
                "name">(a.out);
    auto time_at = require_col(sch, time_col, "group_by_dynamic");
    if (!time_at) return time_at.error();
    const int time_idx = *time_at;
    dstd::Vector<int> value_idx;
    dstd::Vector<dstd::String> used;
    dstd::Optional<dstd::Error> resolve_error;
    const auto resolve = [&](dstd::StringView name, bool raw) -> std::int32_t {
        dstd::String key = agg_value_key(name, raw);
        const auto it = std::find(used.begin(), used.end(), key);
        if (it != used.end())
            return static_cast<std::int32_t>(it - used.begin());
        auto at = require_col(sch, name, "group_by_dynamic");
        if (!at) {
            if (!resolve_error) resolve_error = at.error();
            return 0;
        }
        value_idx.push_back(*at);
        used.push_back(std::move(key));
        return static_cast<std::int32_t>(used.size() - 1);
    };
    dstd::Vector<AggSpec> specs;
    specs.reserve(aggs.size());
    for (const GroupAgg& a : aggs)
        specs.push_back(*lower_group_agg(a, resolve));
    if (resolve_error) return *resolve_error;
    return dstd::make_unique<GroupByDynamicCursor>(
        std::move(in), std::move(time_col), time_idx, std::move(value_idx),
        std::move(specs), every, period <= 0 ? every : period, origin,
        origin_min, budget);
}

}  // namespace lazy_internal

}  // namespace dftracer::utils::dataframe
