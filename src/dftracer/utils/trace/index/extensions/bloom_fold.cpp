// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/spawn_future.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/event_cost.h>
#include <dftracer/utils/trace/index/extensions/bloom_filter.h>
#include <dftracer/utils/trace/index/extensions/bloom_fold.h>
#include <dftracer/utils/trace/index/extensions/catalog_fold.h>
#include <dftracer/utils/trace/index/extensions/fold_finalize.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>

#include <algorithm>
#include <cmath>
#include <exception>
#include <limits>
#include <mutex>
#include <system_error>
#include <variant>

namespace dftracer::utils::trace::index::extensions {

namespace {

using BV = trace::index::schemas::dft::BloomCore;
// What a stored evidence record costs besides its path and payload.
constexpr std::uint64_t RECORD_BYTES = 32;

// The bits of a chunk bloom sized for `values`, as write_chunk sizes it.
std::uint64_t bloom_bytes(std::size_t values, double false_positive_rate) {
    return BloomFilter::optimal_bit_count(values + 1, false_positive_rate) / 8;
}

// The values an auto field holds, as ids and as copied text.
std::size_t value_count(const JsonFeeder::AutoField& f) {
    return f.values.size() + f.texts.size();
}

}  // namespace

BloomFold::BloomFold(
    dftracer::utils::dstd::StringIntern& intern,
    trace::index::schemas::dft::BloomCore::ChunkIndexerConfig config)
    : intern_(&intern),
      config_(std::move(config)),
      feeder_(intern, config_, !config_.auto_prefix.empty()) {
    if (!config_.validate())
        dstd::fatal("BloomFold: the config was not validated");
}

BloomFold::Catalog BloomFold::file_catalog(dstd::StringView file) {
    auto it = files_.find(file);
    if (it == files_.end()) return {};
    flush_shapes(it->second);
    return catalog(it->second);
}

void BloomFold::observe_shape(FileState& fs,
                              dstd::Span<const SchemaLeaf> leaves) {
    if (leaves.empty()) return;
    auto same = [&](const Shape& s) {
        return std::equal(leaves.begin(), leaves.end(), s.leaves.begin(),
                          s.leaves.end());
    };
    if (fs.last_shape < fs.shapes.size() && same(fs.shapes[fs.last_shape])) {
        ++fs.shapes[fs.last_shape].events;
        return;
    }
    std::uint64_t h = leaves.size();
    for (const auto& [id, tag] : leaves)
        h = dstd::hash::splitmix64(h ^ ((std::uint64_t{id} << 8) | tag));
    for (;; ++h) {
        auto [it, fresh] = fs.shape_ids.try_emplace(
            h, static_cast<std::uint32_t>(fs.shapes.size()));
        if (fresh) {
            Shape& s = fs.shapes.emplace_back();
            s.leaves.assign(leaves.begin(), leaves.end());
        } else if (!same(fs.shapes[it->second]))
            continue;
        fs.last_shape = it->second;
        ++fs.shapes[it->second].events;
        return;
    }
}

void BloomFold::flush_shapes(FileState& fs) {
    dstd::HashMap<std::uint64_t, std::uint64_t> total;
    for (Shape& s : fs.shapes) {
        if (s.events == 0) continue;
        for (const auto& [id, tag] : s.leaves)
            total[(std::uint64_t{id} << 8) | tag] += s.events;
        s.events = 0;
    }
    for (const auto& [key, n] : total) {
        const auto tag = static_cast<std::uint8_t>(key & 0xFF);
        auto& stat = fs.paths[static_cast<std::uint32_t>(key >> 8)];
        observe_catalog_path(stat, tag);
        ++catalog_observations_;
        if (static_cast<trace::index::store::PathType>(tag) !=
            trace::index::store::PathType::NullValue)
            stat.count += n - 1;
    }
}

BloomFold::Catalog BloomFold::catalog(const FileState& fs) const {
    Catalog out;
    out.reserve(fs.paths.size());
    for (const auto& [id, stat] : fs.paths)
        out.emplace_back(intern_->resolve(id), stat);
    return out;
}

void BloomFold::summarize(PathEvidence& ev, const AutoField& f, bool bloom,
                          bool zoned) const {
    const auto& zone = f.stats.zone.bounds();
    const bool string = zone.type() == BoundType::String;
    if (ev.present_chunks == 0) {
        ev.bounds = zone;
    } else if (!zone.same_bounds(ev.bounds)) {
        ev.same_bounds = false;
    }
    ++ev.present_chunks;
    if (zoned && zone.has_bounds()) {
        ++ev.zone_chunks;
        ev.payload_bytes += zone.bounds_bytes();
    }
    // A chunk whose few values a bloom could hold can rule a chunk out, so
    // the key is kept; only a tier with blooms pays their bytes.
    if (string && !f.overflow) {
        ++ev.bloom_chunks;
        if (bloom) {
            ev.payload_bytes +=
                bloom_bytes(value_count(f), config_.false_positive_rate);
            ev.distinct += value_count(f);
        }
    }
}

BloomFold::AutoKeys BloomFold::select_auto_keys(
    dstd::CStringView file, const FileState& fs, std::uint64_t data_chunks,
    const dstd::Map<dstd::String, std::uint32_t>& keys) const {
    std::uint64_t file_bytes = 0;
    if (file_bytes_) {
        file_bytes = *file_bytes_;
    } else {
        dftracer::utils::common::InputFileStat st;
        if (dftracer::utils::common::stat_input(file, st)) file_bytes = st.size;
    }
    const auto share = static_cast<std::uint64_t>(
        config_.stats_share * static_cast<double>(file_bytes));
    const std::uint64_t cap =
        std::max(trace::index::build::STATS_FLOOR_BYTES, share);
    const double fpr = config_.false_positive_rate;
    const std::uint64_t file_bloom_floor =
        bloom_bytes(config_.expected_entries_per_chunk, fpr);
    // Each named dimension has a zone record and a bloom record, with the
    // floor of its file bloom, when its path builds them.
    std::uint64_t used = 0;
    for (const dstd::String& dim : config_.extra_dimensions) {
        if (config_.builds(dim, trace::index::store::IndexExtension::Zonemap))
            used += data_chunks * RECORD_BYTES;
        if (config_.builds(dim, trace::index::store::IndexExtension::Bloom))
            used += data_chunks * (RECORD_BYTES + file_bloom_floor);
    }

    dstd::Vector<dstd::Pair<std::uint64_t, const dstd::String*>> ranked;
    ranked.reserve(keys.size());
    for (const auto& [name, k] : keys) {
        auto it =
            fs.paths.find(intern_->get_or_insert(config_.auto_prefix + name));
        ranked.emplace_back(it == fs.paths.end() ? 0 : it->second.count, &name);
    }
    std::sort(ranked.begin(), ranked.end(), [](const auto& a, const auto& b) {
        return a.first != b.first ? a.first > b.first : *a.second < *b.second;
    });
    AutoKeys kept;
    for (const auto& [count, name] : ranked) {
        const std::uint32_t id = keys.at(*name);
        const PathEvidence& ev = fs.evidence.at(id);
        const bool absence_only = ev.same_bounds && ev.bloom_chunks == 0;
        const std::uint64_t absent = data_chunks - ev.present_chunks;
        // Absence entries and bounds are zone records, which a path with no
        // zonemap does not write.
        const bool zoned = key_zones(id);
        if (absence_only && (absent == 0 || !zoned)) continue;
        if (config_.path_budget > 0 && kept.size() >= config_.path_budget)
            break;
        const std::uint64_t record = RECORD_BYTES + name->size();
        std::uint64_t cost = zoned ? absent * record : 0;
        if (!absence_only) {
            const bool bloom = key_blooms(id);
            const std::uint64_t bloom_records = bloom ? ev.bloom_chunks : 0;
            cost += ((zoned ? ev.zone_chunks : 0) + bloom_records) * record +
                    ev.payload_bytes;
            if (bloom && ev.bloom_chunks == ev.present_chunks)
                cost += record + std::max(bloom_bytes(ev.distinct, fpr),
                                          file_bloom_floor);
        }
        if (used + cost > cap) break;
        used += cost;
        kept.push_back({*name, id, absence_only});
    }
    std::sort(kept.begin(), kept.end(), [](const AutoKey& a, const AutoKey& b) {
        return a.name < b.name;
    });
    return kept;
}

BloomFold::ChunkJob BloomFold::take_chunk(FileState& fs,
                                          std::uint64_t cp) const {
    ChunkJob job;
    job.checkpoint = cp;
    if (auto base = fs.chunks.find(cp); base != fs.chunks.end()) {
        job.chunk = std::move(base->second);
        fs.chunks.erase(base);
    } else {
        BV::init_chunk_state(job.chunk, config_, config_.extra_dimensions);
    }
    if (auto ac = fs.auto_chunks.find(cp); ac != fs.auto_chunks.end()) {
        job.fields = std::move(ac->second);
        fs.auto_chunks.erase(ac);
    }
    return job;
}

void BloomFold::assemble(ChunkState& out, AutoChunk* fields,
                         dstd::Span<const dstd::String> dims,
                         const AutoKeys& keys) const {
    const std::size_t named = config_.extra_dimensions.size();
    out.extra_dim_stats.resize(dims.size());
    out.extra_values.resize(dims.size());
    out.extra_bloom_skip.resize(dims.size(), 0);
    for (std::size_t e = named; e < dims.size(); ++e) {
        out.extra_dim_stats[e].dimension = dims[e];
        out.extra_dim_stats[e].counts.set_cap(config_.value_counts_cap);
    }
    if (fields == nullptr) return;
    std::size_t e = named;
    std::size_t text_bytes = 0;
    for (const AutoKey& key : keys) {
        auto it = fields->find(key.id);
        if (it != fields->end()) {
            AutoField& f = it->second;
            auto& ds = out.extra_dim_stats[e];
            ds = std::move(f.stats);
            ds.dimension = key.name;
            if (key.absence_only) {
                ds.zone = ZonemapBuilder();
                out.extra_bloom_skip[e] = 1;
            } else if (key_blooms(key.id) &&
                       ds.zone.bounds().type() == BoundType::String &&
                       !f.overflow) {
                auto& values = out.extra_values[e];
                values.reserve(value_count(f));
                for (std::uint32_t id : f.values)
                    values.push_back(intern_->resolve(id));
                for (const dstd::String& text : f.texts) values.push_back(text);
                std::sort(values.begin(), values.end());
                values.erase(std::unique(values.begin(), values.end()),
                             values.end());
                for (const dstd::StringView v : values) text_bytes += v.size();
            } else {
                out.extra_bloom_skip[e] = 1;
            }
        }
        ++e;
    }
    // The chunk copies its values, so it outlives the value table and the
    // fields they came from.
    out.value_text.reserve(out.value_text.size() + text_bytes);
    for (auto& values : out.extra_values)
        for (dstd::StringView& v : values) {
            const std::size_t at = out.value_text.size();
            out.value_text.insert(out.value_text.end(), v.begin(), v.end());
            v = dstd::StringView(out.value_text.data() + at, v.size());
        }
}

void BloomFold::keep_value_texts() {
    for (auto& [file, fs] : files_)
        for (auto& [cp, ac] : fs.auto_chunks)
            for (auto& [k, f] : ac) {
                if (f.values.empty()) continue;
                f.texts.reserve(f.texts.size() + f.values.size());
                for (std::uint32_t id : f.values)
                    f.texts.emplace_back(intern_->resolve(id));
                f.values = {};
            }
}

BloomFold::ChunkState BloomFold::assemble_chunk(
    FileState& fs, std::uint64_t cp, dstd::Span<const dstd::String> dims,
    const AutoKeys& keys) {
    const bool has_fields = fs.auto_chunks.contains(cp);
    ChunkJob job = take_chunk(fs, cp);
    assemble(job.chunk, has_fields ? &job.fields : nullptr, dims, keys);
    return std::move(job.chunk);
}

BloomFold::AutoKeys BloomFold::auto_keys(dstd::CStringView file,
                                         FileState& fs) {
    flush_shapes(fs);
    std::uint64_t data_chunks = 0;
    for (const auto& chunk : fs.spill.keys)
        if (chunk.events > 0) ++data_chunks;
    for (const auto& [cp, chunk] : fs.chunks)
        if (chunk.statistics.total_events > 0) ++data_chunks;
    dstd::Map<dstd::String, std::uint32_t> keys;
    for (const auto& [cp, ac] : fs.auto_chunks)
        for (const auto& [k, f] : ac) {
            keys.emplace(dstd::String(intern_->resolve(k)), k);
            summarize(fs.evidence[k], f, key_blooms(k), key_zones(k));
        }
    for (std::uint32_t k : fs.spill.key_union)
        keys.emplace(dstd::String(intern_->resolve(k)), k);
    return select_auto_keys(file, fs, data_chunks, keys);
}

dstd::Vector<dstd::String> BloomFold::dims_of(const AutoKeys& keys) const {
    dstd::Vector<dstd::String> dims = config_.extra_dimensions;
    for (const AutoKey& key : keys) dims.push_back(key.name);
    return dims;
}

void BloomFold::continue_file(const trace::index::Snapshot* snapshot,
                              const trace::index::FileRef* file,
                              std::uint64_t next_chunk) {
    continue_snapshot_ = snapshot;
    continue_file_ = file;
    continue_next_ = next_chunk;
}

dstd::Result<BloomFold::TierPlan> BloomFold::begin_write(dstd::CStringView file,
                                                         FileState& fs) {
#if DFTRACER_UTILS_TEST_PROBES
    if (g_fail_tier_write.load())
        return common::make_error<"the tier write of {} failed">(
            common::ErrorCode::Io, file.c_str());
#endif
    auto& sp = fs.spill;
    TierPlan plan;
    AutoKeys continued;
    if (continue_snapshot_ != nullptr) {
        if (!sp.acc) begin_file(fs);
        if (seed_error_) return *seed_error_;
        sp.next = std::max(sp.next, continue_next_);
        for (const dstd::String& dim : fs.seeded_dims)
            continued.push_back({dim, intern_->get_or_insert(dim), false});
    }
    if (!sp.acc) sp.acc.emplace(config_);
    // A whole-file read fills every checkpoint, so any gap below the last one
    // is an empty chunk for an unobserved member, unless its run wrote it
    // already.
    plan.next = sp.next;
    plan.end = fs.chunks.empty()
                   ? sp.next
                   : std::max(sp.next, fs.chunks.rbegin()->first + 1);
    if (continue_snapshot_ == nullptr) {
        plan.keys = auto_keys(file, fs);
    } else {
        flush_shapes(fs);
        plan.keys = std::move(continued);
    }
    plan.dims = dims_of(plan.keys);
    plan.last = true;
    return plan;
}

void BloomFold::begin_file(FileState& fs) {
    auto& sp = fs.spill;
    sp.acc.emplace(config_);
    // The new chunks start past the stored ones: a run never writes the old
    // checkpoints, and the seeded records hold their stats before any run's
    // chunks fold into them.
    sp.next = continue_next_;
    sp.final_upto = continue_next_;
    auto seeded = BV::seed_accumulator(*continue_snapshot_, *continue_file_,
                                       config_, *sp.acc);
    if (!seeded) {
        seed_error_ = seeded.error();
        return;
    }
    fs.seeded_dims = std::move(*seeded);
}

dstd::Optional<BloomFold::NextState> BloomFold::next_state(
    const FileState& fs, const TierPlan& plan,
    std::uint64_t empty_bytes) const {
    const auto& pending = fs.spill.pending;
    if (plan.pending < pending.size()) {
        const auto& chunk = pending[plan.pending].chunk;
        if (chunk) return NextState{0, encode_bytes(&*chunk, nullptr)};
        return NextState{empty_bytes, encode_bytes(nullptr, nullptr)};
    }
    if (plan.next >= plan.end) return dstd::nullopt;
    if (auto it = fs.chunks.find(plan.next); it != fs.chunks.end()) {
        const auto ac = fs.auto_chunks.find(plan.next);
        return NextState{0, encode_bytes(&it->second, ac == fs.auto_chunks.end()
                                                          ? nullptr
                                                          : &ac->second)};
    }
    return NextState{empty_bytes, encode_bytes(nullptr, nullptr)};
}

std::uint64_t BloomFold::encode_bytes(const ChunkState* chunk,
                                      const AutoChunk* fields) const {
    // The log's open block and its entries, which a chunk's records may
    // leave up to one block of 256 KiB past their bytes, and the hashes the
    // fold of the chunk reads.
    constexpr std::uint64_t LOG_SLACK = std::uint64_t{512} << 10;
    std::uint64_t values = 0;
    std::uint64_t copies = 0;
    if (chunk != nullptr) {
        values += chunk->statistics.name_counts.size();
        for (const auto& v : chunk->extra_values) values += v.size();
        // The statistics record and the copy its encode makes, and the
        // records of the blooms.
        copies +=
            2 * chunk->statistics.heap_bytes() + written_bloom_bytes(*chunk);
    }
    // The chunk's own copy of the auto values' text, which assemble() makes.
    if (fields != nullptr)
        for (const auto& [k, f] : *fields) {
            values += value_count(f);
            for (std::uint32_t id : f.values)
                copies += intern_->resolve(id).size();
            for (const dstd::String& text : f.texts) copies += text.size();
        }
    return LOG_SLACK + values * sizeof(std::uint64_t) + copies;
}

std::uint64_t BloomFold::empty_chunk_bytes() const {
    ChunkState chunk;
    BV::init_chunk_state(chunk, config_, config_.extra_dimensions);
    return chunk_bytes(&chunk, nullptr);
}

void BloomFold::drop_unkept(ChunkJob& job, const TierPlan& plan) const {
    dstd::HashSet<dstd::StringView> kept;
    dstd::HashSet<dstd::StringView> absence;
    for (const AutoKey& key : plan.keys)
        (key.absence_only ? absence : kept).insert(key.name);
    ChunkState& c = job.chunk;
    auto& dims = job.own_dims;
    const std::size_t base = config_.extra_dimensions.size();
    for (std::size_t e = dims.size(); e-- > base;) {
        if (kept.contains(dims[e])) continue;
        // An absence-only key keeps its presence, as assemble() makes it, so
        // the file's bloom of the key is skipped as in a chunk held whole.
        if (absence.contains(dims[e])) {
            if (e < c.extra_dim_stats.size())
                c.extra_dim_stats[e].zone = ZonemapBuilder();
            if (e < c.extra_values.size()) c.extra_values[e] = {};
            if (e < c.extra_bloom_skip.size()) c.extra_bloom_skip[e] = 1;
            continue;
        }
        auto drop = [e](auto& v) {
            if (e < v.size())
                v.erase(v.begin() + static_cast<std::ptrdiff_t>(e));
        };
        drop(c.extra_blooms);
        drop(c.extra_dim_stats);
        drop(c.extra_values);
        drop(c.extra_value_hashes);
        drop(c.extra_bloom_skip);
        drop(c.extra_bloom_on);
        dims.erase(dims.begin() + static_cast<std::ptrdiff_t>(e));
    }
}

bool BloomFold::next_job(FileState& fs, TierPlan& plan, ChunkJob& job) {
    auto& pending = fs.spill.pending;
    if (plan.pending < pending.size()) {
        auto& pc = pending[plan.pending];
        ++plan.taken;
        job.checkpoint = pc.checkpoint++;
        if (pc.chunk) {
            job.chunk = std::move(*pc.chunk);
            job.own_dims = std::move(pc.dims);
            if (plan.last) drop_unkept(job, plan);
        } else {
            job.shared_dims = &config_.extra_dimensions;
            BV::init_chunk_state(job.chunk, config_, job.dims());
            assemble(job.chunk, nullptr, job.dims(), {});
        }
        if (pc.checkpoint == pc.end && ++plan.pending == pending.size()) {
            pending.clear();
            plan.pending = 0;
        }
        return true;
    }
    if (plan.next >= plan.end) return false;
    ++plan.taken;
    // Field by field, so the job keeps the room it opened.
    ChunkJob taken = take_chunk(fs, plan.next++);
    job.checkpoint = taken.checkpoint;
    job.chunk = std::move(taken.chunk);
    job.fields = std::move(taken.fields);
    job.keys = &plan.keys;
    job.shared_dims = &plan.dims;
    return true;
}

void BloomFold::erase_unkept(trace::index::FileBuild& build, FileState& fs,
                             TierPlan& plan) {
    if (plan.erased) return;
    plan.erased = true;
    // The runs hold every candidate path's evidence. The paths the selection
    // did not keep are erased from them, after the queued chunks are put.
    dstd::HashSet<std::uint32_t> kept;
    for (const AutoKey& key : plan.keys)
        if (!key.absence_only) kept.insert(key.id);
    for (std::uint32_t k : fs.spill.key_union)
        if (!kept.contains(k))
            for (auto ext : {trace::index::store::IndexExtension::Zonemap,
                             trace::index::store::IndexExtension::Bloom,
                             trace::index::store::IndexExtension::Counts})
                trace::index::erase_path(build, ext, intern_->resolve(k));
}

coro::CoroTask<dstd::Result<void>> BloomFold::erase_unkept(
    trace::index::FileBuild& build, FileState& fs, TierPlan& plan,
    trace::index::Claim* held) {
    if (plan.erased) co_return dstd::Result<void>{};
    plan.erased = true;
    dstd::HashSet<std::uint32_t> kept;
    for (const AutoKey& key : plan.keys)
        if (!key.absence_only) kept.insert(key.id);
    for (std::uint32_t k : fs.spill.key_union) {
        if (kept.contains(k)) continue;
        for (auto ext : {trace::index::store::IndexExtension::Zonemap,
                         trace::index::store::IndexExtension::Bloom,
                         trace::index::store::IndexExtension::Counts})
            trace::index::erase_path(build, ext, intern_->resolve(k));
        if (auto* due = trace::index::due_claim(held)) {
            auto staged = co_await due->stage();
            if (!staged) co_return staged;
        }
    }
    co_return dstd::Result<void>{};
}

void BloomFold::encode_job(ChunkJob& job) const {
    if (job.keys != nullptr)
        assemble(job.chunk, &job.fields, job.dims(), *job.keys);
    BV::encode_chunk(job.records, job.checkpoint, job.chunk, job.dims(),
                     config_);
    BV::drop_encoded(job.chunk);
}

coro::CoroTask<void> BloomFold::encode_task(const BloomFold* fold,
                                            ChunkJob* job) {
#if DFTRACER_UTILS_TEST_PROBES
    if (auto* probe = g_encode_probe.load()) probe();
#endif
    fold->encode_job(*job);
    // What the encode made is measured now, so the job waits for its put with
    // no room open.
    job->room.end();
    co_return;
}

void BloomFold::commit_job(trace::index::FileBuild& build, FileState& fs,
                           TierPlan& plan, ChunkJob& job) {
    if (job.keys != nullptr) erase_unkept(build, fs, plan);
    // The puts take the room of the records they copy, block by block, so a
    // run's puts never stack on the chunks they replace.
    job.records.replay(build);
    BV::fold_chunk(*fs.spill.acc, job.chunk, job.dims(), config_);
}

void BloomFold::write_absences(trace::index::FileBuild& build,
                               const SpillState::SpilledChunk& spilled,
                               const TierPlan& plan) const {
    // A run wrote the records of every auto key it met; one the selection kept
    // only as absence entries still owes the chunks that lacked it.
    dstd::HashSet<std::uint32_t> had(spilled.keys.begin(), spilled.keys.end());
    for (std::uint64_t cp = spilled.checkpoint; cp < spilled.end; ++cp)
        for (const AutoKey& key : plan.keys)
            if (!had.contains(key.id))
                BV::write_absent_extra(build, cp, key.name, spilled.events,
                                       config_);
}

dstd::Result<void> BloomFold::end_write(trace::index::FileBuild& build,
                                        FileState& fs, TierPlan& plan) {
    erase_unkept(build, fs, plan);
    for (const auto& spilled : fs.spill.keys)
        write_absences(build, spilled, plan);
    fs.auto_chunks.clear();
    const bool cataloged = writes_catalog();
    if (cataloged) {
        auto joined = join_stored_catalog(fs);
        if (!joined) return joined;
        put_catalog_paths(build, fs.paths, *intern_);
    } else {
        build.clear(trace::index::store::IndexExtension::Catalog);
    }
    BV::finish_file(build, *fs.spill.acc, config_, plan.dims, cataloged);
    return {};
}

coro::CoroTask<dstd::Result<void>> BloomFold::end_write(
    trace::index::FileBuild& build, FileState& fs, TierPlan& plan,
    trace::index::Claim* held) {
    auto erased = co_await erase_unkept(build, fs, plan, held);
    if (!erased) co_return erased;
    for (const auto& spilled : fs.spill.keys) {
        dstd::HashSet<std::uint32_t> had(spilled.keys.begin(),
                                         spilled.keys.end());
        for (std::uint64_t cp = spilled.checkpoint; cp < spilled.end; ++cp) {
            for (const AutoKey& key : plan.keys) {
                if (had.contains(key.id)) continue;
                BV::write_absent_extra(build, cp, key.name, spilled.events,
                                       config_);
                if (auto* due = trace::index::due_claim(held)) {
                    auto staged = co_await due->stage();
                    if (!staged) co_return staged;
                }
            }
        }
    }
    fs.auto_chunks.clear();
    const bool cataloged = writes_catalog();
    if (cataloged) {
        auto joined = join_stored_catalog(fs);
        if (!joined) co_return joined;
        auto put = co_await put_catalog_paths(build, fs.paths, *intern_,
                                              charge_.get(), held);
        if (!put) co_return put;
    }
    // Each step of file records is a unit, whose room ends before the build
    // stages.
    std::uint64_t most =
        common::constants::file_admission::FINAL_WRITE_STEP_BYTES;
    BV::FinishCursor cursor;
    for (;;) {
        bool done = false;
        {
            auto room = co_await trace::index::step_room(
                charge_.get(), most,
                [&](std::uint64_t bytes) {
                    return BV::finish_bytes(*fs.spill.acc, config_, plan.dims,
                                            cursor, bytes);
                },
                "the final write of a tier", held);
            if (!room) co_return room.error();
            done = BV::finish_step(build, *fs.spill.acc, config_, plan.dims,
                                   cataloged, cursor, most);
        }
        if (auto* due = trace::index::due_claim(held)) {
            auto staged = co_await due->stage();
            if (!staged) co_return staged;
        }
        if (done) break;
    }
    if (!cataloged) build.clear(trace::index::store::IndexExtension::Catalog);
    co_return dstd::Result<void>{};
}

bool BloomFold::writes_catalog() const {
    return continue_snapshot_ == nullptr ||
           trace::index::extension_current(
               *continue_snapshot_, *continue_file_,
               trace::index::store::IndexExtension::Catalog);
}

dstd::Result<void> BloomFold::join_stored_catalog(FileState& fs) const {
    if (continue_snapshot_ == nullptr) return {};
    return join_catalog_paths(fs.paths, *intern_, *continue_snapshot_,
                              *continue_file_);
}

void BloomFold::write_chunks(trace::index::FileBuild& build, FileState& fs,
                             TierPlan& plan) {
    for (;;) {
        ChunkJob job;
        if (!next_job(fs, plan, job)) break;
        encode_job(job);
        commit_job(build, fs, plan, job);
    }
}

dstd::Result<void> BloomFold::write_file(trace::index::FileBuild& build,
                                         dstd::CStringView file,
                                         FileState& fs) {
    auto plan = begin_write(file, fs);
    if (!plan) return plan.error();
    write_chunks(build, fs, *plan);
    return end_write(build, fs, *plan);
}

std::uint64_t BloomFold::window_bytes() const {
    return spills()
               ? std::max<std::uint64_t>(
                     spill_share_ / common::constants::file_admission::
                                        SPILL_WINDOW_DIVISOR,
                     common::constants::file_admission::MIN_SPILL_RUN_BYTES)
               : common::constants::file_admission::ENCODE_WINDOW_BYTES;
}

coro::CoroTask<dstd::Result<void>> BloomFold::write_jobs(
    trace::index::FileBuild& build, FileState& fs, TierPlan& plan,
    trace::index::Claim* held) {
    coro::Executor* executor = coro::Executor::current();
    if (executor == nullptr) {
        write_chunks(build, fs, plan);
        co_return dstd::Result<void>{};
    }
    // Workers encode the next chunks while this task puts and folds the oldest
    // in checkpoint order, within window_bytes and always one. The jobs live
    // in this frame, which outlives the scope's join, so an encoder still
    // running when this task stops never writes into freed memory.
    const std::size_t depth = std::max<std::size_t>(executor->concurrency(), 1);
    // The window bounds the rooms the jobs open on the file's meter: what an
    // encode makes past its chunk, and a chunk the job makes.
    const std::uint64_t window = window_bytes();
    std::uint64_t window_open = 0;
#if DFTRACER_UTILS_TEST_PROBES
    std::uint64_t window_peak = 0;
#endif
    const std::uint64_t empty_bytes = empty_chunk_bytes();
    dstd::Vector<dstd::UniquePtr<ChunkJob>> jobs(depth);
    dstd::Optional<dstd::Error> failed;
    bool stopped = false;
    auto stream = [&](coro::Scope& scope) -> coro::CoroTask<void> {
#if DFTRACER_UTILS_TEST_PROBES
        struct EndProbe {
            ~EndProbe() {
                if (auto* probe = g_window_end_probe.load()) probe();
            }
        } end_probe;
#endif
        dstd::Vector<dstd::Optional<coro::SpawnFuture<void>>> encoded(depth);
        std::size_t head = 0;
        std::size_t tail = 0;
        for (;;) {
            // After a failure only the jobs already spawned finish.
            while (!failed && !stopped && tail - head < depth) {
                const auto next = next_state(fs, plan, empty_bytes);
                if (!next) break;
                // A job opens its room before it is spawned. One past the
                // window or the file's room runs alone, as the one item that
                // moves the write on.
                const bool first = tail == head;
                const std::uint64_t bytes = next->made + next->output;
                if (!first && window_open + bytes > window) break;
                auto job = dstd::make_unique<ChunkJob>();
                if (charge_) {
                    auto room = charge_->open(bytes);
                    if (!room && !first) break;
                    if (!room && plan.is_run &&
                        (tail != 0 || !plan.needs_one)) {
                        auto spare = co_await trace::index::spare_room(
                            charge_.get(), bytes, held);
                        if (!spare) failed = spare.error();
                        stopped = !failed && !spare->has_value();
                        if (failed || stopped) break;
                        room = std::move(**spare);
                    }
                    if (!room) {
                        auto alone = co_await trace::index::unit_room(
                            charge_.get(), bytes, "a tier encode", held);
                        if (!alone) {
                            failed = alone.error();
                            break;
                        }
                        room = std::move(*alone);
                    }
                    job->room = std::move(*room);
                }
                job->bytes = bytes;
                window_open += bytes;
#if DFTRACER_UTILS_TEST_PROBES
                window_peak = std::max(window_peak, window_open);
#endif
                next_job(fs, plan, *job);
                const std::size_t slot = tail % depth;
                jobs[slot] = std::move(job);
                ChunkJob* raw = jobs[slot].get();
                encoded[slot].emplace(scope.spawn_future(
                    [this, raw]() { return encode_task(this, raw); }));
                ++tail;
#if DFTRACER_UTILS_TEST_PROBES
                trace::index::event_cost::note_max(g_window_jobs_peak,
                                                   tail - head);
#endif
            }
            if (head == tail) break;
            const std::size_t slot = head % depth;
            coro::SpawnFuture<void>& done = *encoded[slot];
            co_await done;
            if (!failed && jobs[slot]->keys != nullptr) {
                auto erased = co_await erase_unkept(build, fs, plan, held);
                if (!erased) failed = erased.error();
            }
            if (!failed) commit_job(build, fs, plan, *jobs[slot]);
            window_open -= jobs[slot]->bytes;
            encoded[slot].reset();
            jobs[slot].reset();
            ++head;
            // A bounded unit of puts ends with each chunk: the claim stages
            // the build once it is due.
            if (!failed && held != nullptr &&
                trace::index::stage_due(held->build())) {
                auto staged = co_await held->stage();
                if (!staged) failed = staged.error();
            }
        }
    };
    co_await coro::with_scope(stream);
#if DFTRACER_UTILS_TEST_PROBES
    g_window_limit.store(window);
    trace::index::event_cost::note_max(g_window_peak, window_peak);
#endif
    if (failed) co_return *failed;
    co_return dstd::Result<void>{};
}

coro::CoroTask<dstd::Result<void>> BloomFold::write_file_on_pool(
    trace::index::FileBuild& build, dstd::CStringView file, FileState& fs,
    trace::index::Claim* held) {
    if (run_error_) co_return *run_error_;
    auto plan = begin_write(file, fs);
    if (!plan) co_return plan.error();
    auto wrote = co_await write_jobs(build, fs, *plan, held);
    if (!wrote) co_return wrote;
    co_return co_await end_write(build, fs, *plan, held);
}

std::uint64_t BloomFold::resident_bytes(const FileState& fs,
                                        std::uint64_t cp) const {
    const auto it = fs.chunks.find(cp);
    const auto ac = fs.auto_chunks.find(cp);
    return chunk_bytes(it == fs.chunks.end() ? nullptr : &it->second,
                       ac == fs.auto_chunks.end() ? nullptr : &ac->second);
}

void BloomFold::finish_upto(FileState& fs, std::uint64_t upto) const {
    auto& sp = fs.spill;
    if (sp.final_upto >= upto) return;
    for (auto it = fs.chunks.lower_bound(sp.final_upto);
         it != fs.chunks.end() && it->first < upto; ++it)
        sp.resident += resident_bytes(fs, it->first);
    sp.final_upto = upto;
}

std::uint64_t BloomFold::written_bloom_bytes(const ChunkState& chunk) const {
    std::uint64_t n = 0;
    for (std::size_t b = 0; b < chunk.fixed_blooms.size(); ++b)
        if (chunk.fixed_bloom_on[b])
            n += chunk.fixed_blooms[b].filter().size_bytes();
    for (std::size_t e = 0;
         e < chunk.extra_blooms.size() && e < chunk.extra_bloom_on.size(); ++e)
        if (chunk.extra_bloom_on[e])
            n += chunk.extra_blooms[e].filter().size_bytes();
    return n;
}

std::uint64_t BloomFold::chunk_bytes(const ChunkState* chunk,
                                     const AutoChunk* fields) const {
    // Held bytes plus what the chunk's records take in a run buffer.
    constexpr std::uint64_t ENTRY = 64;
    std::uint64_t n = 0;
    auto dim = [&](const auto& ds) {
        n += sizeof(ds) + ds.zone.bounds().bounds_bytes() +
             ds.zone.bounds().heap_bytes();
        n += ds.counts.distinct_count() * ENTRY * 2 + ds.counts.key_bytes();
    };
    if (chunk != nullptr) {
        const ChunkState& c = *chunk;
        n += sizeof(ChunkState) + 2 * written_bloom_bytes(c) +
             c.value_text.capacity();
        for (const auto& v : c.extra_values)
            n += v.capacity() * sizeof(dstd::StringView);
        for (const auto& ds : c.fixed_dim_stats) dim(ds);
        for (const auto& ds : c.extra_dim_stats) dim(ds);
        n += c.statistics.heap_bytes();
    }
    if (fields != nullptr)
        for (const auto& [k, f] : *fields) {
            n += sizeof(AutoField) + ENTRY + f.values.size() * 8;
            for (const dstd::String& text : f.texts)
                n += sizeof(dstd::String) + text.capacity();
            dim(f.stats);
            if (key_blooms(k) && !f.overflow &&
                f.stats.zone.bounds().type() == BoundType::String)
                n += 2 *
                     bloom_bytes(value_count(f), config_.false_positive_rate);
        }
    return n;
}

void BloomFold::enable_spill(std::uint64_t share,
                             trace::index::FileBuild& build) {
    spill_share_ = share;
    build_ = &build;
}

std::uint64_t BloomFold::next_run_bytes() const {
    if (files_.empty()) return 0;
    const auto next =
        next_state(files_.begin()->second, TierPlan{}, empty_chunk_bytes());
    return next ? next->made + next->output : 0;
}

coro::CoroTask<bool> BloomFold::write_run(bool needs_one) {
    return put_run(nullptr, needs_one);
}

coro::CoroTask<bool> BloomFold::put_run(trace::index::Claim* held,
                                        bool needs_one) {
    const bool was_pending = spill_pending_;
    spill_pending_ = false;
    if (files_.empty()) co_return true;
    FileState& fs = files_.begin()->second;
    auto& sp = fs.spill;
    if (sp.pending.empty()) co_return true;
    if (!sp.acc) sp.acc.emplace(config_);
    dstd::UniquePtr<trace::index::Claim> own;
    if (held == nullptr) {
        own = co_await trace::index::claim(*build_);
        held = own.get();
    }
    // A plan with no chunk range takes the queued chunks only.
    TierPlan run;
    run.is_run = true;
    run.needs_one = needs_one;
    // A failed stage leaves its error in the build, so its commit fails.
    auto wrote = co_await write_jobs(held->build(), fs, run, held);
    if (!wrote) {
        if (!run_error_) run_error_ = wrote.error();
        co_return true;
    }
    const bool ended_early = !sp.pending.empty();
    if (ended_early) {
        spill_pending_ = needs_one || was_pending;
        if (run.taken == 0) co_return false;
        sp.pending.erase(
            sp.pending.begin(),
            sp.pending.begin() + static_cast<std::ptrdiff_t>(run.pending));
#if DFTRACER_UTILS_TEST_PROBES
        g_bloom_runs_ended.fetch_add(1, std::memory_order_relaxed);
#endif
    }
    auto staged = co_await held->stage();
    if (staged) {
        ++sp.runs;
        sp.run_bytes = 0;
        for (const auto& left : sp.pending) sp.run_bytes += left.bytes;
#if DFTRACER_UTILS_TEST_PROBES
        trace::index::event_cost::note_max(g_spill_runs_peak, sp.runs);
        if (auto* probe = g_bloom_run_staged_probe.load())
            probe(files_.begin()->first);
#endif
    }
    co_return true;
}

coro::CoroTask<void> BloomFold::spill_now(std::uint64_t want,
                                          trace::index::Claim* held) {
    if (!spills() || files_.empty()) co_return;
    FileState& fs = files_.begin()->second;
    auto& sp = fs.spill;
    // A chunk below the newest one opened gets no more events.
    if (sp.newest) {
        const std::uint64_t upto = *sp.newest + (held != nullptr ? 1 : 0);
        finish_upto(fs, upto);
        if (sp.next < upto) spill(fs, upto);
    }
    // A run frees less than its write holds below a floor: a file past its
    // mark with room for its next unit writes few large runs, not one per
    // edge.
    using common::constants::file_admission::MIN_SPILL_RUN_BYTES;
    using common::constants::file_admission::SPILL_WINDOW_DIVISOR;
    if (sp.pending.empty()) co_return;
    if (sp.run_bytes <
            trace::index::doubled_run_bytes(
                MIN_SPILL_RUN_BYTES / SPILL_WINDOW_DIVISOR, sp.runs) &&
        charge_ && charge_->fits(want))
        co_return;
    co_await put_run(held, false);
}

std::uint64_t BloomFold::chunk_resident_bytes(std::uint64_t cp) const {
    return files_.empty() ? 0 : resident_bytes(files_.begin()->second, cp);
}

std::size_t BloomFold::spill_runs() const {
    if (files_.empty()) return 0;
    const auto& sp = files_.begin()->second.spill;
    return sp.runs + (sp.run_bytes > 0 ? 1 : 0);
}

std::uint64_t BloomFold::run_limit(std::uint64_t share,
                                   std::size_t runs) noexcept {
    return trace::index::doubled_run_bytes(
        std::max<std::uint64_t>(
            share / common::constants::file_admission::SPILL_WINDOW_DIVISOR,
            common::constants::file_admission::MIN_SPILL_RUN_BYTES),
        runs);
}

void BloomFold::chunk_started(FileState& fs, std::uint64_t cp) {
    if (fs.spill.max_seen && cp <= *fs.spill.max_seen) return;
    fs.spill.max_seen = cp;
    finish_upto(fs, cp);
    if (fs.spill.resident > spill_share_ || (pressed() && fs.spill.next < cp))
        spill(fs, cp);
}

void BloomFold::spill(FileState& fs, std::uint64_t upto) {
    auto& sp = fs.spill;
    due_.store(false, std::memory_order_relaxed);
    // spill_now() may have queued past the chunks open() finished.
    upto = std::max(upto, sp.next);
    if (!sp.acc) sp.acc.emplace(config_);
    for (std::uint64_t cp = sp.next; cp < upto; ++cp) {
        const auto held = fs.chunks.lower_bound(cp);
        const std::uint64_t gap_end =
            held == fs.chunks.end() ? upto : std::min(held->first, upto);
        if (cp < gap_end) {
            sp.keys.push_back({cp, gap_end, 0, {}});
            sp.pending.push_back({cp, gap_end, 0, {}, dstd::nullopt});
            cp = gap_end;
            if (cp == upto) break;
        }
        const std::uint64_t bytes = resident_bytes(fs, cp);
        sp.run_bytes += bytes;
        AutoKeys own;
        if (auto ac = fs.auto_chunks.find(cp); ac != fs.auto_chunks.end()) {
            for (const auto& [k, f] : ac->second) {
                own.push_back({dstd::String(intern_->resolve(k)), k, false});
                summarize(fs.evidence[k], f, key_blooms(k), key_zones(k));
            }
            std::sort(own.begin(), own.end(),
                      [](const AutoKey& a, const AutoKey& b) {
                          return a.name < b.name;
                      });
        }
        ChunkState chunk = assemble_chunk(fs, cp, dims_of(own), own);
        sp.events += chunk.statistics.total_events;
        dstd::Vector<std::uint32_t> ids;
        ids.reserve(own.size());
        for (const AutoKey& key : own) {
            ids.push_back(key.id);
            sp.key_union.insert(key.id);
        }
        sp.keys.push_back(
            {cp, cp + 1, chunk.statistics.total_events, std::move(ids)});
        sp.pending.push_back(
            {cp, cp + 1, bytes, dims_of(own), std::move(chunk)});
    }
    sp.next = upto;
    sp.resident = 0;
    // Pressure queues chunks sooner but never writes a run under run_limit,
    // so a file keeps at most MAX_SPILL_RUNS runs.
    if (sp.run_bytes > run_limit(spill_share_, sp.runs)) spill_pending_ = true;
}

dstd::Vector<dstd::String> BloomFold::extra_captures() const {
    dstd::Vector<dstd::String> out;
    for (const dstd::String& dim : config_.extra_dimensions)
        if (captures_nested() && build::is_nested_dimension(dim))
            out.push_back(build::dimension_capture(dim));
    return out;
}

dstd::Result<void> BloomFold::step(
    const trace::views::detail::FoldBatch& batch) {
    observe(open(batch, spill_lag(batch.unit.checkpoint_idx)), batch);
    return {};
}

BloomFold::Lane BloomFold::open(const trace::views::detail::FoldBatch& batch,
                                std::uint64_t lag) {
    const dstd::StringView file = batch.unit.file_path.str();
    if (!last_state_ || last_file_ != file) {
        last_state_ = &files_[file];
        last_file_.assign(file);
    }
    FileState& fs = *last_state_;
    if (fs.index_path.empty()) fs.index_path = batch.unit.index_path;
    fs.members.read(batch.unit.members);

    if (continue_snapshot_ != nullptr && !fs.spill.acc) begin_file(fs);

    const std::uint64_t cp = batch.unit.checkpoint_idx;
    auto it = fs.chunks.find(cp);
    if (it == fs.chunks.end()) {
        it = fs.chunks.emplace(cp, ChunkState{}).first;
        BV::init_chunk_state(it->second, config_, config_.extra_dimensions);
    }
    if (!fs.spill.newest || cp > *fs.spill.newest) fs.spill.newest = cp;
    if (spills() && cp >= lag) chunk_started(fs, cp - lag);
    Lane lane;
    lane.chunk_ = &it->second;
    lane.auto_chunk_ = &fs.auto_chunks[cp];

    for (const auto& e : batch.events)
        if (e.phase != trace::RecordPhase::Metadata)
            observe_shape(fs, e.schema_leaves);
    return lane;
}

void BloomFold::observe(const Lane& lane,
                        const trace::views::detail::FoldBatch& batch) {
    const std::size_t before = lane.auto_chunk_->size();
    feeder_.feed(*lane.chunk_, *lane.auto_chunk_, batch);
    // Each CHECK_FIELDS new auto fields read the meter.
    constexpr std::size_t CHECK_FIELDS = 256;
    if (charge_ &&
        lane.auto_chunk_->size() / CHECK_FIELDS != before / CHECK_FIELDS &&
        charge_->due())
        due_.store(true, std::memory_order_relaxed);
}

void BloomFold::drop_unit(const trace::views::detail::ScanUnit& unit) {
    auto it = files_.find(unit.file_path.str());
    if (it == files_.end()) return;
    it->second.chunks.erase(unit.checkpoint_idx);
    it->second.auto_chunks.erase(unit.checkpoint_idx);
}

dstd::Result<void> BloomFold::merge(trace::views::detail::Fold& slice) {
    auto& other = static_cast<BloomFold&>(slice);
    last_state_ = nullptr;
    for (auto& [file, ofs] : other.files_) {
        flush_shapes(ofs);
        FileState& fs = files_[file];
        if (fs.index_path.empty()) fs.index_path = ofs.index_path;
        fs.members.merge(ofs.members);
        for (auto& [cp, ochunk] : ofs.chunks) {
            auto it = fs.chunks.find(cp);
            if (it == fs.chunks.end()) {
                fs.chunks.emplace(cp, std::move(ochunk));
            } else {
                BV::merge_chunk_state(it->second, ochunk);
            }
        }
        for (auto& [cp, oac] : ofs.auto_chunks) {
            AutoChunk& ac = fs.auto_chunks[cp];
            for (auto& [k, of] : oac) {
                AutoField& f = ac[k];
                BV::merge_dimension_stats(f.stats, of.stats);
                if (f.overflow || of.overflow) {
                    f.overflow = true;
                    f.values.clear();
                    f.texts = {};
                    continue;
                }
                if (f.texts.empty() && of.texts.empty()) {
                    f.values.insert(of.values.begin(), of.values.end());
                } else {
                    // A value one side holds by id and the other as text
                    // counts once: both sides go to text first.
                    for (std::uint32_t id : f.values)
                        f.texts.emplace_back(intern_->resolve(id));
                    for (std::uint32_t id : of.values)
                        f.texts.emplace_back(intern_->resolve(id));
                    f.values = {};
                    for (dstd::String& text : of.texts)
                        f.texts.push_back(std::move(text));
                    std::sort(f.texts.begin(), f.texts.end());
                    f.texts.erase(std::unique(f.texts.begin(), f.texts.end()),
                                  f.texts.end());
                }
                if (value_count(f) > config_.auto_max_distinct) {
                    f.overflow = true;
                    f.values.clear();
                    f.texts = {};
                }
            }
        }
        for (const auto& [path, o] : ofs.paths)
            trace::index::store::merge(fs.paths[path], o);
    }
    return {};
}

coro::CoroTask<dstd::Result<bool>> BloomFold::finalize(
    const trace::views::detail::CoverageSet& covered) {
    bool wrote = false;

    dstd::HashMap<dstd::String, trace::index::Snapshot> snapshots;
    for (auto& [file, fs] : files_) {
        // A chunk missing from a partial read would persist as an empty pruner
        // entry that later reads as "no events".
        const auto pending =
            pending_extension(snapshots, covered.covers_file(file), file,
                              fs.index_path, !fs.chunks.empty(), "bloom delta",
                              trace::index::store::IndexExtension::Stats);
        if (!pending) continue;
        const dstd::String& logical = *pending;
        // Stamped with the members the scan read: none known, or other
        // members in the index now, writes nothing.
        const auto members = fs.members.stat();
        if (!members) continue;

        // A locked or read-only index persists nothing rather than failing the
        // query.
        auto rebuild = rebuild_from(fs.index_path, logical, *members,
                                    trace::index::store::IndexExtension::Stats,
                                    schema_, is_own_schema_);
        if (rebuild && !rebuild->build) continue;
#if DFTRACER_UTILS_TEST_PROBES
        if (auto* probe = g_bloom_checked_probe.load(); probe && rebuild)
            probe(file);
#endif
        dstd::String failure;
        if (rebuild) {
            const auto written =
                co_await write_file_on_pool(*rebuild->build, file, fs, nullptr);
            if (!written) failure = dstd::String(written.error().message());
        } else {
            failure = dstd::String(rebuild.error().message());
        }
        if (failure.empty()) {
            auto committed = co_await rebuild->build->commit();
            if (!committed && trace::index::is_conflict(committed.error()))
                continue;
            if (!committed) failure = dstd::String(committed.error().message());
        }
        if (!failure.empty()) {
            DFTRACER_UTILS_LOG_WARN("bloom materialization skipped for {}: {}",
                                    fs.index_path, failure);
            continue;
        }
        wrote = true;
    }

    co_return wrote;
}

dstd::Result<void> BloomFold::write(trace::index::FileBuild& build) {
    if (written_) {
        if (write_error_) return *write_error_;
        return {};
    }
    if (files_.empty()) return {};
    FileState& fs = files_.begin()->second;
    if (fs.chunks.empty() && fs.spill.next == 0) return {};
    if (run_error_) return *run_error_;
    return write_file(build, files_.begin()->first, fs);
}

coro::CoroTask<void> BloomFold::write_on_pool(trace::index::FileBuild& build,
                                              trace::index::Claim* held) {
    if (written_ || files_.empty()) co_return;
    FileState& fs = files_.begin()->second;
    if (fs.chunks.empty() && fs.spill.next == 0) co_return;
    auto written =
        co_await write_file_on_pool(build, files_.begin()->first, fs, held);
    written_ = true;
    if (!written) write_error_ = written.error();
}

}  // namespace dftracer::utils::trace::index::extensions
