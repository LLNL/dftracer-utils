// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/hash/value_hash.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/event.h>
#include <dftracer/utils/trace/index/extensions/kinds/payloads.h>
#include <dftracer/utils/trace/index/extensions/scalable_bloom_filter.h>
#include <dftracer/utils/trace/index/schemas/dft/bloom_core.h>
#include <dftracer/utils/trace/index/schemas/dft/chunk_statistics.h>
#include <dftracer/utils/trace/index/tables.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <cstring>
#include <limits>

using dftracer::utils::trace::index::extensions::ScalableBloomFilter;
namespace dftracer::utils::trace::index::schemas::dft {

namespace {

constexpr dstd::StringView DIM_NAME = "name";
constexpr dstd::StringView DIM_CAT = "cat";
constexpr dstd::StringView DIM_PID = "pid";
constexpr dstd::StringView DIM_TID = "tid";
constexpr dstd::StringView DIM_PID_TID = "pid_tid";
constexpr dstd::StringView DIM_HHASH = "hhash";
constexpr dstd::StringView DIM_FHASH = "fhash";
constexpr dstd::StringView DIM_SHASH = "shash";
constexpr dstd::StringView DIM_TS = "ts";
constexpr dstd::StringView DIM_DUR = "dur";
constexpr dstd::StringView DIM_TE = "te";

constexpr std::array<dstd::StringView, BloomCore::BfCount> FIXED_BLOOM_NAMES = {
    DIM_NAME, DIM_CAT, DIM_PID, DIM_TID, DIM_HHASH, DIM_FHASH, DIM_SHASH};

constexpr std::array<dstd::StringView, BloomCore::FdCount> FIXED_DIM_NAMES = {
    DIM_NAME,  DIM_CAT,   DIM_PID,   DIM_TID, DIM_PID_TID,
    DIM_HHASH, DIM_FHASH, DIM_SHASH, DIM_TS,  DIM_DUR};

using trace::index::store::IndexExtension;

// A named dimension that is a fixed one writes nothing: the fixed dimension
// holds the field and an empty extra would replace its evidence.
bool shadows_fixed(const BloomCore::ChunkIndexerConfig& config,
                   dstd::StringView dim) {
    return config.fixed_dimensions &&
           std::find(FIXED_DIM_NAMES.begin(), FIXED_DIM_NAMES.end(), dim) !=
               FIXED_DIM_NAMES.end();
}

bool builds_fixed_bloom(const BloomCore::ChunkIndexerConfig& config,
                        std::size_t b) {
    return config.fixed_dimensions &&
           config.extensions.has(IndexExtension::Bloom) &&
           config.builds(FIXED_BLOOM_NAMES[b], IndexExtension::Bloom);
}
bool builds_extra_bloom(const BloomCore::ChunkIndexerConfig& config,
                        dstd::StringView dim) {
    return config.extensions.has(IndexExtension::Bloom) &&
           config.builds(dim, IndexExtension::Bloom) &&
           !shadows_fixed(config, dim);
}

// Where a file's tier records go: its build, or a worker's PutLog for
// chunk records.
template <class Sink>
class Tier {
   public:
    explicit Tier(Sink& build) : build_(build) {}

    void path(IndexExtension ext, dstd::StringView path) {
        trace::index::put_path(build_, ext, path);
    }
    void path_granule(IndexExtension ext, dstd::StringView path,
                      std::uint64_t granule, dstd::StringView payload) {
        trace::index::put_path_granule(build_, ext, path, granule, payload);
    }
    void path_file(IndexExtension ext, dstd::StringView path,
                   dstd::StringView payload) {
        trace::index::put_path_file(build_, ext, path, payload);
    }
    void posting(dstd::StringView path, std::uint64_t value_hash) {
        trace::index::put_posting(build_, path, value_hash);
    }
    void posting_granule(dstd::StringView path, std::uint64_t value_hash,
                         std::uint64_t granule) {
        trace::index::put_posting_granule(build_, path, value_hash, granule);
    }
    void chunk_statistics(std::uint64_t checkpoint_idx,
                          const BloomCore::ChunkStatistics& stats) {
        trace::index::put_chunk_statistics(build_, checkpoint_idx, stats);
    }
    void chunk_metadata(std::uint64_t checkpoint_idx,
                        const trace::index::store::ChunkMetadata& metadata) {
        trace::index::put_chunk_metadata(build_, checkpoint_idx, metadata);
    }
    void scalar_stats(const BloomCore::ChunkStatistics& stats,
                      std::uint64_t chunks) {
        trace::index::put_file_scalar_stats(build_, stats, chunks);
    }
    void pid_tid_counts(const dstd::StringViewMap<std::uint64_t>& counts) {
        trace::index::put_file_pid_tid_counts(build_, counts);
    }
    void finish(IndexExtension ext, std::uint64_t params_hash) {
        build_.finish(ext, params_hash);
    }

   private:
    Sink& build_;
};

using trace::index::extensions::BloomBuilder;
using trace::index::extensions::ExtensionOut;
using trace::index::extensions::PostingsBuilder;
using trace::index::extensions::ZonemapBuilder;

constexpr std::uint64_t NO_CAP = UINT64_MAX;

template <class T>
void put_bloom(T& t, std::uint64_t checkpoint_idx, dstd::StringView path,
               BloomBuilder& bloom) {
    ExtensionOut out{{}, NO_CAP, false};
    bloom.finish_granule(out);
    t.path_granule(IndexExtension::Bloom, path, checkpoint_idx, out.bytes);
}

template <class T>
void put_file_bloom(T& t, dstd::StringView path, BloomBuilder& bloom) {
    ExtensionOut out{{}, NO_CAP, false};
    bloom.finish_file(out);
    t.path_file(IndexExtension::Bloom, path, out.bytes);
}

// The hashes of the names a chunk or a file holds, as its postings.
PostingsBuilder name_postings(
    const dstd::StringViewMap<std::uint64_t>& name_counts) {
    PostingsBuilder postings;
    for (const auto& [name, _] : name_counts)
        postings.add_hashed(dstd::hash::value_hash_string(name));
    return postings;
}

// One dimension's statistics as a zonemap and, when its value dictionary fit
// the cap, counts. `observed` is the chunk's data events. An extra dimension
// without a value gets an absence zone.
template <class T>
void put_dimension(T& t, std::uint64_t checkpoint_idx,
                   BloomCore::ChunkDimensionStats& ds, std::uint64_t observed,
                   const BloomCore::ChunkIndexerConfig& config,
                   const BloomCore::ChunkStatistics& stats, bool extra) {
    const bool zones = config.builds(ds.dimension, IndexExtension::Zonemap);
    const bool counts = config.builds(ds.dimension, IndexExtension::Counts);
    // A chunk with no zone or counts for the dimension may match any value.
    if ((!zones && !counts) || ds.opaque) return;
    // dftracer's ts and dur are on every data event; other dimensions count.
    const bool always_present =
        config.fixed_dimensions &&
        (ds.dimension == DIM_TS || ds.dimension == DIM_DUR);
    const std::uint64_t present = always_present ? observed : ds.present;
    const bool absent = extra && present == 0;
    if (zones) {
        ds.zone.set_observed(observed);
        ds.zone.set_present(present);
        if (ds.dimension == DIM_TS && !stats.timestamp_histogram.empty())
            ds.zone.set_histogram(stats.timestamp_histogram);
        // A dimension with no value is stored only as an absence.
        const auto& b = ds.zone.bounds();
        const bool holds_values =
            b.has_bounds() || b.null_count() != 0 || b.nan_count() != 0 ||
            (b.type() == trace::index::extensions::BoundType::Mixed &&
             present != 0);
        if (absent || holds_values) {
            ExtensionOut out{{}, NO_CAP, false};
            if (ds.zone.finish_granule(out))
                t.path_granule(IndexExtension::Zonemap, ds.dimension,
                               checkpoint_idx, out.bytes);
        }
    }
    if (counts) {
        ds.counts.set_observed(observed);
        ExtensionOut out{{}, NO_CAP, false};
        if (ds.counts.finish_granule(out))
            t.path_granule(IndexExtension::Counts, ds.dimension, checkpoint_idx,
                           out.bytes);
    }
}

// A chunk's own records. They read the chunk and no file record, so
// workers encode chunks at once.
template <class T>
void encode_chunk_to(T& t, std::uint64_t checkpoint_idx,
                     BloomCore::ChunkState& chunk,
                     dstd::Span<const dstd::String> extra_dims,
                     const BloomCore::ChunkIndexerConfig& config) {
    const auto& m = config.extensions;
    const bool blooms = m.has(IndexExtension::Bloom);
    const bool zones = m.has(IndexExtension::Zonemap);
    const bool fixed = config.fixed_dimensions;
    const auto observed = chunk.statistics.total_events;

    for (std::size_t b = 0; fixed && blooms && b < BloomCore::BfCount; ++b) {
        if (!config.builds(FIXED_BLOOM_NAMES[b], IndexExtension::Bloom) ||
            chunk.fixed_bloom_skip[b])
            continue;
        put_bloom(t, checkpoint_idx, FIXED_BLOOM_NAMES[b],
                  chunk.fixed_blooms[b]);
    }
    for (std::size_t e = 0;
         blooms && e < extra_dims.size() && e < chunk.extra_dim_stats.size();
         ++e) {
        if (!builds_extra_bloom(config, extra_dims[e])) continue;
        if (chunk.extra_dim_stats[e].present == 0) continue;
        if (chunk.extra_dim_stats[e].opaque ||
            (e < chunk.extra_bloom_skip.size() && chunk.extra_bloom_skip[e]))
            continue;
        if (e < chunk.extra_blooms.size()) {
            put_bloom(t, checkpoint_idx, extra_dims[e], chunk.extra_blooms[e]);
            continue;
        }
        const auto& values = chunk.extra_values[e];
        if (chunk.extra_value_hashes.size() < extra_dims.size())
            chunk.extra_value_hashes.resize(extra_dims.size());
        auto& hashes = chunk.extra_value_hashes[e];
        hashes.clear();
        hashes.reserve(values.size());
        for (dstd::StringView v : values)
            hashes.push_back(dstd::hash::value_hash_string(v));
        // One more than the values, so the last add opens no second level.
        BloomBuilder bf(values.size() + 1, config.false_positive_rate);
        for (std::uint64_t h : hashes) bf.add_hashed(h);
        put_bloom(t, checkpoint_idx, extra_dims[e], bf);
    }

    t.chunk_statistics(checkpoint_idx, chunk.statistics);
    t.chunk_metadata(checkpoint_idx, chunk.metadata);

    for (auto& ds : chunk.fixed_dim_stats)
        if (fixed)
            put_dimension(t, checkpoint_idx, ds, observed, config,
                          chunk.statistics, false);
    for (auto& ds : chunk.extra_dim_stats)
        if (!shadows_fixed(config, ds.dimension))
            put_dimension(t, checkpoint_idx, ds, observed, config,
                          chunk.statistics, true);
    // Event end (ts + dur): the time bounds a time range prunes with. Its
    // min is the first start, a lower bound of every end.
    if (zones && observed > 0 && !chunk.te_opaque &&
        chunk.statistics.min_timestamp_us <=
            chunk.statistics.max_timestamp_us) {
        ZonemapBuilder te;
        te.bounds().add(chunk.statistics.min_timestamp_us);
        te.bounds().add(chunk.statistics.max_timestamp_us);
        te.set_observed(observed);
        te.set_present(observed);
        ExtensionOut out{{}, NO_CAP, false};
        if (te.finish_granule(out))
            t.path_granule(IndexExtension::Zonemap, DIM_TE, checkpoint_idx,
                           out.bytes);
    }

    // Postings hash the value, so postings written by concurrent workers or
    // sinks agree.
    if (m.has(IndexExtension::Postings)) {
        chunk.name_hashes =
            name_postings(chunk.statistics.name_counts).hashes();
        for (std::uint64_t h : chunk.name_hashes)
            t.posting_granule(DIM_NAME, h, checkpoint_idx);
    }
}

template <class T>
void write_absent_extra_to(T& t, std::uint64_t checkpoint_idx,
                           dstd::StringView dim, std::uint64_t observed,
                           const BloomCore::ChunkIndexerConfig& config) {
    BloomCore::ChunkDimensionStats ds;
    ds.dimension = dstd::String(dim);
    put_dimension(t, checkpoint_idx, ds, observed, config, {}, true);
}

// Whether the tier writes the file bloom of fixed bloom `b`, or of `dim`.
// Writes the file bloom of fixed bloom `b`, when the tier builds it.
template <class T>
void finish_fixed_bloom_to(T& t, BloomCore::FileAccumulator& acc,
                           const BloomCore::ChunkIndexerConfig& config,
                           std::size_t b) {
    if (!builds_fixed_bloom(config, b)) return;
    if (!acc.fixed_bloom_skip[b]) {
        put_file_bloom(t, FIXED_BLOOM_NAMES[b], acc.fixed_blooms[b]);
        acc.fixed_blooms[b] = BloomBuilder();
    }
    t.path(IndexExtension::Bloom, FIXED_BLOOM_NAMES[b]);
}

template <class T>
void finish_extra_bloom_to(T& t, BloomCore::FileAccumulator& acc,
                           const BloomCore::ChunkIndexerConfig& config,
                           dstd::StringView dim) {
    if (!builds_extra_bloom(config, dim)) return;
    auto& file_bloom = acc.extra(dim);
    if (!file_bloom.skip) {
        put_file_bloom(t, dim, file_bloom.bloom);
        file_bloom.bloom = BloomBuilder();
    }
    t.path(IndexExtension::Bloom, dim);
}

// One of the path markers of the zones and counts: the time zone, then the
// fixed and the extra dimensions per extension.
struct PathMark {
    IndexExtension ext;
    dstd::StringView path;
    bool written;
};

std::size_t path_marks(dstd::Span<const dstd::String> extra_dims) {
    return 1 + 2 * (FIXED_DIM_NAMES.size() + extra_dims.size());
}

PathMark path_mark(const BloomCore::ChunkIndexerConfig& config,
                   dstd::Span<const dstd::String> extra_dims, std::size_t at) {
    const bool fixed = config.fixed_dimensions;
    if (at == 0)
        return {IndexExtension::Zonemap, DIM_TE,
                fixed && config.extensions.has(IndexExtension::Zonemap)};
    const std::size_t dims = FIXED_DIM_NAMES.size() + extra_dims.size();
    const auto ext =
        at <= dims ? IndexExtension::Zonemap : IndexExtension::Counts;
    const std::size_t dim = (at - 1) % dims;
    const bool extra = dim >= FIXED_DIM_NAMES.size();
    const dstd::StringView path =
        extra ? dstd::StringView(extra_dims[dim - FIXED_DIM_NAMES.size()])
              : FIXED_DIM_NAMES[dim];
    return {ext, path,
            config.extensions.has(ext) && config.builds(path, ext) &&
                (extra ? !shadows_fixed(config, path) : fixed)};
}

// The puts of the next step of a part that is a list of keys.
trace::index::PutPortion next_portion(
    const BloomCore::ChunkIndexerConfig& config,
    dstd::Span<const dstd::String> extra_dims,
    const BloomCore::FinishCursor& cur, std::uint64_t most) {
    using Part = BloomCore::FinishCursor::Part;
    if (cur.part == Part::Paths)
        return trace::index::put_portion(
            cur.at, path_marks(extra_dims), most, [&](std::size_t i) {
                const PathMark mark = path_mark(config, extra_dims, i);
                return mark.written ? mark.path.size() : 0;
            });
    return trace::index::put_portion(
        cur.at, cur.postings.size(), most,
        [](std::size_t) { return sizeof(std::uint64_t); });
}

template <class T>
bool finish_step_to(T& t, BloomCore::FileAccumulator& acc,
                    const BloomCore::ChunkIndexerConfig& config,
                    dstd::Span<const dstd::String> extra_dims, bool cataloged,
                    BloomCore::FinishCursor& cur, std::uint64_t most) {
    using Part = BloomCore::FinishCursor::Part;
    switch (cur.part) {
        case Part::FixedBlooms:
            finish_fixed_bloom_to(t, acc, config, cur.at);
            if (++cur.at < BloomCore::BfCount) return false;
            cur.part = extra_dims.empty() ? Part::Paths : Part::ExtraBlooms;
            cur.at = 0;
            return false;
        case Part::ExtraBlooms:
            finish_extra_bloom_to(t, acc, config, extra_dims[cur.at]);
            if (++cur.at < extra_dims.size()) return false;
            cur.part = Part::Paths;
            cur.at = 0;
            return false;
        case Part::Paths: {
            const std::size_t end =
                next_portion(config, extra_dims, cur, most).end;
            for (; cur.at < end; ++cur.at) {
                const PathMark mark = path_mark(config, extra_dims, cur.at);
                if (mark.written) t.path(mark.ext, mark.path);
            }
            if (cur.at == path_marks(extra_dims)) cur.part = Part::Stats;
            return false;
        }
        case Part::Stats:
            t.scalar_stats(acc.statistics, acc.chunks);
            t.pid_tid_counts(acc.statistics.pid_tid_counts);
            cur.part = Part::Postings;
            cur.at = 0;
            if (config.extensions.has(IndexExtension::Postings)) {
                t.path(IndexExtension::Postings, DIM_NAME);
                cur.postings = acc.names.hashes();
            }
            return false;
        case Part::Postings: {
            const std::size_t end =
                next_portion(config, extra_dims, cur, most).end;
            for (; cur.at < end; ++cur.at)
                t.posting(DIM_NAME, cur.postings[cur.at]);
            if (cur.at < cur.postings.size()) return false;
            cur.postings = {};
            cur.part = Part::Manifest;
            return false;
        }
        case Part::Manifest:
            for (auto ext : BloomCore::tier_extensions(config))
                if (cataloged || ext != IndexExtension::Catalog)
                    t.finish(ext, config.params_hash(ext));
            cur.part = Part::Done;
            return true;
        case Part::Done:
            return true;
    }
    return true;
}

}  // namespace

dstd::Result<dstd::Vector<dstd::String>> BloomCore::seed_accumulator(
    const trace::index::Snapshot& snapshot, const trace::index::FileRef& file,
    const ChunkIndexerConfig& config, FileAccumulator& acc) {
    auto stats_read = trace::index::scalar_stats(snapshot, file);
    if (!stats_read) return stats_read.error();
    auto stats = std::move(*stats_read);
    if (stats) {
        acc.statistics = std::move(stats->stats);
        acc.chunks = stats->chunk_count;
    }
    auto pid_tid_read = trace::index::pid_tid_counts(snapshot, file);
    if (!pid_tid_read) return pid_tid_read.error();
    auto pid_tid = std::move(*pid_tid_read);
    if (pid_tid) acc.statistics.pid_tid_counts = std::move(*pid_tid);
    dstd::Optional<dstd::Error> failed;
    const auto file_bloom = [&](dstd::StringView dim)
        -> dstd::Optional<trace::index::extensions::ScalableBloomFilter> {
        auto read =
            trace::index::path_file(snapshot, file, IndexExtension::Bloom, dim);
        if (!read) {
            if (!failed) failed = read.error();
            return dstd::nullopt;
        }
        auto payload = std::move(*read);
        if (!payload) return dstd::nullopt;
        auto bloom = trace::index::extensions::kinds::decode_bloom(*payload);
        // New values cannot join a filter whose hashes this build cannot make.
        if (bloom && !bloom->has_known_hash_version()) {
            if (!failed)
                failed = dstd::Error(
                    dstd::Condition::InvalidArgument,
                    "index: stored bloom filter has an unknown hash version");
            return dstd::nullopt;
        }
        return bloom;
    };
    // A path that builds no bloom now reads no old one, so a bad old bloom
    // cannot stop a build that does not need it.
    for (std::size_t b = 0; config.fixed_dimensions && b < BfCount; ++b) {
        if (!config.builds(FIXED_BLOOM_NAMES[b], IndexExtension::Bloom))
            continue;
        auto bloom = file_bloom(FIXED_BLOOM_NAMES[b]);
        if (failed) return *failed;
        if (bloom)
            acc.fixed_blooms[b].filter() = std::move(*bloom);
        else if (acc.chunks > 0)
            acc.fixed_bloom_skip[b] = true;
    }
    dstd::Set<dstd::String> dims;
    for (auto ext : {IndexExtension::Zonemap, IndexExtension::Bloom,
                     IndexExtension::Counts}) {
        if (!config.extensions.has(ext)) continue;
        auto listed = trace::index::paths(snapshot, file, ext);
        if (!listed) return listed.error();
        for (auto& path : *listed) dims.insert(std::move(path));
    }
    dstd::Vector<dstd::String> extras;
    for (const dstd::String& dim : dims) {
        const dstd::StringView name(dim.data(), dim.size());
        const bool is_fixed =
            name == DIM_TE ||
            std::find(FIXED_DIM_NAMES.begin(), FIXED_DIM_NAMES.end(), name) !=
                FIXED_DIM_NAMES.end();
        if (is_fixed) continue;
        auto& extra = acc.extra(name);
        auto bloom = config.builds(name, IndexExtension::Bloom)
                         ? file_bloom(name)
                         : dstd::nullopt;
        if (failed) return *failed;
        if (bloom) {
            extra.bloom.filter() = std::move(*bloom);
        } else {
            extra.skip = true;
        }
        const bool is_named = std::find(config.extra_dimensions.begin(),
                                        config.extra_dimensions.end(),
                                        dim) != config.extra_dimensions.end();
        if (!is_named) extras.push_back(dim);
    }
    return extras;
}

BloomCore::FileAccumulator::FileAccumulator(const ChunkIndexerConfig& config)
    : config_(&config) {
    fixed_blooms.reserve(BfCount);
    for (std::size_t b = 0; b < BfCount; ++b)
        fixed_blooms.emplace_back(config.expected_entries_per_chunk,
                                  config.false_positive_rate);
}

BloomCore::FileAccumulator::ExtraBloom& BloomCore::FileAccumulator::extra(
    dstd::StringView dim) {
    auto it = extras.find(dim);
    if (it == extras.end())
        it = extras
                 .emplace(dstd::String(dim),
                          ExtraBloom{
                              BloomBuilder(config_->expected_entries_per_chunk,
                                           config_->false_positive_rate),
                              false})
                 .first;
    return it->second;
}

void BloomCore::write_chunk(trace::index::FileBuild& build,
                            std::uint64_t checkpoint_idx, ChunkState& chunk,
                            dstd::Span<const dstd::String> extra_dims,
                            const ChunkIndexerConfig& config,
                            FileAccumulator& acc) {
    Tier<trace::index::FileBuild> tier(build);
    encode_chunk_to(tier, checkpoint_idx, chunk, extra_dims, config);
    fold_chunk(acc, chunk, extra_dims, config);
}

void BloomCore::encode_chunk(trace::index::PutLog& log,
                             std::uint64_t checkpoint_idx, ChunkState& chunk,
                             dstd::Span<const dstd::String> extra_dims,
                             const ChunkIndexerConfig& config) {
    Tier<trace::index::PutLog> tier(log);
    encode_chunk_to(tier, checkpoint_idx, chunk, extra_dims, config);
}

void BloomCore::drop_encoded(ChunkState& chunk) {
    auto& s = chunk.statistics;
    s.category_counts = {};
    s.name_counts = {};
    s.timestamp_histogram = {};
    s.name_duration_sketches = {};
    s.name_duration_histograms = {};
    s.name_duration_sums = {};
    s.name_duration_sum_sqs = {};
    s.name_category = {};
    s.cat_duration_sketches = {};
    s.cat_duration_sums = {};
    s.pid_duration_sketches = {};
    s.pid_duration_sums = {};
    for (auto& ds : chunk.fixed_dim_stats) ds = ChunkDimensionStats();
    for (auto& ds : chunk.extra_dim_stats) {
        ds.zone = ZonemapBuilder();
        ds.counts = trace::index::extensions::CountsBuilder();
    }
    chunk.extra_values = {};
    chunk.value_text = {};
    chunk.metadata = {};
}

void BloomCore::fold_chunk(FileAccumulator& acc, const ChunkState& chunk,
                           dstd::Span<const dstd::String> extra_dims,
                           const ChunkIndexerConfig& config) {
    const auto& m = config.extensions;
    const bool blooms = m.has(IndexExtension::Bloom);
    const bool fixed = config.fixed_dimensions;

    for (std::size_t b = 0; fixed && blooms && b < BfCount; ++b) {
        if (!config.builds(FIXED_BLOOM_NAMES[b], IndexExtension::Bloom))
            continue;
        // The file writes no bloom once one chunk kept none.
        if (chunk.fixed_bloom_skip[b]) {
            acc.fixed_bloom_skip[b] = true;
            acc.fixed_blooms[b] = BloomBuilder();
        }
        if (acc.fixed_bloom_skip[b]) continue;
        acc.fixed_blooms[b].merge_from(chunk.fixed_blooms[b]);
    }
    for (std::size_t e = 0;
         blooms && e < extra_dims.size() && e < chunk.extra_dim_stats.size();
         ++e) {
        if (!builds_extra_bloom(config, extra_dims[e])) continue;
        if (chunk.extra_dim_stats[e].present == 0) continue;
        auto& file_bloom = acc.extra(extra_dims[e]);
        if (chunk.extra_dim_stats[e].opaque ||
            (e < chunk.extra_bloom_skip.size() && chunk.extra_bloom_skip[e])) {
            file_bloom.skip = true;
            file_bloom.bloom = BloomBuilder();
        }
        if (file_bloom.skip) continue;
        if (e < chunk.extra_blooms.size()) {
            file_bloom.bloom.merge_from(chunk.extra_blooms[e]);
        } else if (e < chunk.extra_value_hashes.size()) {
            for (std::uint64_t h : chunk.extra_value_hashes[e])
                file_bloom.bloom.add_hashed(h);
        }
    }
    // The file records hold only these fields of the statistics, and the
    // names only as postings.
    acc.statistics.merge_file_fields_from(chunk.statistics);
    if (m.has(IndexExtension::Postings) && chunk.statistics.total_events != 0)
        for (std::uint64_t h : chunk.name_hashes) acc.names.add_hashed(h);
    ++acc.chunks;
}

void BloomCore::write_absent_extra(trace::index::FileBuild& build,
                                   std::uint64_t checkpoint_idx,
                                   dstd::StringView dim, std::uint64_t observed,
                                   const ChunkIndexerConfig& config) {
    Tier<trace::index::FileBuild> tier(build);
    write_absent_extra_to(tier, checkpoint_idx, dim, observed, config);
}

BloomCore::ChunkStatistics BloomCore::finish_file(
    trace::index::FileBuild& build, FileAccumulator& acc,
    const ChunkIndexerConfig& config, dstd::Span<const dstd::String> extra_dims,
    bool cataloged) {
    Tier<trace::index::FileBuild> tier(build);
    FinishCursor cursor;
    while (!finish_step_to(tier, acc, config, extra_dims, cataloged, cursor,
                           std::numeric_limits<std::uint64_t>::max())) {
    }
    return acc.statistics;
}

bool BloomCore::finish_step(trace::index::FileBuild& build,
                            FileAccumulator& acc,
                            const ChunkIndexerConfig& config,
                            dstd::Span<const dstd::String> extra_dims,
                            bool cataloged, FinishCursor& cursor,
                            std::uint64_t most) {
    Tier<trace::index::FileBuild> tier(build);
    return finish_step_to(tier, acc, config, extra_dims, cataloged, cursor,
                          most);
}

std::uint64_t BloomCore::finish_bytes(const FileAccumulator& acc,
                                      const ChunkIndexerConfig& config,
                                      dstd::Span<const dstd::String> extra_dims,
                                      const FinishCursor& cursor,
                                      std::uint64_t most) {
    using Part = FinishCursor::Part;
    // The filter's bytes, their payload, the record and one growth of it.
    constexpr std::uint64_t BLOOM_COPIES = 4;
    // A record's key and value past its text.
    constexpr std::uint64_t RECORD_BYTES = 64;
    auto bloom = [](const BloomBuilder& b) {
        return b.filter().empty() ? RECORD_BYTES
                                  : BLOOM_COPIES * b.filter().size_bytes();
    };
    // The dimension names the bloom record and its path marker, which a
    // skipped bloom has too.
    auto names = [](dstd::StringView dim) {
        return 2 * (dim.size() + RECORD_BYTES);
    };
    switch (cursor.part) {
        case Part::FixedBlooms:
            if (!builds_fixed_bloom(config, cursor.at)) return 0;
            return names(FIXED_BLOOM_NAMES[cursor.at]) +
                   (acc.fixed_bloom_skip[cursor.at]
                        ? 0
                        : bloom(acc.fixed_blooms[cursor.at]));
        case Part::ExtraBlooms: {
            const dstd::String& dim = extra_dims[cursor.at];
            if (!builds_extra_bloom(config, dim)) return 0;
            const auto it = acc.extras.find(dim);
            if (it == acc.extras.end()) return names(dim) + RECORD_BYTES;
            return names(dim) + (it->second.skip ? 0 : bloom(it->second.bloom));
        }
        case Part::Stats: {
            // The encoded map and its growth, then the sorted name hashes.
            std::uint64_t n = 0;
            for (const auto& [key, count] : acc.statistics.pid_tid_counts)
                n += 2 * (key.size() + RECORD_BYTES);
            return n + acc.names.size() * sizeof(std::uint64_t);
        }
        case Part::Paths:
        case Part::Postings:
            return next_portion(config, extra_dims, cursor, most).bytes;
        case Part::Manifest:
        case Part::Done:
            return 0;
    }
    return 0;
}

std::uint64_t BloomCore::file_bloom_bytes(const FileAccumulator& acc,
                                          const ChunkIndexerConfig& config) {
    if (!config.extensions.has(IndexExtension::Bloom)) return 0;
    auto held = [](const trace::index::extensions::BloomBuilder& b) {
        return b.filter().empty() ? std::uint64_t{0} : b.filter().size_bytes();
    };
    std::uint64_t n = 0;
    for (std::size_t b = 0;
         config.fixed_dimensions && b < BfCount && b < acc.fixed_blooms.size();
         ++b)
        if (config.builds(FIXED_BLOOM_NAMES[b], IndexExtension::Bloom) &&
            !acc.fixed_bloom_skip[b])
            n += held(acc.fixed_blooms[b]);
    for (const auto& [dim, extra] : acc.extras)
        if (!extra.skip && config.builds(dim, IndexExtension::Bloom) &&
            !shadows_fixed(config, dim))
            n += held(extra.bloom);
    return n;
}

BloomCore::ChunkState::ChunkState() = default;

dstd::Span<const dstd::StringView> BloomCore::fixed_dimension_names() {
    return FIXED_DIM_NAMES;
}

void BloomCore::observe_value(ChunkDimensionStats& stats, std::int64_t value) {
    ++stats.present;
    if (stats.zoned) stats.zone.bounds().add(value);
}

void BloomCore::observe_value(ChunkDimensionStats& stats, std::uint64_t value) {
    ++stats.present;
    if (stats.zoned) stats.zone.bounds().add(value);
}

void BloomCore::observe_value(ChunkDimensionStats& stats, double value) {
    ++stats.present;
    if (stats.zoned) stats.zone.bounds().add(value);
}

void BloomCore::observe_value(ChunkDimensionStats& stats,
                              dstd::StringView value) {
    ++stats.present;
    if (stats.zoned) stats.zone.bounds().add(value);
}

void BloomCore::observe_extra(ChunkState& chunk, std::size_t e,
                              std::int64_t value) {
    if (chunk.extra_bloom_on[e])
        chunk.extra_blooms[e].add_hashed(dstd::hash::value_hash_int64(value));
    observe_value(chunk.extra_dim_stats[e], value);
}

void BloomCore::observe_extra(ChunkState& chunk, std::size_t e,
                              std::uint64_t value) {
    if (chunk.extra_bloom_on[e])
        chunk.extra_blooms[e].add_hashed(dstd::hash::value_hash_uint64(value));
    observe_value(chunk.extra_dim_stats[e], value);
}

void BloomCore::observe_extra(ChunkState& chunk, std::size_t e, double value) {
    if (chunk.extra_bloom_on[e])
        chunk.extra_blooms[e].add_hashed(dstd::hash::value_hash_double(value));
    observe_value(chunk.extra_dim_stats[e], value);
}

void BloomCore::observe_extra(ChunkState& chunk, std::size_t e,
                              dstd::StringView value) {
    if (chunk.extra_bloom_on[e]) chunk.extra_blooms[e].filter().add(value);
    observe_value(chunk.extra_dim_stats[e], value);
}

void BloomCore::init_chunk_state(ChunkState& chunk,
                                 const ChunkIndexerConfig& config,
                                 dstd::Span<const dstd::String> extra_dims) {
    static_assert(BfCount == 7, "ChunkState::fixed_bloom_on lists each bloom");
    for (std::size_t b = 0; b < BfCount; ++b) {
        chunk.fixed_blooms[b] = BloomBuilder(config.expected_entries_per_chunk,
                                             config.false_positive_rate);
        chunk.fixed_bloom_on[b] =
            config.fixed_dimensions &&
            config.builds(FIXED_BLOOM_NAMES[b], IndexExtension::Bloom);
    }
    for (std::size_t d = 0; d < FdCount; ++d) {
        auto& ds = chunk.fixed_dim_stats[d];
        ds.dimension = dstd::String(FIXED_DIM_NAMES[d]);
        ds.numeric_text = d == FdPid || d == FdTid;
        ds.counts.set_cap(config.value_counts_cap);
        ds.counted = config.fixed_dimensions &&
                     config.builds(FIXED_DIM_NAMES[d], IndexExtension::Counts);
        ds.zoned = config.fixed_dimensions &&
                   config.builds(FIXED_DIM_NAMES[d], IndexExtension::Zonemap);
    }
    chunk.extra_blooms.clear();
    chunk.extra_dim_stats.clear();
    chunk.extra_blooms.reserve(extra_dims.size());
    chunk.extra_dim_stats.resize(extra_dims.size());
    for (std::size_t e = 0; e < extra_dims.size(); ++e) {
        chunk.extra_blooms.emplace_back(config.expected_entries_per_chunk,
                                        config.false_positive_rate);
        chunk.extra_dim_stats[e].dimension = extra_dims[e];
        chunk.extra_dim_stats[e].counts.set_cap(config.value_counts_cap);
        chunk.extra_dim_stats[e].counted =
            config.builds(extra_dims[e], IndexExtension::Counts);
        chunk.extra_dim_stats[e].zoned =
            config.builds(extra_dims[e], IndexExtension::Zonemap);
    }
    chunk.extra_values.assign(extra_dims.size(), {});
    chunk.extra_bloom_skip.assign(extra_dims.size(), 0);
    chunk.extra_bloom_on.assign(extra_dims.size(), 0);
    for (std::size_t e = 0; e < extra_dims.size(); ++e)
        chunk.extra_bloom_on[e] =
            config.builds(extra_dims[e], IndexExtension::Bloom) &&
            !shadows_fixed(config, extra_dims[e]);
}

void BloomCore::observe_metadata_path(ChunkState& chunk,
                                      dstd::StringView path) {
    trace::index::store::add_metadata_value(chunk.metadata.paths, path);
}

void BloomCore::observe_metadata(ChunkState& chunk,
                                 dstd::StringView record_name) {
    ++chunk.metadata.records;
    trace::index::store::add_metadata_value(chunk.metadata.names, record_name);
}

BloomCore::EventCache::NameSlot& BloomCore::EventCache::name_slot(
    std::uint32_t name_id, std::uint32_t cat_id) {
    const std::uint64_t key = (std::uint64_t{name_id} << 32) | cat_id;
    NameSlot& slot = names_[(key * dstd::hash::GOLDEN_RATIO) >> 56];
    if (slot.epoch != epoch_ || slot.key != key) {
        slot = NameSlot{};
        slot.key = key;
        slot.epoch = epoch_;
    }
    return slot;
}

BloomCore::EventCache::PidSlot& BloomCore::EventCache::pid_slot(
    std::uint64_t pid, std::uint64_t tid) {
    PidSlot& slot = pids_[((pid * dstd::hash::GOLDEN_RATIO) ^
                           (tid * dstd::hash::XXH64_PRIME2)) >>
                          56];
    if (slot.epoch != epoch_ || slot.pid != pid || slot.tid != tid) {
        slot = PidSlot{};
        slot.pid = pid;
        slot.tid = tid;
        slot.epoch = epoch_;
        slot.pid_size = static_cast<std::uint8_t>(
            dstd::to_chars(slot.pid_buf, slot.pid_buf + sizeof(slot.pid_buf),
                           pid)
                .ptr -
            slot.pid_buf);
        slot.tid_size = static_cast<std::uint8_t>(
            dstd::to_chars(slot.tid_buf, slot.tid_buf + sizeof(slot.tid_buf),
                           tid)
                .ptr -
            slot.tid_buf);
    }
    return slot;
}

void BloomCore::observe_data(ChunkState& chunk, EventCache& cache,
                             std::uint32_t name_id, std::uint32_t cat_id,
                             dstd::StringView name, dstd::StringView cat,
                             std::uint64_t pid, std::uint64_t tid,
                             std::uint64_t ts, std::uint64_t dur, bool has_dur,
                             dstd::StringView hhash, dstd::StringView fhash,
                             dstd::StringView shash) {
    EventCache::NameSlot& ns = cache.name_slot(name_id, cat_id);
    EventCache::PidSlot& ps = cache.pid_slot(pid, tid);
    chunk.statistics.update_from_event(ns.stats, ps.stats, name, cat, pid, tid,
                                       ts, dur, has_dur);

    // A value already in a chunk's bloom adds nothing, so a slot skips the
    // probe.
    auto observe_known = [&chunk](int bloom_idx, std::size_t dim_idx,
                                  dstd::StringView val, bool& in_bloom,
                                  std::uint32_t& dim_slot, auto&& value_hash) {
        if (val.empty()) return;
        if (bloom_idx >= 0 && !in_bloom) {
            if (chunk.fixed_bloom_on[bloom_idx])
                chunk.fixed_blooms[bloom_idx].add_hashed(value_hash());
            in_bloom = true;
        }
        chunk.fixed_dim_stats[dim_idx].observe(val, dim_slot);
    };
    auto observe_fixed = [&chunk](int bloom_idx, std::size_t dim_idx,
                                  dstd::StringView val) {
        if (val.empty()) return;
        if (bloom_idx >= 0 && chunk.fixed_bloom_on[bloom_idx])
            chunk.fixed_blooms[bloom_idx].filter().add(val);
        chunk.fixed_dim_stats[dim_idx].observe(val);
    };

    observe_known(BfName, FdName, name, ns.name_in_bloom, ns.name_dim,
                  [name] { return dstd::hash::value_hash_string(name); });
    observe_known(BfCat, FdCat, cat, ns.cat_in_bloom, ns.cat_dim,
                  [cat] { return dstd::hash::value_hash_string(cat); });

    const dstd::StringView pid_sv(ps.pid_buf, ps.pid_size);
    const dstd::StringView tid_sv(ps.tid_buf, ps.tid_size);
    observe_known(BfPid, FdPid, pid_sv, ps.pid_in_bloom, ps.pid_dim,
                  [pid] { return dstd::hash::value_hash_uint64(pid); });
    observe_known(BfTid, FdTid, tid_sv, ps.tid_in_bloom, ps.tid_dim,
                  [tid] { return dstd::hash::value_hash_uint64(tid); });

    char pt_buf[52];
    std::memcpy(pt_buf, ps.pid_buf, ps.pid_size);
    pt_buf[ps.pid_size] = ':';
    std::memcpy(pt_buf + ps.pid_size + 1, ps.tid_buf, ps.tid_size);
    const dstd::StringView pt_sv(pt_buf, ps.pid_size + 1 + ps.tid_size);
    bool no_bloom = false;
    observe_known(-1, FdPidTid, pt_sv, no_bloom, ps.pid_tid_dim,
                  [] { return std::uint64_t{0}; });

    chunk.fixed_dim_stats[FdTs].observe_range_only(ts);
    chunk.fixed_dim_stats[FdDur].observe_range_only(dur);

    observe_fixed(BfHhash, FdHhash, hhash);
    observe_fixed(BfFhash, FdFhash, fhash);
    observe_fixed(BfShash, FdShash, shash);

    chunk.events_processed++;
}

void BloomCore::observe_loose(ChunkState& chunk, std::uint8_t loose) {
    auto& dims = chunk.fixed_dim_stats;
    if (is_loose(loose, LooseAxis::Pid)) {
        dims[FdPid].opaque = dims[FdPidTid].opaque = true;
        chunk.fixed_bloom_skip[BfPid] = true;
    }
    if (is_loose(loose, LooseAxis::Tid)) {
        dims[FdTid].opaque = dims[FdPidTid].opaque = true;
        chunk.fixed_bloom_skip[BfTid] = true;
    }
    if (is_loose(loose, LooseAxis::Ts)) dims[FdTs].opaque = true;
    if (is_loose(loose, LooseAxis::Dur)) dims[FdDur].opaque = true;
    if (is_loose(loose, LooseAxis::Ts) || is_loose(loose, LooseAxis::Dur))
        chunk.te_opaque = true;
}

void BloomCore::merge_dimension_stats(ChunkDimensionStats& dst,
                                      ChunkDimensionStats& src) {
    dst.present += src.present;
    dst.opaque |= src.opaque;
    dst.counts.merge_from(src.counts);
    dst.zone.merge_from(src.zone);
}

void BloomCore::merge_chunk_state(ChunkState& dst, ChunkState& src) {
    for (std::size_t b = 0; b < BfCount; ++b) {
        dst.fixed_blooms[b].merge_from(src.fixed_blooms[b]);
    }
    for (std::size_t e = 0;
         e < src.extra_blooms.size() && e < dst.extra_blooms.size(); ++e) {
        dst.extra_blooms[e].merge_from(src.extra_blooms[e]);
    }

    auto merge_dim = [](ChunkDimensionStats& dds, ChunkDimensionStats& sds) {
        merge_dimension_stats(dds, sds);
    };
    for (std::size_t d = 0; d < FdCount; ++d) {
        merge_dim(dst.fixed_dim_stats[d], src.fixed_dim_stats[d]);
    }
    for (std::size_t e = 0;
         e < src.extra_dim_stats.size() && e < dst.extra_dim_stats.size();
         ++e) {
        merge_dim(dst.extra_dim_stats[e], src.extra_dim_stats[e]);
    }
    for (std::size_t e = 0;
         e < src.extra_bloom_skip.size() && e < dst.extra_bloom_skip.size();
         ++e)
        dst.extra_bloom_skip[e] |= src.extra_bloom_skip[e];
    for (std::size_t b = 0; b < BfCount; ++b)
        dst.fixed_bloom_skip[b] |= src.fixed_bloom_skip[b];
    dst.te_opaque |= src.te_opaque;

    dst.statistics.merge_from(src.statistics);

    dst.metadata.records += src.metadata.records;
    for (auto list : {&trace::index::store::ChunkMetadata::names,
                      &trace::index::store::ChunkMetadata::paths}) {
        auto& into = dst.metadata.*list;
        const auto& from = src.metadata.*list;
        if (!from) into.reset();
        if (!into) continue;
        for (const auto& v : *from)
            trace::index::store::add_metadata_value(into, v);
    }
    dst.events_processed += src.events_processed;
}

dstd::Vector<trace::index::store::IndexExtension> BloomCore::tier_extensions(
    const ChunkIndexerConfig& config) {
    dstd::Vector<IndexExtension> exts;
    for (auto ext : trace::index::store::ALL_EXTENSIONS)
        if ((trace::index::store::PRUNING_EXTENSIONS.has(ext) &&
             config.extensions.has(ext)) ||
            ext == IndexExtension::Stats || ext == IndexExtension::Catalog ||
            ext == IndexExtension::Metadata)
            exts.push_back(ext);
    return exts;
}

}  // namespace dftracer::utils::trace::index::schemas::dft
