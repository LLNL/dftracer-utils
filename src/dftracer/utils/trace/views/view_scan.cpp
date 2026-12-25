// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/column_name.h>
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/intern_cache.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/errc.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/json/record_parser.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/json/value_access.h>
#include <dftracer/utils/trace/index/build/chunk_indexer.h>
#include <dftracer/utils/trace/index/extensions/bloom_fold.h>
#include <dftracer/utils/trace/index/extensions/catalog_fold.h>
#include <dftracer/utils/trace/index/gzip/checkpoint_indexer.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/plan/rowsets.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/index/source.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/metadata_collector_utility.h>
#include <dftracer/utils/trace/schema.h>
#include <dftracer/utils/trace/views/coverage.h>
#include <dftracer/utils/trace/views/fold.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <dftracer/utils/trace/views/native_row_fold.h>
#include <dftracer/utils/trace/views/view_planner_utility.h>
#include <dftracer/utils/trace/views/view_scan.h>
#include <simdjson.h>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <limits>
#include <utility>

namespace dftracer::utils::trace::views::detail {

std::uint64_t unit_reserve_bytes(const ScanUnit& unit, bool schema_only) {
    const std::uint64_t span =
        unit.end_byte > unit.start_byte ? unit.end_byte - unit.start_byte : 0;
    return (schema_only ? common::constants::scan::SCHEMA_UNIT_FIXED_BYTES
                        : common::constants::scan::UNIT_FIXED_BYTES) +
           span * common::constants::scan::UNIT_BYTES_PER_SPAN_BYTE;
}

std::size_t checkpoint_size_or_default(std::size_t s) {
    return s != 0 ? s
                  : dftracer::utils::trace::index::gzip::CheckpointIndexer::
                        DEFAULT_CHECKPOINT_SIZE;
}

namespace {

// The schema of the files themselves, whatever the plan reads them with.
dstd::Result<const trace::index::RecordSchema*> own_schema(
    const ViewPlan& plan) {
    dstd::Vector<trace::index::plan::RowSetFile> files;
    files.reserve(plan.files.size());
    for (const auto& f : plan.files)
        files.push_back({f.file_path, f.index_path, f.fd.get()});
    return trace::index::plan::files_schema(files);
}

}  // namespace

const dftracer::utils::trace::index::RecordSchema& plan_record_schema(
    const ViewPlan& plan) {
    if (const auto p = plan.record_schema.get()) return *p;
    const trace::index::RecordSchema* found = nullptr;
    auto resolved = own_schema(plan);
    if (resolved) {
        found = *resolved;
    } else {
        // The error stays with the plan for resolve_record_schema; the
        // callers that cannot fail read dftracer's schema meanwhile.
        plan.record_schema_error.set(
            dstd::make_shared<const dstd::Error>(resolved.error()));
        auto fallback = trace::index::get_schema("dftracer");
        if (!fallback) dstd::fatal("the dftracer record schema is missing");
        found = *fallback;
    }
    // Registered record_schemas live until the process exits, so the pointer
    // never dangles.
    plan.record_schema.set(dstd::SharedPtr<const trace::index::RecordSchema>(
        dstd::SharedPtr<void>(), found));
    return *found;
}

bool OwnSchema::operator()() {
    if (known_) return *known_;
    known_ = resolve_record_schema(plan_).has_value();
    if (*known_ && plan_.names_schema) {
        const auto own = own_schema(plan_);
        known_ = own && *own == &plan_record_schema(plan_);
    }
    return *known_;
}

dstd::Result<void> resolve_record_schema(const ViewPlan& plan) {
    if (plan.error) return *plan.error;
    plan_record_schema(plan);
    if (const auto error = plan.record_schema_error.get()) return *error;
    return {};
}

dstd::Result<void> require_role(const ViewPlan& plan, dstd::StringView op,
                                TraceRole role) {
    if (auto resolved = resolve_record_schema(plan); !resolved) return resolved;
    const auto& record_schema = plan_record_schema(plan);
    auto need = [&](dstd::StringView path,
                    dstd::StringView name) -> dstd::Result<void> {
        if (path.empty())
            return common::make_error<
                "{} needs a {} role; schema {} binds "
                "none">(common::ErrorCode::InvalidArgument, op, name,
                        record_schema.id);
        return {};
    };
    if (auto needed = need(record_schema.roles.time, "time"); !needed)
        return needed;
    if (role == TraceRole::Duration)
        return need(record_schema.roles.duration, "duration");
    return {};
}

bool plan_by_path(const ViewPlan& plan) {
    return plan_record_schema(plan).decoder ==
           dftracer::utils::trace::index::Decoder::Path;
}

namespace {

dstd::Result<dstd::Optional<duql::Query>> phase_query(const ViewPlan& plan) {
    // Path-decoded records are all data events and carry no phase field.
    if (plan_by_path(plan)) {
        if (plan.phase == Phase::Events || plan.phase == Phase::Any)
            return plan.query;
        return common::make_error<
            "record schema '{}' decodes records by path, which have no phase; "
            "only the events phase (every record) applies">(
            common::ErrorCode::InvalidArgument, plan_record_schema(plan).id);
    }
    RecordPhase rp;
    if (plan.phase == Phase::Events) {
        rp = RecordPhase::Complete;
    } else if (plan.phase == Phase::Counters) {
        rp = RecordPhase::Counter;
    } else if (plan.phase == Phase::Aggregated) {
        rp = RecordPhase::Aggregated;
    } else if (plan.phase == Phase::Metadata) {
        rp = RecordPhase::Metadata;
    } else {
        return plan.query;
    }
    // Match both the current integer "ph" and the legacy single-letter form so
    // the same View reads new- and old-format traces alike.
    auto q = duql::Query::from_string(
        "ph == " + dstd::to_string(phase_to_int(rp)) + " or ph == \"" +
        dstd::String(1, phase_to_letter(rp)) + "\"");
    if (!q)
        return common::make_error(duql::DuqlErrc::Parse, q.error().format());
    if (plan.query)
        return dstd::Optional<duql::Query>(duql::conjoin(*plan.query, *q));
    return dstd::Optional<duql::Query>(std::move(*q));
}

}  // namespace

dstd::Result<dstd::Optional<duql::Query>> effective_query(
    const ViewPlan& plan) {
    if (auto resolved = resolve_record_schema(plan); !resolved)
        return resolved.error();
    auto phased = phase_query(plan);
    if (!phased) return phased.error();
    dstd::Optional<duql::Query> q = std::move(*phased);
    if (!plan.all_records) {
        const dstd::String& data = plan_record_schema(plan).data;
        if (!data.empty() &&
            data != dftracer::utils::trace::index::NO_METADATA) {
            auto d = duql::Query::from_string(data);
            if (!d)
                return common::make_error(duql::DuqlErrc::Parse,
                                          d.error().format());
            q = q ? duql::conjoin(*q, *d) : std::move(*d);
        }
    }
    if (!plan.build_step) return q;
    return plan.build_step->run(std::move(q));
}

namespace {

// Whether metadata records are rows of the plan: it reads `all`, or its
// source's `data` keeps them.
bool reads_metadata(const ViewPlan& plan) {
    return plan.all_records || plan_record_schema(plan).data !=
                                   dftracer::utils::trace::index::NO_METADATA;
}

}  // namespace

void widen_to_saved(ViewPlan& plan) {
    plan.select.clear();
    // A bucketed read leaves out the records with no time by itself.
    if (!plan.time_range) plan.timed = false;
    const dstd::String& data = plan_record_schema(plan).data;
    if (plan.phase == Phase::Any &&
        (data.empty() || data == dftracer::utils::trace::index::NO_METADATA))
        plan.all_records = true;
}

bool metadata_rows(const ViewPlan& plan) {
    return plan.phase == Phase::Metadata ||
           (!plan_by_path(plan) && reads_metadata(plan));
}

bool is_cancelled(const ViewPlan& plan) {
    return plan.cancelled && (*plan.cancelled)();
}

namespace {

// The paths a path-decoded scan of `plan` reads; empty to read every leaf (a
// full row collect, or metrics over every numeric field).
dstd::Vector<dstd::String> needed_paths(const ViewPlan& plan) {
    const bool rows = plan.group_by.empty() && plan.agg.empty();
    if (plan.auto_numeric_metrics || (rows && plan.select.empty())) return {};
    dstd::Vector<dstd::String> out;
    // Fields are column names; the decoder walks the raw record paths.
    auto add = [&](dstd::StringView f) {
        if (!f.empty()) out.push_back(common::decode_column_key(f, true));
    };
    for (const auto& sel : plan.select) add(select_source_field(sel));
    if (plan.query)
        for (dstd::StringView f : plan.query->fields()) add(f);
    for (const auto& gk : plan.group_by)
        if (gk.kind != GroupKey::Kind::Expr) add(gk.arg);
    for (const auto& a : plan.agg) {
        add(a.field);
        add(a.by);
    }
    for (const auto& c : plan.computed)
        for (const auto& in : c.inputs) add(select_source_field(in));
    add(plan.sort_col);
    add(plan.topk_col);
    std::sort(out.begin(), out.end());
    out.erase(std::unique(out.begin(), out.end()), out.end());
    // A computed column is not a record field, unless a computed column reads
    // the field of its name (a key computed as itself).
    std::erase_if(out, [&](dstd::StringView f) {
        const auto named = [&](const ComputedColumn& c) {
            return common::decode_column_key(c.name, true) == f;
        };
        const auto reads = [&](const ComputedColumn& c) {
            return std::any_of(
                c.inputs.begin(), c.inputs.end(), [&](dstd::StringView in) {
                    return common::decode_column_key(select_source_field(in),
                                                     true) == f;
                });
        };
        return std::any_of(plan.computed.begin(), plan.computed.end(), named) &&
               std::none_of(plan.computed.begin(), plan.computed.end(), reads);
    });
    return out;
}

}  // namespace

namespace {

// For a schema's time field: a timed plan reads only records with a numeric,
// non-negative time, and a time range bounds that field in its unit, widened
// to whole units, so the field's zone map prunes; the window keeps the exact
// microsecond test.
dstd::Result<void> add_time_conditions(const ViewPlan& plan,
                                       ViewDefinition& vdef) {
    // A schema path names raw keys and a quoted key keeps them raw, so `t[0]`
    // is the key and no list step. No DUQL key spells a backtick.
    if ((plan.timed || plan.time_range) &&
        vdef.time_path.find('`') != dstd::String::npos)
        return common::make_error(
            duql::DuqlErrc::Parse,
            dstd::fmt<"the time path '{}' holds a backtick, which no DUQL key "
                      "can spell, so a time range cannot bound it">(
                vdef.time_path));
    // ISO-8601 text times are compared after decoding, not on the raw record.
    const auto* time_field = plan_record_schema(plan).field_at(vdef.time_path);
    if (time_field &&
        time_field->type == dftracer::utils::trace::index::FieldType::String)
        return {};
    const dstd::String field = dstd::fmt<"`{}`">(vdef.time_path);
    dstd::Vector<dstd::String> conds;
    auto bound = [&](dstd::StringView op, double v) {
        conds.push_back(dstd::fmt<"{} {} {}">(
            field, op, dstd::to_string(static_cast<long long>(v))));
    };
    if (plan.timed) bound(">=", 0);
    if (plan.time_range) {
        bound("<", std::ceil(plan.time_range->second / vdef.time_factor));
        if (!vdef.window_overlap)
            bound(">=", std::floor(plan.time_range->first / vdef.time_factor));
    }
    if (conds.empty()) return {};
    dstd::String q;
    for (const auto& c : conds) q += (q.empty() ? "" : " and ") + c;
    auto bounds = duql::Query::from_string(q);
    if (!bounds)
        return common::make_error(duql::DuqlErrc::Parse,
                                  bounds.error().format());
    vdef.query = vdef.query ? duql::conjoin(*vdef.query, *bounds) : *bounds;
    vdef.time_query = std::move(*bounds);
    return {};
}

}  // namespace

dstd::Result<ViewDefinition> make_vdef(const ViewPlan& plan,
                                       bool for_aggregation) {
    ViewDefinition vdef;
    auto query = effective_query(plan);
    if (!query) return query.error();
    vdef.query = std::move(*query);
    vdef.args_fallback = plan_record_schema(plan).args_fallback;
    if (plan_by_path(plan)) {
        const trace::index::RecordSchema& schema = plan_record_schema(plan);
        vdef.by_path = true;
        // A schema without fields changes no decoded value.
        if (!schema.fields.empty()) vdef.record_schema = &schema;
        vdef.paths = needed_paths(plan);
        const trace::index::Roles& roles = schema.roles;
        // Only trace operations read the roles.
        if (!vdef.paths.empty() && plan.timed) {
            for (const auto* p : {&roles.time, &roles.duration, &roles.entity,
                                  &roles.lane, &roles.name})
                if (!p->empty()) vdef.paths.emplace_back(p->data(), p->size());
            std::sort(vdef.paths.begin(), vdef.paths.end());
            vdef.paths.erase(std::unique(vdef.paths.begin(), vdef.paths.end()),
                             vdef.paths.end());
        }
        if (vdef.record_schema)
            for (const auto& p : vdef.paths)
                vdef.path_fields.push_back(schema.field_at(p));
        if (!roles.time.empty()) {
            vdef.time_path = roles.time;
            vdef.time_factor = trace::index::micros_per(roles.time_unit);
            vdef.duration_path = roles.duration;
            vdef.duration_factor =
                trace::index::micros_per(roles.duration_unit);
        }
    }
    // Rows select by start; occupancy needs every event that overlaps the
    // window, which the aggregation then clips (the engine's raw scan selects
    // the clipped columns).
    vdef.window = plan.time_range;
    vdef.window_overlap =
        (for_aggregation &&
         std::any_of(plan.agg.begin(), plan.agg.end(),
                     [](const AggSpec& s) { return is_occupancy_op(s.op); })) ||
        std::any_of(plan.select.begin(), plan.select.end(), is_clip_token);
    // The source's `data` leaves the metadata phase out, which
    // phase("metadata") selects alone; `all`, and a source whose `data` keeps
    // it, read metadata records as rows like any other. Path-decoded records
    // have no metadata phase.
    const bool metadata = plan.phase == Phase::Metadata;
    if (!plan_by_path(plan)) {
        const bool rows = reads_metadata(plan);
        vdef.include_metadata = rows || metadata;
        vdef.metadata_records = rows;
        vdef.filter_metadata = !rows && metadata;
    }
    if (!vdef.time_path.empty())
        if (auto timed = add_time_conditions(plan, vdef); !timed)
            return timed.error();
    return vdef;
}

ViewScannerInput make_scanner_input(const ScanUnit& u,
                                    const ViewDefinition& vdef,
                                    const dstd::Optional<duql::Query>& q) {
    ViewScannerInput sin;
    sin.with_file_path(u.file_path)
        .with_index_path(u.index_path)
        .with_checkpoint_size(u.checkpoint_size)
        .with_byte_range(u.start_byte, u.end_byte)
        .with_checkpoint_idx(u.checkpoint_idx)
        .with_view(vdef);
    sin.indexer = u.indexer;
    if (u.query)
        sin.query = *u.query;
    else
        sin.query = q;
    return sin;
}

coro::CoroTask<dstd::Result<dstd::Vector<ScanUnit>>> gather_units(
    const ViewPlan& plan, const ViewDefinition& vdef,
    std::uint64_t& skipped_out) {
    dstd::Vector<dstd::Vector<ScanUnit>> per_file(plan.files.size());
    dstd::Vector<std::uint64_t> skip_v(plan.files.size(), 0);
    dstd::Vector<dstd::Optional<dstd::Error>> errors(plan.files.size());
    dstd::Vector<std::uint64_t> uc_sizes(plan.files.size());
    dstd::Vector<std::size_t> ckpt_counts(plan.files.size());
    for (std::size_t fi = 0; fi < plan.files.size(); ++fi) {
        uc_sizes[fi] = plan.files[fi].uncompressed_size;
        ckpt_counts[fi] = plan.files[fi].checkpoint_count;
    }

    // Supplied sizes skip the metadata read only when the index holds the
    // file's members: the read builds them, and a fold stamps its copy with
    // the members the scan read.
    dstd::Map<dstd::Path, trace::index::Snapshot> snapshots;
    // Roots with no snapshot: true when the store is missing, false when
    // taking one failed.
    dstd::Map<dstd::Path, bool> unopened;
    dstd::Vector<char> read_meta(plan.files.size(), 1);
    // A file the read finds larger than its supplied size is planned as with
    // no members, so the scan stays in the bound.
    dstd::Vector<char> clipped(plan.files.size(), 0);
    dstd::Vector<dstd::Optional<dftracer::utils::store::SourceStat>> known(
        plan.files.size());
    dstd::Vector<char> looked_up(plan.files.size(), 0);
    for (std::size_t fi = 0; fi < plan.files.size(); ++fi) {
        const auto& f = plan.files[fi];
        if (uc_sizes[fi] == 0 || ckpt_counts[fi] == 0) continue;
        if (f.index_path.empty()) {
            read_meta[fi] = 0;
            continue;
        }
        auto held = snapshots.find(f.index_path);
        if (held == snapshots.end()) {
            auto missed = unopened.find(f.index_path);
            if (missed == unopened.end()) {
                if (!common::input_exists(
                        trace::index::store_of(f.index_path))) {
                    missed = unopened.emplace(f.index_path, true).first;
                } else if (auto taken = snapshot_of(plan, f.index_path)) {
                    held = snapshots.emplace(f.index_path, std::move(*taken))
                               .first;
                } else {
                    missed = unopened.emplace(f.index_path, false).first;
                }
            }
            if (held == snapshots.end()) {
                read_meta[fi] = missed->second;
                continue;
            }
        }
        if (const auto file =
                held->second.file(fileio::get_logical_path(f.file_path)))
            known[fi] = file->stat();
        looked_up[fi] = 1;
        read_meta[fi] = !known[fi];
    }
    // A root that a read builds is taken again after it.
    for (std::size_t fi = 0; fi < plan.files.size(); ++fi)
        if (read_meta[fi]) snapshots.erase(plan.files[fi].index_path);
    for (std::size_t fi = 0; fi < plan.files.size(); ++fi)
        if (!snapshots.contains(plan.files[fi].index_path)) looked_up[fi] = 0;

    // Every file's metadata first, then the planners: a planner holds the
    // index root open read-only, and a file that must still build its index
    // there cannot open it read-write while it does.
    co_await coro::with_scope([&](coro::Scope& scope) -> coro::CoroTask<void> {
        for (std::size_t fi = 0; fi < plan.files.size(); ++fi) {
            if (!read_meta[fi]) continue;
            scope.spawn([&, fi]() -> coro::CoroTask<void> {
                // Each file keeps its own error, so the first file's error is
                // returned.
                if (is_cancelled(plan)) co_return;
                const auto& f = plan.files[fi];
                if (!common::input_exists(f.file_path)) {
                    errors[fi] =
                        dstd::Error::from_format<"File does not exist: {}">(
                            common::ErrorCode::NotFound, f.file_path);
                    co_return;
                }
                trace::MetadataCollectorUtility meta;
                auto md = co_await meta(
                    trace::MetadataCollectorUtilityInput::from_file(f.file_path)
                        .with_checkpoint_size(
                            checkpoint_size_or_default(f.checkpoint_size))
                        .with_force_rebuild(false)
                        .with_index(f.index_path));
                // Fail loudly: dropping the file would silently omit its
                // events from the result.
                if (!md.success) {
                    errors[fi] = dstd::Error::from_format<
                        "gather_units: metadata read failed for {}: {}">(
                        common::ErrorCode::Io, f.file_path, md.error_message);
                    co_return;
                }
                // Each missing field is filled on its own, so a supplied
                // byte bound stays when the count is missing.
                if (uc_sizes[fi] == 0) {
                    uc_sizes[fi] = md.uncompressed_size;
                } else if (md.uncompressed_size > uc_sizes[fi]) {
                    clipped[fi] = 1;
                }
                // The whole file is in the bound: its chunks read the bytes
                // one unit would. A count the caller gave stays its bound.
                if (!clipped[fi] && ckpt_counts[fi] == 0)
                    ckpt_counts[fi] = md.checkpoint_count;
            });
        }
        co_return;
    });
    for (const auto& e : errors)
        if (e) co_return *e;

    // One snapshot per index root, taken after the metadata pass may have
    // built the index, and shared read-only by every planner.
    dstd::Set<dstd::Path> seen_roots;
    for (const auto& f : plan.files) {
        if (f.index_path.empty()) continue;
        if (!seen_roots.insert(f.index_path).second) continue;
        if (snapshots.find(f.index_path) != snapshots.end()) continue;
        if (!common::input_exists(trace::index::store_of(f.index_path)))
            continue;
        if (auto taken = snapshot_of(plan, f.index_path))
            snapshots.emplace(f.index_path, std::move(*taken));
    }

    const trace::index::RecordSchema& read_as = plan_record_schema(plan);
    co_await coro::with_scope([&](coro::Scope& scope) -> coro::CoroTask<void> {
        for (std::size_t fi = 0; fi < plan.files.size(); ++fi) {
            scope.spawn([&, fi]() -> coro::CoroTask<void> {
                if (is_cancelled(plan)) co_return;
                const auto& f = plan.files[fi];
                const std::size_t ckpt =
                    checkpoint_size_or_default(f.checkpoint_size);
                const dstd::Path& index_path = f.index_path;

                ViewPlannerInput pin;
                pin.with_view(vdef)
                    .with_file_path(f.file_path)
                    .with_index_path(
                        !clipped[fi] && common::input_exists(
                                            trace::index::store_of(index_path))
                            ? index_path
                            : dstd::Path())
                    .with_uncompressed_size(uc_sizes[fi])
                    .with_checkpoint_count(ckpt_counts[fi])
                    .with_read_as(&read_as);
                const auto held = snapshots.find(index_path);
                dstd::Optional<dftracer::utils::store::SourceStat> members =
                    known[fi];
                if (held != snapshots.end() && !clipped[fi]) {
                    pin.with_snapshot(&held->second);
                    if (!looked_up[fi]) {
                        if (const auto file = held->second.file(
                                fileio::get_logical_path(f.file_path)))
                            members = file->stat();
                    }
                } else {
                    members.reset();
                }
                // Path-decoded files prune time through their time field.
                if (plan.time_range && !vdef.by_path)
                    pin.with_time_range(plan.time_range->first,
                                        plan.time_range->second);

                ViewPlannerUtility planner;
                auto planned = co_await planner(pin);
                // A planner error must propagate; file_may_match == false
                // is a legitimate prune, so that one stays a quiet skip.
                if (!planned) {
                    errors[fi] = planned.error();
                    co_return;
                }
                skip_v[fi] = planned->skipped_checkpoints;
                if (!planned->file_may_match) co_return;
                // A fold stamps only a scan of every chunk of the members.
                if (!planned->covers_chunk_table) members.reset();

                auto& out = per_file[fi];
                if (planned->candidates.empty()) co_return;
                // Without a store the first read builds the index.
                dstd::SharedPtr<trace::index::gzip::CheckpointIndexer> indexer;
                if (common::input_exists(trace::index::store_of(index_path))) {
                    auto made = trace::index::gzip::CheckpointIndexerFactory::
                        try_create(f.file_path, index_path, ckpt, false);
                    if (!made) {
                        errors[fi] = made.error();
                        co_return;
                    }
                    indexer = std::move(*made);
                }
                // A supplied size bounds the scan: an indexed span past it
                // is cut or left out, and a cut scan stamps nothing.
                const std::uint64_t bound = f.uncompressed_size;
                bool whole = true;
                for (const auto& c : planned->candidates) {
                    std::uint64_t start = c.start_byte;
                    std::uint64_t end = c.end_byte;
                    if (bound != 0) end = std::min(end, bound);
                    // A rebuild can merge members, so a pin can fall inside
                    // a chunk.
                    if (f.pinned_c_end > 0) {
                        start = std::max(start, f.pinned_uc_begin);
                        end = std::min(end, f.pinned_uc_end);
                    }
                    whole &= start == c.start_byte && end == c.end_byte;
                    if (start >= end) continue;
                    out.push_back(ScanUnit{f.file_path, index_path, ckpt,
                                           c.checkpoint_idx, start, end, 0,
                                           nullptr, indexer, members});
                }
                if (!whole)
                    for (auto& u : out) u.members.reset();
            });
        }
        co_return;
    });

    for (const auto& e : errors)
        if (e) co_return *e;
    skipped_out = 0;
    for (auto s : skip_v) skipped_out += s;
    dstd::Vector<ScanUnit> units;
    for (auto& v : per_file)
        for (auto& u : v) {
            u.seq = units.size();
            units.push_back(std::move(u));
        }
    co_return units;
}

ScanShape scan_shape(const ViewDefinition& vdef) {
    ScanShape s;
    // A phase selector is folded into the query, so a ph-filtered scan reports
    // itself filtered without any user predicate - which is what artifacts
    // covering other phases need to see.
    s.filtered = vdef.query.has_value();
    // Path-decoded records have no metadata phase, so none is left out.
    s.include_metadata = vdef.include_metadata || vdef.by_path;
    s.windowed = vdef.window.has_value();
    return s;
}

namespace {

// True if a scan of `plan` is to write `ext` of a file: its index lacks the
// extension at the current format and holds no evidence of another schema, or
// the file has no index yet. One snapshot serves every file of a root.
bool any_file_missing_extension(
    const ViewPlan& plan,
    dftracer::utils::trace::index::store::IndexExtension ext, OwnSchema& own) {
    dstd::Map<dstd::Path, trace::index::Snapshot> snapshots;
    const auto& schema = plan_record_schema(plan);
    for (const auto& f : plan.files) {
        auto at = snapshots.find(f.index_path);
        if (at == snapshots.end()) {
            // An index that cannot be read counts as missing the extension.
            auto taken = snapshot_of(plan, f.index_path);
            if (!taken) return true;
            at = snapshots.emplace(f.index_path, std::move(*taken)).first;
        }
        const auto file =
            at->second.file(fileio::get_logical_path(f.file_path));
        if (!file) return true;
        if (!trace::index::lacks_scan_copy(at->second, *file, ext)) continue;
        const auto evidence =
            trace::index::scan_evidence(at->second, *file, ext, schema, own);
        if (!evidence.has_value() ||
            *evidence != trace::index::ScanEvidence::Refused)
            return true;
    }
    return false;
}

// Bloom presence means the index was fully built, so once every file has it the
// ride-along stops attaching and a repeat scan pays no re-parse.
bool any_file_missing_bloom(const ViewPlan& plan, OwnSchema& own) {
    return any_file_missing_extension(
        plan, dftracer::utils::trace::index::store::IndexExtension::Stats, own);
}

bool any_file_missing_catalog(const ViewPlan& plan, OwnSchema& own) {
    return any_file_missing_extension(
        plan, dftracer::utils::trace::index::store::IndexExtension::Catalog,
        own);
}

}  // namespace

dstd::Result<dstd::Vector<dstd::UniquePtr<Fold>>> select_index_folds(
    const ViewPlan& plan, const ViewDefinition& vdef,
    dftracer::utils::dstd::StringIntern& intern) {
    dstd::Vector<dstd::UniquePtr<Fold>> kept;
    using dftracer::utils::trace::index::extensions::BloomFold;
    if (plan.files.empty() || !BloomFold::fits(scan_shape(vdef))) return kept;
    OwnSchema own(plan);
    if (!any_file_missing_bloom(plan, own)) return kept;
    const auto past_pin = is_past_pin(plan);
    if (!past_pin.has_value()) return past_pin.error();
    if (*past_pin) return kept;

    auto bloom = dstd::make_unique<BloomFold>(
        intern, dftracer::utils::trace::index::build::for_schema(
                    {}, plan_record_schema(plan)));
    bloom->read_with(plan_record_schema(plan), std::move(own));
    kept.push_back(std::move(bloom));
    return kept;
}

dstd::Result<dstd::UniquePtr<Fold>> select_catalog_fold(
    const ViewPlan& plan, const ViewDefinition& vdef,
    dftracer::utils::dstd::StringIntern& intern) {
    using trace::index::extensions::CatalogFold;
    if (plan.files.empty() || !CatalogFold::fits(scan_shape(vdef)))
        return dstd::UniquePtr<Fold>();
    OwnSchema own(plan);
    if (!any_file_missing_catalog(plan, own)) return dstd::UniquePtr<Fold>();
    const auto past_pin = is_past_pin(plan);
    if (!past_pin.has_value()) return past_pin.error();
    if (*past_pin) return dstd::UniquePtr<Fold>();
    auto fold = dstd::make_unique<CatalogFold>(
        intern, trace::index::build::for_schema({}, plan_record_schema(plan))
                    .params_hash(trace::index::store::IndexExtension::Catalog));
    fold->read_with(plan_record_schema(plan), std::move(own));
    return dstd::UniquePtr<Fold>(std::move(fold));
}

coro::CoroTask<dstd::Result<ExportStats>> for_each_scanned_batch(
    const ViewPlan& plan, const ViewDefinition& vdef, std::size_t slot_count,
    std::uint64_t limit,
    const dstd::Function<void(std::size_t, dstd::Span<const dstd::StringView>)>&
        on_batch,
    dstd::Span<Fold* const> folds,
    dftracer::utils::dstd::StringIntern* intern) {
    std::uint64_t skipped = 0;
    auto gathered = co_await gather_units(plan, vdef, skipped);
    if (!gathered) co_return gathered.error();
    auto units = std::move(*gathered);
    // 0 means one worker per unit (max parallelism); otherwise cap the fan-out.
    if (slot_count == 0) slot_count = std::max<std::size_t>(1, units.size());

    const std::uint64_t cap =
        limit > 0 ? limit : std::numeric_limits<std::uint64_t>::max();
    std::atomic<std::uint64_t> produced{0};
    std::atomic<std::size_t> next_unit{0};
    dstd::Vector<ScanCounts> counts_v(slot_count);
    const std::size_t nworkers = std::min(slot_count, units.size());
    dstd::Vector<CoverageSet> covered_v(nworkers);
    dstd::Vector<dstd::Optional<dstd::Error>> worker_errors(nworkers);
    std::atomic<bool> failed{false};

    bool any_needs_args = false;
    bool any_wants_schema = false;
    bool any_reads_every_field = false;
    bool skip_never_indexed = true;
    for (auto* f : folds) {
        skip_never_indexed &= !f->reads_never_indexed();
        any_needs_args |= f->needs_args();
        any_wants_schema |= f->wants_schema();
        any_reads_every_field |= f->reads_every_field();
    }
    // One slice of every fold per worker, owned here so a slice outlives the
    // coroutine that filled it; merged after the join.
    dstd::Vector<dstd::Vector<dstd::UniquePtr<Fold>>> fslice(nworkers);
    if (!folds.empty())
        for (std::size_t w = 0; w < nworkers; ++w)
            for (auto* f : folds) fslice[w].push_back(f->slice());

    co_await coro::with_scope([&](coro::Scope& scope) -> coro::CoroTask<void> {
        for (std::size_t w = 0; w < nworkers; ++w) {
            // Worker `w` hands batches to slot `w`; a coroutine never runs
            // concurrently with itself, so per-slot state needs no lock.
            scope.spawn([&, w]() -> coro::CoroTask<void> {
                // Sealed per unit, so a cap or cancel cutting the current unit
                // short drops only that one. Draining the batch loop is the
                // sole path to a claim; every break leaves the unit pending.
                PendingCoverage pending(covered_v[w]);
                auto& slices = fslice[w];
                dftracer::utils::json::RecordParser parser;
                dftracer::utils::json::Document document;
                dstd::Optional<dftracer::utils::dstd::InternCache> cache;
                if (intern) cache.emplace(*intern);
                dstd::String parse_buf;
                FoldEventBuffer fold_events;
                DecodeHints hints;
                // A dftracer event that also enumerates its schema leaves is
                // read by the DOM parser; a line it refuses is read on demand.
                const bool dom_decode = !vdef.by_path && any_wants_schema;
                for (;;) {
                    if (produced.load(std::memory_order_relaxed) >= cap) break;
                    if (failed.load(std::memory_order_relaxed)) break;
                    if (is_cancelled(plan)) break;
                    std::size_t i =
                        next_unit.fetch_add(1, std::memory_order_relaxed);
                    if (i >= units.size()) break;
                    ViewScannerInput sin =
                        make_scanner_input(units[i], vdef, vdef.query);
                    ViewScannerUtility scanner;
                    auto gen = scanner(sin);
                    bool complete = true;
                    for (;;) {
                        auto next = co_await gen.next();
                        if (!next) break;
                        if (!*next) {
                            worker_errors[w] = next->error();
                            failed.store(true, std::memory_order_relaxed);
                            complete = false;
                            break;
                        }
                        auto& b = *next;
                        if (b->events.empty()) {
                            counts_v[w].add(*b);
                            continue;
                        }
                        if (produced.load(std::memory_order_relaxed) >= cap) {
                            complete = false;
                            break;
                        }
                        if (is_cancelled(plan)) {
                            complete = false;
                            break;
                        }
                        counts_v[w].add(*b);
                        on_batch(w, b->events);
                        if (!slices.empty()) {
                            fold_events.clear();
                            for (auto line : b->events) {
                                if (dom_decode) {
                                    // The scan buffer carries no simdjson
                                    // padding, so parse each event into a
                                    // reused padded buffer; owned FoldEvents
                                    // let the folds outlive it.
                                    parse_buf.assign(line);
                                    parse_buf.resize(
                                        line.size() +
                                            simdjson::SIMDJSON_PADDING,
                                        '\0');
                                    auto doc = parser.parse(parse_buf.data(),
                                                            line.size(), false);
                                    if (!doc.error()) {
                                        extract_fold_event_into(
                                            fold_events.append(),
                                            doc.value_unsafe(), *intern,
                                            any_needs_args, nullptr,
                                            any_wants_schema, &hints, line);
                                        continue;
                                    }
                                    // A line the DOM parser refuses is read on
                                    // demand below.
                                }
                                auto parsed = document.parse(line);
                                if (!parsed) continue;
                                json::Value& record = *parsed;
                                FoldEvent& fe = fold_events.append();
                                if (vdef.by_path) {
                                    const DecodeOptions options{
                                        .capture_schema = any_wants_schema,
                                        .paths =
                                            any_wants_schema ||
                                                    any_reads_every_field ||
                                                    vdef.paths.empty()
                                                ? nullptr
                                                : &vdef.paths,
                                        .record_schema = vdef.record_schema,
                                        .path_fields = &vdef.path_fields,
                                        .max_children = any_wants_schema
                                                            ? INDEX_MAX_CHILDREN
                                                            : 0,
                                        .hints = &hints,
                                        .skip_never_indexed =
                                            any_wants_schema &&
                                            skip_never_indexed};
                                    decode_record_into(fe, record, *intern,
                                                       options, &*cache);
                                } else {
                                    extract_fold_event_into(
                                        fe, record, *intern, any_needs_args,
                                        &*cache, nullptr, any_wants_schema,
                                        &hints);
                                }
                                if (json::detail::ValueAccess::broken(record))
                                    fold_events.discard_last();
                            }
                            FoldBatch fb{fold_events.events(), units[i]};
                            bool step_failed = false;
                            for (auto& s : slices) {
                                auto stepped = s->step(fb);
                                if (stepped) continue;
                                worker_errors[w] = stepped.error();
                                failed.store(true, std::memory_order_relaxed);
                                step_failed = true;
                                break;
                            }
                            if (step_failed) {
                                complete = false;
                                break;
                            }
                        }
                        produced.fetch_add(b->events.size(),
                                           std::memory_order_relaxed);
                    }
                    if (!complete) {
                        for (auto& s : slices) s->drop_unit(units[i]);
                        break;
                    }
                    for (auto& s : slices) s->seal_unit(units[i]);
                    pending.mark_complete(units[i].file_path,
                                          units[i].checkpoint_idx);
                    pending.seal();
#if DFTRACER_UTILS_TEST_PROBES
                    if (auto* probe = g_scan_unit_probe.load())
                        probe(units[i], true);
#endif
                }
                co_return;
            });
        }
        co_return;
    });

    for (auto& e : worker_errors)
        if (e) co_return *e;

    CoverageSet covered;
    for (auto& c : covered_v) covered.absorb(std::move(c));
    // Captured before whole-file coverage is added below, which would inflate
    // the count.
    const std::size_t member_units = covered.size();

    // A file is whole only if nothing was pruned away and every one of its
    // units sealed. Pruning is decided inside gather_units, after the folds
    // were attached, so it cannot be a requirement they declare - it has to
    // land here, as a coverage fact.
    if (skipped == 0) covered.add_whole_files(units);

    for (std::size_t w = 0; w < nworkers; ++w)
        for (std::size_t k = 0; k < folds.size(); ++k)
            if (auto merged = folds[k]->merge(*fslice[w][k]); !merged)
                co_return merged.error();

    ExportStats st;
    st.chunks_skipped = skipped;
    st.chunks_scanned = units.size();
    st.chunks_covered = member_units;
    for (const auto& c : counts_v) c.add_to(st);
    st.truncated = produced.load(std::memory_order_relaxed) >= cap;
    for (auto* f : folds) {
        const auto committed = co_await f->finalize(covered);
        if (!committed.has_value()) co_return committed.error();
        if (*committed) st.artifacts_committed = true;
    }
    co_return counted(plan, st);
}

}  // namespace dftracer::utils::trace::views::detail
