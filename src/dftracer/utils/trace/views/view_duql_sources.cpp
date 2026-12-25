// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/async_generator.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/internal/dataframe_handle.h>
#include <dftracer/utils/dataframe/udf_registry.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/trace/views/stream_rows.h>
#include <dftracer/utils/trace/views/view_duql_internal.h>

#include <algorithm>
#include <utility>

namespace dftracer::utils::trace::views::duql_detail {

namespace {

// The names of the columns of `f`, a frame a source declaring `declared`
// hands out: its own when it has every declared column, else the declared
// ones by position, as the ops above read it, then its own. Columns past the
// declared ones are those its input returned beyond its schema.
void frame_ids(const dataframe::DataFrame& f,
               dstd::Span<const dstd::String> declared,
               dftracer::utils::dstd::StringIntern& intern,
               dstd::Vector<std::uint32_t>& ids) {
    const bool by_name =
        std::all_of(declared.begin(), declared.end(), [&](const auto& n) {
            return std::find(f.names.begin(), f.names.end(), n) !=
                   f.names.end();
        });
    ids.clear();
    for (std::size_t i = 0; i < f.names.size(); ++i)
        ids.push_back(intern.get_or_insert(!by_name && i < declared.size()
                                               ? dstd::StringView{declared[i]}
                                               : f.names[i].view()));
}

dstd::Vector<dstd::String> field_names(const dataframe::Schema& s) {
    dstd::Vector<dstd::String> out;
    for (const auto& f : s.fields) out.push_back(f.name);
    return out;
}

// A source over `inner` whose rows `Rows` reads and passes through `fn`.
template <class Rows>
class InnerSource final : public dataframe::Source {
   public:
    InnerSource(dataframe::LazyFrame inner, dataframe::Schema schema,
                FrameFn fn)
        : inner_(std::move(inner)),
          schema_(std::move(schema)),
          fn_(dstd::make_shared<FrameFn>(std::move(fn))) {}

    dataframe::Schema schema() const override { return schema_; }
    // The rows carry the columns the inner scan returned beyond its schema.
    bool undeclared_columns() const override { return true; }

    dstd::Result<dataframe::ScanResult> scan(
        const dataframe::ScanRequest& req) const override {
        dataframe::ScanResult r;
        r.cursor = dstd::make_unique<Rows>(
            inner_, fn_, req.projection,
            req.projection.empty() ? field_names(schema_) : req.projection);
        r.filters.assign(req.filters.size(), dataframe::Pushed::No);
        return r;
    }

   private:
    dataframe::LazyFrame inner_;
    dataframe::Schema schema_;
    dstd::SharedPtr<FrameFn> fn_;
};

// Rows of `inner`, collected, then passed through `finish` before any op
// above reads them.
class FinishRows final : public dataframe::Cursor {
   public:
    FinishRows(dataframe::LazyFrame inner, dstd::SharedPtr<FrameFn> finish,
               // types
               dstd::Vector<dstd::String> projection,
               // types
               dstd::Vector<dstd::String> declared)
        : inner_(std::move(inner)),
          finish_(std::move(finish)),
          projection_(std::move(projection)),
          declared_(std::move(declared)) {}

    coro::CoroTask<dataframe::MorselResult> next(
        std::int64_t max_rows) override {
        if (!rows_) {
            // GCC 12 destroys a temporary built inside co_await twice.
            auto collecting = inner_.collect();
            auto collected = co_await std::move(collecting);
            if (!collected) co_return collected.error();
            auto joining = dataframe::join_chunks(std::move(*collected));
            auto joined = co_await std::move(joining);
            if (!joined) co_return joined.error();
            auto finished = (*finish_)(std::move(*joined));
            if (!finished) co_return finished.error();
            dataframe::DataFrame f = std::move(*finished);
            if (!projection_.empty()) {
                auto selected = f.select(projection_);
                if (!selected) co_return selected.error();
                f = std::move(*selected);
            }
            intern_ = dstd::make_shared<dftracer::utils::dstd::StringIntern>();
            frame_ids(f, declared_, *intern_, ids_);
            auto scanned = dataframe::InMemorySource(std::move(f)).scan({});
            if (!scanned) co_return scanned.error();
            rows_ = std::move(scanned->cursor);
        }
        auto next_task = rows_->next(max_rows);
        auto m = co_await std::move(next_task);
        if (m && *m) {
            (*m)->dyn_state().name_ids = ids_;
            (*m)->dyn->intern = intern_;
        }
        co_return m;
    }

   private:
    dataframe::LazyFrame inner_;
    dstd::SharedPtr<FrameFn> finish_;
    dstd::Vector<dstd::String> projection_;
    dstd::Vector<dstd::String> declared_;
    dstd::UniquePtr<dataframe::Cursor> rows_;
    dstd::SharedPtr<dftracer::utils::dstd::StringIntern> intern_;
    dstd::Vector<std::uint32_t> ids_;
};

using FinishSource = InnerSource<FinishRows>;

// `map` over `f`, with a UDF in it polling the cancel of the task that reads.
dstd::Result<dataframe::DataFrame> map_batch(const FrameFn& map,
                                             dataframe::DataFrame f,
                                             coro::CancelView cancel) {
    const dataframe::UdfCancelScope scope(cancel);
    return map(std::move(f));
}

// Rows of `inner`, each batch passed through `map` as it streams.
class MapRows final : public detail::StreamedRows<MapRows> {
   public:
    MapRows(const dataframe::LazyFrame& inner, dstd::SharedPtr<FrameFn> map,
            dstd::Vector<dstd::String> projection,
            dstd::Vector<dstd::String> declared)
        : StreamedRows(inner.stream(), std::move(projection)),
          map_(std::move(map)),
          declared_(std::move(declared)) {}

    dstd::Result<dataframe::DataFrame> transform(dataframe::DataFrame f,
                                                 coro::CancelView cancel) {
        return map_batch(*map_, std::move(f), cancel);
    }

    void ids_of(const dataframe::DataFrame& f,
                dftracer::utils::dstd::StringIntern& intern,
                dstd::Vector<std::uint32_t>& ids) {
        frame_ids(f, declared_, intern, ids);
    }

   private:
    dstd::SharedPtr<FrameFn> map_;
    dstd::Vector<dstd::String> declared_;
};

using MapSource = InnerSource<MapRows>;

}  // namespace

// `f` with the columns `in` names, in order; one its rows lack is null.
dataframe::DataFrame aligned(
    dataframe::DataFrame f,
    dstd::Span<const dstd::Pair<dstd::String, dataframe::TypeId>> in) {
    bool same = f.names.size() == in.size();
    for (std::size_t i = 0; same && i < in.size(); ++i)
        same = f.names[i] == in[i].first;
    if (same) return f;
    dataframe::DataFrame out;
    const std::int64_t n = f.num_rows();
    for (const auto& [name, type] : in) {
        out.names.emplace_back(name);
        const auto it = std::find(f.names.begin(), f.names.end(), name);
        if (it != f.names.end()) {
            out.columns.push_back(
                f.columns[static_cast<std::size_t>(it - f.names.begin())]
                    .share());
            continue;
        }
        const bool scalar = type != dataframe::TypeId::Unknown &&
                            type != dataframe::TypeId::List &&
                            type != dataframe::TypeId::Struct;
        out.columns.push_back(dataframe::Series::nulls(
            scalar ? type : dataframe::TypeId::String, n));
    }
    for (std::size_t i = 0; i < f.names.size(); ++i)
        if (std::none_of(in.begin(), in.end(), [&](const auto& c) {
                return c.first == f.names[i];
            })) {
            out.names.emplace_back(f.names[i]);
            out.columns.push_back(f.columns[i].share());
        }
    return out;
}

namespace {

// One row per group of `inner`'s rows, folded by a GroupFold as they
// stream.
class FoldSource final : public dataframe::Source {
   public:
    FoldSource(dataframe::LazyFrame inner, dataframe::Schema schema,
               dstd::Vector<dstd::Pair<dstd::String, dataframe::TypeId>> in,
               dstd::Vector<dataframe::DataType> key_types,
               dstd::Vector<dataframe::query::FoldAgg> aggs)
        : inner_(std::move(inner)),
          schema_(std::move(schema)),
          in_(std::move(in)),
          key_types_(std::move(key_types)),
          aggs_(std::move(aggs)) {}

    dataframe::Schema schema() const override { return schema_; }

    dstd::Result<dataframe::ScanResult> scan(
        const dataframe::ScanRequest& req) const override {
        return detail::scan_rows<Rows>(*this, req);
    }

   private:
    class Rows final : public dataframe::Cursor {
       public:
        Rows(const FoldSource& src, dstd::Vector<dstd::String> projection)
            : batches_(src.inner_.stream()),
              fold_(src.key_types_, src.aggs_),
              in_(src.in_),
              projection_(std::move(projection)) {
            for (const auto& f : src.schema_.fields) names_.push_back(f.name);
        }

        coro::CoroTask<dataframe::MorselResult> next(
            std::int64_t max_rows) override {
            if (!rows_) {
                if (std::exchange(folded_, true))
                    co_return dataframe::MorselResult(dstd::nullopt);
                for (;;) {
                    auto batch = co_await batches_.next();
                    if (!batch) break;
                    if (!*batch) co_return batch->error();
                    auto added = fold_.add(aligned(std::move(**batch), in_));
                    if (!added) co_return added.error();
                }
                auto finished = fold_.finish(std::move(names_));
                if (!finished) co_return finished.error();
                dataframe::DataFrame f = std::move(*finished);
                auto scanned =
                    detail::scan_projected(std::move(f), projection_);
                if (!scanned) co_return scanned.error();
                rows_ = std::move(*scanned);
            }
            auto next_task = rows_->next(max_rows);
            co_return co_await std::move(next_task);
        }

       private:
        coro::AsyncGenerator<dstd::Result<dataframe::DataFrame>> batches_;
        dataframe::query::GroupFold fold_;
        dstd::Vector<dstd::Pair<dstd::String, dataframe::TypeId>> in_;
        dstd::Vector<dstd::String> names_;
        dstd::Vector<dstd::String> projection_;
        dstd::UniquePtr<dataframe::Cursor> rows_;
        bool folded_ = false;
    };

    dataframe::LazyFrame inner_;
    dataframe::Schema schema_;
    dstd::Vector<dstd::Pair<dstd::String, dataframe::TypeId>> in_;
    dstd::Vector<dataframe::DataType> key_types_;
    dstd::Vector<dataframe::query::FoldAgg> aggs_;
};

}  // namespace

dataframe::LazyFrame finish_source(dataframe::LazyFrame inner,
                                   dataframe::Schema schema, FrameFn finish) {
    return dataframe::LazyFrame::scan(dstd::make_shared<FinishSource>(
        std::move(inner), std::move(schema), std::move(finish)));
}

dataframe::LazyFrame map_source(dataframe::LazyFrame inner,
                                dataframe::Schema schema, FrameFn map) {
    return dataframe::LazyFrame::scan(dstd::make_shared<MapSource>(
        std::move(inner), std::move(schema), std::move(map)));
}

dataframe::LazyFrame fold_source(
    dataframe::LazyFrame inner, dataframe::Schema schema,
    dstd::Vector<dstd::Pair<dstd::String, dataframe::TypeId>> in,
    dstd::Vector<dataframe::DataType> key_types,
    dstd::Vector<dataframe::query::FoldAgg> aggs) {
    return dataframe::LazyFrame::scan(dstd::make_shared<FoldSource>(
        std::move(inner), std::move(schema), std::move(in),
        std::move(key_types), std::move(aggs)));
}

}  // namespace dftracer::utils::trace::views::duql_detail
