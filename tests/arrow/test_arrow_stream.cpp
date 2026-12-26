// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <arrow/arrow_helpers.h>
#include <dataframe/builders_types.h>
#include <dataframe/morsel_stream.h>
#include <dataframe/series_reprs.h>
#include <dftracer/utils/arrow/arrow.h>
#include <dftracer/utils/arrow/ipc.h>
#include <dftracer/utils/arrow/schema_reconcile.h>
#include <dftracer/utils/arrow/stream.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/coro/async_event.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/grace_join.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <nanoarrow/nanoarrow.h>
#include <span_list.h>
#include <task_result.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::arrow;
using namespace dftracer::utils::dataframe;

namespace {

DataFrame run(coro::CoroTask<dstd::Result<DataFrame>> t) {
    return dftu_utils_test::ok(default_runtime().submit(std::move(t)).get());
}

using test_types::sample_frame;

dstd::SharedPtr<const Source> src(DataFrame frame) {
    return dstd::make_shared<const InMemorySource>(std::move(frame));
}

// SPDX-License-Identifier: MIT
/// A source that gives the frames it was built with, one morsel each, and that
/// fails instead of batch `fail_at` (0 means never).
class ScriptedSource final : public Source {
   public:
    class ScriptedCursor final : public Cursor {
       public:
        ScriptedCursor(dstd::SharedPtr<const dstd::Vector<DataFrame>> frames,
                       std::int64_t fail_at,
                       dstd::Vector<dstd::String> projection,
                       bool names_from_data)
            : frames_(std::move(frames)),
              fail_at_(fail_at),
              projection_(std::move(projection)),
              names_from_data_(names_from_data) {}

        coro::CoroTask<MorselResult> next(std::int64_t) override {
            co_return step();
        }

        dstd::Optional<dstd::Vector<dstd::String>> out_names() const override {
            if (!names_from_data_) return dstd::nullopt;
            return last_names_;
        }

       private:
        MorselResult step() {
            const std::int64_t at = static_cast<std::int64_t>(index_);
            if (fail_at_ > 0 && at == fail_at_ - 1)
                return common::make_error<"scripted source: batch {} failed">(
                    common::ErrorCode::Io, at);
            if (index_ >= frames_->size()) return dstd::nullopt;
            const DataFrame& frame = (*frames_)[index_];
            last_names_.clear();
            for (const dstd::SharedString& name : frame.names)
                last_names_.push_back(dstd::String{name.view()});
            ++index_;
            Morsel morsel;
            morsel.rows = frame.num_rows();
            morsel.batch_index = at;
            if (projection_.empty()) {
                for (std::size_t i = 0; i < frame.columns.size(); ++i)
                    morsel.columns.push_back(
                        const_cast<Series&>(frame.columns[i]).share());
            } else {
                for (const dstd::String& name : projection_) {
                    bool found = false;
                    for (std::size_t i = 0; i < frame.names.size(); ++i) {
                        if (frame.names[i].view() != name) continue;
                        morsel.columns.push_back(
                            const_cast<Series&>(frame.columns[i]).share());
                        found = true;
                        break;
                    }
                    if (!found)
                        return common::make_error<
                            "scripted source: no column '{}'">(
                            common::ErrorCode::NotFound, name);
                }
            }
            return dstd::Optional<Morsel>(std::move(morsel));
        }

        dstd::SharedPtr<const dstd::Vector<DataFrame>> frames_;
        std::int64_t fail_at_ = 0;
        dstd::Vector<dstd::String> projection_;
        std::size_t index_ = 0;
        bool names_from_data_ = false;
        dstd::Vector<dstd::String> last_names_;
    };

    ScriptedSource(Schema schema, dstd::Vector<DataFrame> frames,
                   std::int64_t fail_at = 0, bool names_from_data = false)
        : schema_(std::move(schema)),
          frames_(dstd::make_shared<const dstd::Vector<DataFrame>>(
              std::move(frames))),
          fail_at_(fail_at),
          names_from_data_(names_from_data) {}

    Schema schema() const override { return schema_; }
    bool undeclared_columns() const override { return names_from_data_; }

    dstd::Result<ScanResult> scan(const ScanRequest& request) const override {
        ScanResult result;
        result.filters.assign(request.filters.size(), Pushed::No);
        result.cursor = dstd::make_unique<ScriptedCursor>(
            frames_, fail_at_, request.projection, names_from_data_);
        return result;
    }

   private:
    Schema schema_;
    dstd::SharedPtr<const dstd::Vector<DataFrame>> frames_;
    std::int64_t fail_at_ = 0;
    bool names_from_data_ = false;
};

/// A source whose first batch is `frame` and whose second never comes: its
/// cursor waits on an event that nobody sets, until the task is cancelled.
class BlockingSource final : public Source {
   public:
    class BlockingCursor final : public Cursor {
       public:
        explicit BlockingCursor(const BlockingSource* source)
            : source_(source) {}

        coro::CoroTask<MorselResult> next(std::int64_t) override {
            if (sent_) {
                coro::AsyncEvent::WaitAwaitable never(source_->never_);
                co_await never;
                co_return dstd::nullopt;
            }
            sent_ = true;
            Morsel morsel;
            morsel.rows = source_->frame_.num_rows();
            for (const Series& column : source_->frame_.columns)
                morsel.columns.push_back(const_cast<Series&>(column).share());
            co_return dstd::Optional<Morsel>(std::move(morsel));
        }

       private:
        const BlockingSource* source_;
        bool sent_ = false;
    };

    BlockingSource(Schema schema, DataFrame frame)
        : schema_(std::move(schema)), frame_(std::move(frame)) {}

    Schema schema() const override { return schema_; }

    dstd::Result<ScanResult> scan(const ScanRequest& request) const override {
        ScanResult result;
        result.filters.assign(request.filters.size(), Pushed::No);
        result.cursor = dstd::make_unique<BlockingCursor>(this);
        return result;
    }

   private:
    Schema schema_;
    DataFrame frame_;
    mutable coro::AsyncEvent never_;
};

/// A stream over `inner` that counts the get_next calls made on it.
struct CountingStream {
    ArrowArrayStream inner{};
    int get_next_calls = 0;
    int release_calls = 0;
    /// The get_next call (1-based) that fails with EIO; 0 means none.
    int fail_at = 0;
};

int counting_get_schema(ArrowArrayStream* stream, ArrowSchema* out) {
    auto* self = static_cast<CountingStream*>(stream->private_data);
    return self->inner.get_schema(&self->inner, out);
}

int counting_get_next(ArrowArrayStream* stream, ArrowArray* out) {
    auto* self = static_cast<CountingStream*>(stream->private_data);
    ++self->get_next_calls;
    if (self->fail_at == self->get_next_calls) {
        out->release = nullptr;
        return EIO;
    }
    return self->inner.get_next(&self->inner, out);
}

const char* counting_last_error(ArrowArrayStream* stream) {
    auto* self = static_cast<CountingStream*>(stream->private_data);
    return self->inner.get_last_error(&self->inner);
}

void counting_release(ArrowArrayStream* stream) {
    auto* self = static_cast<CountingStream*>(stream->private_data);
    ++self->release_calls;
    stream->private_data = nullptr;
    stream->release = nullptr;
    if (self->inner.release != nullptr) self->inner.release(&self->inner);
}

void install_counting(CountingStream& counting, ArrowArrayStream& out,
                      ArrowArrayStream& inner) {
    counting.inner = inner;
    out.get_schema = counting_get_schema;
    out.get_next = counting_get_next;
    out.get_last_error = counting_last_error;
    out.release = counting_release;
    out.private_data = &counting;
}

/// Releases a stream at the end of a test.
struct StreamGuard {
    ArrowArrayStream stream{};
    ~StreamGuard() {
        if (stream.release != nullptr) stream.release(&stream);
    }
};

dstd::Vector<std::int64_t> i64_values(const Series& column) {
    dstd::Vector<std::int64_t> out;
    for (std::int64_t i = 0; i < column.length(); ++i)
        out.push_back(column.data<std::int64_t>()[i]);
    return out;
}

}  // namespace

TEST_CASE("arrow export refuses a struct field name with a NUL byte") {
    dstd::Vector<std::int64_t> values{1};
    dstd::Vector<Series> fields;
    fields.push_back(Series::flat_i64(values.data(), 1));
    const dstd::String name("a\0b", 3);
    Series st = Series::structs(dstd::Span<const dstd::String>(&name, 1),
                                std::move(fields));
    REQUIRE(st.valid());
    CHECK_FALSE(to_arrow(st).has_value());

    StreamGuard out;
    REQUIRE(to_arrow_stream(st, &out.stream).has_value());
    ArrowSchema schema{};
    CHECK(out.stream.get_schema(&out.stream, &schema) == EINVAL);
    if (schema.release != nullptr) schema.release(&schema);
    const char* why = out.stream.get_last_error(&out.stream);
    REQUIRE(why != nullptr);
    CHECK(std::strstr(why, "NUL byte") != nullptr);
}

TEST_CASE("arrow stream: a later batch with a NUL field name is EINVAL") {
    dstd::Vector<std::int64_t> values{1};
    auto frame_of = [&](dstd::String name) {
        dstd::Vector<Series> fields;
        fields.push_back(Series::flat_i64(values.data(), 1));
        DataFrame df;
        df.names.push_back(dstd::SharedString{"s"});
        df.columns.push_back(Series::structs(
            dstd::Span<const dstd::String>(&name, 1), std::move(fields)));
        return df;
    };
    dstd::Vector<DataFrame> frames;
    frames.push_back(frame_of(dstd::String{"a"}));
    frames.push_back(frame_of(dstd::String("a\0b", 3)));
    Schema schema;
    schema.fields.push_back(
        Field{dstd::String{"s"}, frames[0].columns[0].data_type()});
    LazyFrame plan = LazyFrame::scan(
        dstd::make_shared<const ScriptedSource>(schema, std::move(frames)));

    StreamGuard out;
    REQUIRE(to_arrow_stream(std::move(plan), default_runtime(), &out.stream)
                .has_value());
    ArrowArray first_batch{};
    REQUIRE(out.stream.get_next(&out.stream, &first_batch) == 0);
    REQUIRE(first_batch.release != nullptr);
    first_batch.release(&first_batch);
    ArrowArray second_batch{};
    CHECK(out.stream.get_next(&out.stream, &second_batch) == EINVAL);
    CHECK(second_batch.release == nullptr);
    if (second_batch.release != nullptr) second_batch.release(&second_batch);
    const char* why = out.stream.get_last_error(&out.stream);
    REQUIRE(why != nullptr);
    CHECK(std::strstr(why, "NUL byte") != nullptr);
}

TEST_CASE("arrow stream: a Series round trips, one array per chunk") {
    dstd::Vector<std::int64_t> values{1, 2, 3};
    Series column = Series::flat_i64(values.data(), 3);

    StreamGuard out;
    REQUIRE(to_arrow_stream(column, &out.stream).has_value());
    auto back = series_from_arrow_stream(&out.stream);
    REQUIRE(back.has_value());
    CHECK(back->length() == 3);
    CHECK(back->type() == TypeId::Int64);
    CHECK(i64_values(*back) == values);
}

TEST_CASE(
    "arrow stream: float, string, bool and dictionary columns round trip") {
    SUBCASE("float64") {
        dstd::Vector<double> values{1.5, 2.5};
        Series column = Series::flat_f64(values.data(), 2);
        StreamGuard out;
        REQUIRE(to_arrow_stream(column, &out.stream).has_value());
        auto back = series_from_arrow_stream(&out.stream);
        REQUIRE(back.has_value());
        CHECK(back->type() == TypeId::Float64);
        CHECK(back->data<double>()[1] == 2.5);
    }
    SUBCASE("string") {
        Series column = Series::strings(
            dftu_utils_test::span_of<dstd::StringView>({"x", "yy", "zzz"}));
        StreamGuard out;
        REQUIRE(to_arrow_stream(column, &out.stream).has_value());
        auto back = series_from_arrow_stream(&out.stream);
        REQUIRE(back.has_value());
        CHECK(back->type() == TypeId::String);
        CHECK(back->length() == 3);
        CHECK(back->string_at(2) == "zzz");
    }
    SUBCASE("bool") {
        std::uint8_t bits = 0b101;
        Series column = Series::flat(TypeId::Bool, &bits, 3);
        StreamGuard out;
        REQUIRE(to_arrow_stream(column, &out.stream).has_value());
        auto back = series_from_arrow_stream(&out.stream);
        REQUIRE(back.has_value());
        CHECK(back->type() == TypeId::Bool);
        CHECK(back->length() == 3);
    }
    SUBCASE("dictionary") {
        Series column =
            Series::strings(
                dftu_utils_test::span_of<dstd::StringView>({"a", "b", "a"}))
                .dictionary_encode();
        REQUIRE(column.valid());
        StreamGuard out;
        REQUIRE(to_arrow_stream(column, &out.stream).has_value());
        auto back = series_from_arrow_stream(&out.stream);
        REQUIRE(back.has_value());
        CHECK(back->length() == 3);
        CHECK(back->type() == TypeId::String);
    }
}

TEST_CASE("arrow stream: a chunked Series round trips as two arrays") {
    dstd::Vector<std::int64_t> first{1, 2};
    dstd::Vector<std::int64_t> second{3, 4, 5};
    dstd::Vector<Series> parts;
    parts.push_back(Series::flat_i64(first.data(), 2));
    parts.push_back(Series::flat_i64(second.data(), 3));
    auto column = chunked_column(std::move(parts));
    REQUIRE(column.has_value());
    REQUIRE(dftu_series_chunk_count(column->handle()) == 2);
    CHECK(dftu_series_chunk_count(column->handle()) == 2);

    StreamGuard out;
    REQUIRE(to_arrow_stream(*column, &out.stream).has_value());
    ArrowSchema schema{};
    REQUIRE(out.stream.get_schema(&out.stream, &schema) == 0);
    CHECK(schema.format != nullptr);
    CHECK(dstd::StringView{schema.format} == "l");
    CHECK(schema.n_children == 0);
    schema.release(&schema);

    auto back = series_from_arrow_stream(&out.stream);
    REQUIRE(back.has_value());
    CHECK(dftu_series_chunk_count(back->handle()) == 2);
    CHECK(i64_values(back->materialize()) ==
          dstd::Vector<std::int64_t>{1, 2, 3, 4, 5});
}

TEST_CASE(
    "arrow stream: a DataFrame round trips, and an empty frame does too") {
    DataFrame frame = sample_frame(4);
    StreamGuard out;
    REQUIRE(to_arrow_stream(frame, &out.stream).has_value());
    auto back = dataframe_from_arrow_stream(&out.stream);
    REQUIRE(back.has_value());
    CHECK(back->names.size() == 2);
    CHECK(back->num_rows() == 4);
    CHECK(i64_values(back->columns[0].materialize()) ==
          dstd::Vector<std::int64_t>{0, 1, 2, 3});

    DataFrame empty = sample_frame(0);
    StreamGuard empty_out;
    REQUIRE(to_arrow_stream(empty, &empty_out.stream).has_value());
    auto empty_back = dataframe_from_arrow_stream(&empty_out.stream);
    REQUIRE(empty_back.has_value());
    CHECK(empty_back->names.size() == 2);
    CHECK(empty_back->num_rows() == 0);
}

TEST_CASE("arrow stream: a frame over two chunks gives one batch per chunk") {
    std::int64_t a1[] = {1, 2};
    std::int64_t a2[] = {3, 4, 5};
    std::int64_t b1[] = {10, 20};
    std::int64_t b2[] = {30, 40, 50};
    dstd::Vector<Series> first;
    first.push_back(Series::flat_i64(a1, 2));
    first.push_back(Series::flat_i64(b1, 2));
    dstd::Vector<Series> second;
    second.push_back(Series::flat_i64(a2, 3));
    second.push_back(Series::flat_i64(b2, 3));
    dstd::Vector<Series> columns;
    for (std::size_t i = 0; i < 2; ++i) {
        dstd::Vector<Series> parts;
        parts.push_back(std::move(first[i]));
        parts.push_back(std::move(second[i]));
        auto chunked = chunked_column(std::move(parts));
        REQUIRE(chunked.has_value());
        columns.push_back(std::move(*chunked));
    }
    DataFrame frame;
    frame.names.push_back(dstd::SharedString{"a"});
    frame.names.push_back(dstd::SharedString{"b"});
    frame.columns = std::move(columns);

    StreamGuard out;
    REQUIRE(to_arrow_stream(frame, &out.stream).has_value());
    int batches = 0;
    for (;;) {
        ArrowArray array{};
        REQUIRE(out.stream.get_next(&out.stream, &array) == 0);
        if (array.release == nullptr) break;
        ++batches;
        CHECK(array.n_children == 2);
        array.release(&array);
    }
    CHECK(batches == 2);
}

TEST_CASE("arrow stream: a filtered LazyFrame streams the rows collect gives") {
    LazyFrame plan = LazyFrame::scan(src(sample_frame(100000)))
                         .filter(col(0) > std::int64_t{99990});
    DataFrame collected = run(plan.collect());
    REQUIRE(collected.num_rows() == 9);

    StreamGuard out;
    REQUIRE(to_arrow_stream(std::move(plan), default_runtime(), &out.stream)
                .has_value());
    ArrowSchema declared{};
    REQUIRE(out.stream.get_schema(&out.stream, &declared) == 0);
    CHECK(declared.n_children ==
          static_cast<std::int64_t>(collected.names.size()));
    declared.release(&declared);
    auto streamed = dataframe_from_arrow_stream(&out.stream);
    REQUIRE(streamed.has_value());
    CHECK(streamed->names.size() == collected.names.size());
    CHECK(streamed->num_rows() == collected.num_rows());
    CHECK(i64_values(streamed->columns[0].materialize()) ==
          i64_values(collected.columns[0].materialize()));
}

TEST_CASE("arrow stream: releasing a lazy stream early stops the query") {
    Schema schema;
    schema.fields.push_back(Field{dstd::String{"a"}, scalar(TypeId::Int64)});
    dstd::Vector<std::int64_t> rows{1, 2, 3};
    DataFrame frame;
    frame.names.push_back(dstd::SharedString{"a"});
    frame.columns.push_back(Series::flat_i64(rows.data(), 3));
    LazyFrame plan = LazyFrame::scan(
        dstd::make_shared<const BlockingSource>(schema, std::move(frame)));
    auto* stream = new ArrowArrayStream{};
    REQUIRE(to_arrow_stream(std::move(plan), default_runtime(), stream)
                .has_value());
    ArrowSchema stream_schema{};
    REQUIRE(stream->get_schema(stream, &stream_schema) == 0);
    stream_schema.release(&stream_schema);
    ArrowArray first{};
    REQUIRE(stream->get_next(stream, &first) == 0);
    REQUIRE(first.release != nullptr);
    first.release(&first);

    const auto start = dstd::steady_now();
    stream->release(stream);
    const auto took = dstd::steady_now() - start;
    delete stream;
    CHECK(std::chrono::duration_cast<std::chrono::seconds>(took).count() < 5);
}

TEST_CASE("arrow stream: a failing batch is an error that sticks") {
    Schema schema;
    schema.fields.push_back(Field{dstd::String{"a"}, scalar(TypeId::Int64)});
    schema.fields.push_back(Field{dstd::String{"b"}, scalar(TypeId::Float64)});
    dstd::Vector<DataFrame> frames;
    frames.push_back(sample_frame(2));
    frames.push_back(sample_frame(3));
    frames.push_back(sample_frame(4));
    LazyFrame plan = LazyFrame::scan(
        dstd::make_shared<const ScriptedSource>(schema, std::move(frames), 3));

    StreamGuard out;
    REQUIRE(to_arrow_stream(std::move(plan), default_runtime(), &out.stream)
                .has_value());
    ArrowSchema declared{};
    REQUIRE(out.stream.get_schema(&out.stream, &declared) == 0);
    declared.release(&declared);

    int delivered = 0;
    const char* message = nullptr;
    for (;;) {
        ArrowArray batch{};
        const int code = out.stream.get_next(&out.stream, &batch);
        if (code == 0 && batch.release == nullptr) break;
        if (code != 0) {
            CHECK(code == EIO);
            message = out.stream.get_last_error(&out.stream);
            break;
        }
        ++delivered;
        batch.release(&batch);
    }
    CHECK(delivered == 2);
    REQUIRE(message != nullptr);
    CHECK(dstd::StringView{message}.find("batch 2 failed") !=
          dstd::StringView::npos);

    ArrowArray again{};
    CHECK(out.stream.get_next(&out.stream, &again) == EIO);
    CHECK(dstd::StringView{out.stream.get_last_error(&out.stream)} ==
          dstd::StringView{message});
}

TEST_CASE("arrow stream: a stream can go before it reads its error") {
    Schema schema;
    schema.fields.push_back(Field{dstd::String{"a"}, scalar(TypeId::Int64)});
    schema.fields.push_back(Field{dstd::String{"b"}, scalar(TypeId::Float64)});
    int delivered = 0;
    // The error is queued, refused or not made yet when its stream goes.
    for (int round = 0; round < 200; ++round) {
        dstd::Vector<DataFrame> frames;
        frames.push_back(sample_frame(2));
        LazyFrame plan =
            LazyFrame::scan(dstd::make_shared<const ScriptedSource>(
                schema, std::move(frames), 2));
        StreamGuard out;
        REQUIRE(to_arrow_stream(std::move(plan), default_runtime(), &out.stream)
                    .has_value());
        ArrowArray first{};
        if (out.stream.get_next(&out.stream, &first) != 0) continue;
        REQUIRE(first.release != nullptr);
        first.release(&first);
        ++delivered;
    }
    CHECK(delivered == 200);
}

TEST_CASE("arrow stream: a column added mid-stream goes to _extra") {
    Schema schema;
    schema.fields.push_back(Field{dstd::String{"a"}, scalar(TypeId::Int64)});
    dstd::Vector<DataFrame> frames;
    dstd::Vector<std::int64_t> one{1, 2};
    dstd::Vector<std::int64_t> two{3};
    dstd::Vector<std::int64_t> seven{7};
    DataFrame first;
    first.names.push_back(dstd::SharedString{"a"});
    first.columns.push_back(Series::flat_i64(one.data(), 2));
    frames.push_back(std::move(first));
    DataFrame second;
    second.names.push_back(dstd::SharedString{"a"});
    second.names.push_back(dstd::SharedString{"b"});
    second.columns.push_back(Series::flat_i64(two.data(), 1));
    second.columns.push_back(Series::flat_i64(seven.data(), 1));
    frames.push_back(std::move(second));
    LazyFrame plan = LazyFrame::scan(dstd::make_shared<const ScriptedSource>(
        schema, std::move(frames), 0, true));

    StreamGuard out;
    REQUIRE(to_arrow_stream(std::move(plan), default_runtime(), &out.stream)
                .has_value());
    ArrowSchema declared{};
    REQUIRE(out.stream.get_schema(&out.stream, &declared) == 0);
    REQUIRE(declared.n_children == 2);
    CHECK(dstd::StringView{declared.children[0]->name} == "a");
    CHECK(dstd::StringView{declared.children[1]->name} ==
          SchemaReconciler::EXTRA_COLUMN_NAME);
    declared.release(&declared);

    ArrowArray first_batch{};
    REQUIRE(out.stream.get_next(&out.stream, &first_batch) == 0);
    REQUIRE(first_batch.release != nullptr);
    CHECK(first_batch.length == 2);
    {
        ArrowArrayView extra;
        ArrowArrayViewInitFromType(&extra, NANOARROW_TYPE_STRING);
        REQUIRE(ArrowArrayViewSetArray(&extra, first_batch.children[1],
                                       nullptr) == NANOARROW_OK);
        CHECK(ArrowArrayViewIsNull(&extra, 0));
        CHECK(ArrowArrayViewIsNull(&extra, 1));
        ArrowArrayViewReset(&extra);
    }
    first_batch.release(&first_batch);

    ArrowArray second_batch{};
    REQUIRE(out.stream.get_next(&out.stream, &second_batch) == 0);
    REQUIRE(second_batch.release != nullptr);
    CHECK(second_batch.length == 1);
    {
        ArrowArrayView kept;
        ArrowArrayViewInitFromType(&kept, NANOARROW_TYPE_INT64);
        REQUIRE(ArrowArrayViewSetArray(&kept, second_batch.children[0],
                                       nullptr) == NANOARROW_OK);
        CHECK(ArrowArrayViewGetIntUnsafe(&kept, 0) == 3);
        ArrowArrayViewReset(&kept);

        ArrowArrayView extra;
        ArrowArrayViewInitFromType(&extra, NANOARROW_TYPE_STRING);
        REQUIRE(ArrowArrayViewSetArray(&extra, second_batch.children[1],
                                       nullptr) == NANOARROW_OK);
        const ArrowStringView text = ArrowArrayViewGetStringUnsafe(&extra, 0);
        CHECK(dstd::StringView(text.data, static_cast<std::size_t>(
                                              text.size_bytes)) == "{\"b\":7}");
        ArrowArrayViewReset(&extra);
    }
    second_batch.release(&second_batch);
}

TEST_CASE("arrow stream: a declared plan whose batch changes columns fails") {
    Schema schema;
    schema.fields.push_back(Field{dstd::String{"a"}, scalar(TypeId::Int64)});
    dstd::Vector<std::int64_t> one{1, 2};
    dstd::Vector<double> two{3.5};
    dstd::Vector<DataFrame> frames;
    DataFrame first;
    first.names.push_back(dstd::SharedString{"a"});
    first.columns.push_back(Series::flat_i64(one.data(), 2));
    frames.push_back(std::move(first));
    DataFrame second;
    second.names.push_back(dstd::SharedString{"a"});
    second.columns.push_back(Series::flat_f64(two.data(), 1));
    frames.push_back(std::move(second));
    LazyFrame plan = LazyFrame::scan(
        dstd::make_shared<const ScriptedSource>(schema, std::move(frames)));
    REQUIRE_FALSE(plan.has_undeclared_columns());

    StreamGuard out;
    REQUIRE(to_arrow_stream(std::move(plan), default_runtime(), &out.stream)
                .has_value());
    ArrowArray first_batch{};
    REQUIRE(out.stream.get_next(&out.stream, &first_batch) == 0);
    REQUIRE(first_batch.release != nullptr);
    CHECK(first_batch.n_children == 1);
    first_batch.release(&first_batch);
    ArrowArray second_batch{};
    CHECK(out.stream.get_next(&out.stream, &second_batch) == EIO);
    CHECK(second_batch.release == nullptr);
    const char* message = out.stream.get_last_error(&out.stream);
    REQUIRE(message != nullptr);
    CHECK(dstd::StringView{message}.find("other columns") !=
          dstd::StringView::npos);
}

TEST_CASE(
    "arrow stream: columns chunked on other boundaries stream as slices") {
    std::int64_t a1[] = {1, 2};
    std::int64_t a2[] = {3, 4, 5};
    std::int64_t b1[] = {10, 20, 30};
    std::int64_t b2[] = {40, 50};
    dstd::Vector<Series> a_parts;
    a_parts.push_back(Series::flat_i64(a1, 2));
    a_parts.push_back(Series::flat_i64(a2, 3));
    dstd::Vector<Series> b_parts;
    b_parts.push_back(Series::flat_i64(b1, 3));
    b_parts.push_back(Series::flat_i64(b2, 2));
    auto a = chunked_column(std::move(a_parts));
    auto b = chunked_column(std::move(b_parts));
    REQUIRE(a.has_value());
    REQUIRE(b.has_value());
    DataFrame frame;
    frame.names.push_back(dstd::SharedString{"a"});
    frame.names.push_back(dstd::SharedString{"b"});
    frame.columns.push_back(std::move(*a));
    frame.columns.push_back(std::move(*b));

    StreamGuard batches;
    REQUIRE(to_arrow_stream(frame, &batches.stream).has_value());
    std::int64_t rows = 0;
    for (;;) {
        ArrowArray array{};
        REQUIRE(batches.stream.get_next(&batches.stream, &array) == 0);
        if (array.release == nullptr) break;
        rows += array.length;
        for (std::int64_t i = 0; i < array.n_children; ++i)
            CHECK(array.children[i]->length == array.length);
        array.release(&array);
    }
    CHECK(rows == 5);

    StreamGuard out;
    REQUIRE(to_arrow_stream(frame, &out.stream).has_value());
    auto back = dataframe_from_arrow_stream(&out.stream);
    REQUIRE(back.has_value());
    REQUIRE(back->num_rows() == 5);
    CHECK(i64_values(back->columns[0].materialize()) ==
          dstd::Vector<std::int64_t>{1, 2, 3, 4, 5});
    CHECK(i64_values(back->columns[1].materialize()) ==
          dstd::Vector<std::int64_t>{10, 20, 30, 40, 50});
}

TEST_CASE("arrow stream: an import that fails releases its stream once") {
    for (int which = 0; which < 2; ++which) {
        CAPTURE(which);
        ArrowArrayStream inner{};
        REQUIRE(to_arrow_stream(sample_frame(3), &inner).has_value());
        CountingStream counting;
        counting.fail_at = 1;
        ArrowArrayStream wrapper{};
        install_counting(counting, wrapper, inner);
        const bool ok = which == 0
                            ? dataframe_from_arrow_stream(&wrapper).has_value()
                            : series_from_arrow_stream(&wrapper).has_value();
        CHECK_FALSE(ok);
        CHECK(counting.release_calls == 1);
        CHECK(wrapper.release == nullptr);
    }
}

TEST_CASE("arrow stream: a Series with flat and dictionary chunks streams") {
    dstd::Vector<Series> parts;
    parts.push_back(
        Series::strings(dftu_utils_test::span_of<dstd::StringView>({"a", "b"}))
            .dictionary_encode());
    parts.push_back(
        Series::strings(dftu_utils_test::span_of<dstd::StringView>({"c"})));
    auto chunked = chunked_column(std::move(parts));
    REQUIRE(chunked.has_value());
    StreamGuard out;
    REQUIRE(to_arrow_stream(*chunked, &out.stream).has_value());
    ArrowSchema schema{};
    REQUIRE(out.stream.get_schema(&out.stream, &schema) == 0);
    const bool dictionary = schema.dictionary != nullptr;
    schema.release(&schema);
    for (;;) {
        ArrowArray array{};
        REQUIRE(out.stream.get_next(&out.stream, &array) == 0);
        if (array.release == nullptr) break;
        CHECK((array.dictionary != nullptr) == dictionary);
        array.release(&array);
    }
}

TEST_CASE("arrow stream: a declared plan with no rows keeps its columns") {
    LazyFrame plan = LazyFrame::scan(src(sample_frame(10)))
                         .filter(col(0) > std::int64_t{100});
    StreamGuard out;
    REQUIRE(to_arrow_stream(std::move(plan), default_runtime(), &out.stream)
                .has_value());
    ArrowSchema schema{};
    REQUIRE(out.stream.get_schema(&out.stream, &schema) == 0);
    CHECK(schema.n_children == 2);
    schema.release(&schema);
    ArrowArray array{};
    REQUIRE(out.stream.get_next(&out.stream, &array) == 0);
    CHECK(array.release == nullptr);
}

TEST_CASE("arrow stream: importing a LazyFrame pulls only on collect") {
    DataFrame frame = sample_frame(3);
    ArrowArrayStream inner{};
    REQUIRE(to_arrow_stream(frame, &inner).has_value());
    CountingStream counting;
    ArrowArrayStream wrapper{};
    install_counting(counting, wrapper, inner);

    auto plan = lazyframe_from_arrow_stream(&wrapper);
    REQUIRE(plan.has_value());
    CHECK(counting.get_next_calls == 0);
    auto collected_result = default_runtime().submit(plan->collect()).get();
    REQUIRE(collected_result.has_value());
    DataFrame collected = std::move(*collected_result);
    CHECK(counting.get_next_calls > 0);
    CHECK(collected.num_rows() == 3);
    CHECK(collected.names.size() == 2);

    auto again = plan->collect();
    CHECK_FALSE(default_runtime().submit(std::move(again)).get().has_value());
}

TEST_CASE("arrow stream: a null stream is an error") {
    CHECK_FALSE(series_from_arrow_stream(nullptr).has_value());
    CHECK_FALSE(dataframe_from_arrow_stream(nullptr).has_value());
    CHECK_FALSE(lazyframe_from_arrow_stream(nullptr).has_value());
}

TEST_CASE("arrow stream: a stream with no batch gives no rows of its type") {
    ArrowSchema text;
    REQUIRE(ArrowSchemaInitFromType(&text, NANOARROW_TYPE_STRING) ==
            NANOARROW_OK);
    ArrowArrayStream none;
    REQUIRE(ArrowBasicArrayStreamInit(&none, &text, 0) == NANOARROW_OK);
    Series s = dftu_utils_test::ok(series_from_arrow_stream(&none));
    CHECK(s.length() == 0);
    CHECK(s.type() == TypeId::String);

    ArrowSchema row;
    ArrowSchemaInit(&row);
    REQUIRE(ArrowSchemaSetTypeStruct(&row, 2) == NANOARROW_OK);
    REQUIRE(ArrowSchemaSetType(row.children[0], NANOARROW_TYPE_INT64) ==
            NANOARROW_OK);
    REQUIRE(ArrowSchemaSetName(row.children[0], "i") == NANOARROW_OK);
    REQUIRE(ArrowSchemaSetType(row.children[1], NANOARROW_TYPE_STRING) ==
            NANOARROW_OK);
    REQUIRE(ArrowSchemaSetName(row.children[1], "s") == NANOARROW_OK);
    ArrowArrayStream rows;
    REQUIRE(ArrowBasicArrayStreamInit(&rows, &row, 0) == NANOARROW_OK);
    DataFrame f = dftu_utils_test::ok(dataframe_from_arrow_stream(&rows));
    CHECK(f.num_rows() == 0);
    REQUIRE(f.columns.size() == 2);
    CHECK(f.names[0] == "i");
    CHECK(f.columns[0].type() == TypeId::Int64);
    CHECK(f.columns[1].type() == TypeId::String);
}

namespace {

DataFrame list_frame(dstd::Span<const std::int32_t> offsets, Series values) {
    DataFrame frame;
    frame.names.push_back(dstd::SharedString{"l"});
    frame.columns.push_back(Series::list(offsets, std::move(values)));
    return frame;
}

Series strings_of(std::initializer_list<const char*> rows) {
    dstd::Vector<dstd::String> values;
    for (const char* r : rows) values.push_back(dstd::String(r));
    return Series::strings(values);
}

dstd::Vector<DataFrame> two_frames(DataFrame first, DataFrame second) {
    dstd::Vector<DataFrame> frames;
    frames.push_back(std::move(first));
    frames.push_back(std::move(second));
    return frames;
}

/// The item text of the list column of one stream batch, after the batch has
/// been validated against the stream schema.
dstd::Vector<dstd::String> list_items(const ArrowSchema* schema,
                                      ArrowArray* array) {
    ArrowArrayView view;
    ArrowError error{};
    REQUIRE(ArrowArrayViewInitFromSchema(&view, schema, &error) ==
            NANOARROW_OK);
    REQUIRE(ArrowArrayViewSetArray(&view, array, &error) == NANOARROW_OK);
    CHECK(ArrowArrayViewValidate(&view, NANOARROW_VALIDATION_LEVEL_FULL,
                                 &error) == NANOARROW_OK);
    ArrowArrayViewReset(&view);
    ArrowSchema copy;
    REQUIRE(ArrowSchemaDeepCopy(schema, &copy) == NANOARROW_OK);
    auto frame = dataframe_from_arrow(Batch::adopt(&copy, array));
    REQUIRE(frame.has_value());
    const Series items = frame->column("l").child(0);
    dstd::Vector<dstd::String> out;
    for (std::int64_t i = 0; i < items.length(); ++i)
        out.push_back(dstd::String(items.string_at(i)));
    return out;
}

}  // namespace

TEST_CASE(
    "arrow stream: an undeclared list column keeps its dictionary or plain "
    "child layout") {
    const dstd::Vector<std::int32_t> off{0, 2};
    for (bool dictionary_first : {true, false}) {
        auto dictionary = [] {
            return strings_of({"p", "q"}).dictionary_encode();
        };
        auto plain = [] { return strings_of({"r", "s"}); };
        dstd::Vector<DataFrame> frames = two_frames(
            list_frame(off, dictionary_first ? dictionary() : plain()),
            list_frame(off, dictionary_first ? plain() : dictionary()));
        LazyFrame lazy =
            LazyFrame::scan(dstd::make_shared<const ScriptedSource>(
                Schema{}, std::move(frames), 0, true));
        REQUIRE(lazy.has_undeclared_columns());
        StreamGuard out;
        REQUIRE(to_arrow_stream(std::move(lazy), default_runtime(), &out.stream)
                    .has_value());
        ArrowSchema schema{};
        REQUIRE(out.stream.get_schema(&out.stream, &schema) == 0);
        CHECK((schema.children[0]->children[0]->dictionary != nullptr) ==
              dictionary_first);
        dstd::Vector<dstd::Vector<dstd::String>> got;
        for (;;) {
            ArrowArray array{};
            REQUIRE(out.stream.get_next(&out.stream, &array) == 0);
            if (array.release == nullptr) break;
            got.push_back(list_items(&schema, &array));
        }
        schema.release(&schema);
        REQUIRE(got.size() == 2);
        CHECK(got[0] ==
              dstd::Vector<dstd::String>{dictionary_first ? "p" : "r",
                                         dictionary_first ? "q" : "s"});
        CHECK(got[1] ==
              dstd::Vector<dstd::String>{dictionary_first ? "r" : "p",
                                         dictionary_first ? "s" : "q"});
    }
}

TEST_CASE(
    "arrow stream: an undeclared list column whose child type changes "
    "fails") {
    const dstd::Vector<std::int32_t> off{0, 2};
    const std::int64_t ints[] = {1, 2};
    dstd::Vector<DataFrame> frames =
        two_frames(list_frame(off, strings_of({"p", "q"})),
                   list_frame(off, Series::flat_i64(ints, 2)));
    LazyFrame lazy = LazyFrame::scan(dstd::make_shared<const ScriptedSource>(
        Schema{}, std::move(frames), 0, true));
    StreamGuard out;
    REQUIRE(to_arrow_stream(std::move(lazy), default_runtime(), &out.stream)
                .has_value());
    ArrowArray first{};
    REQUIRE(out.stream.get_next(&out.stream, &first) == 0);
    first.release(&first);
    ArrowArray second{};
    CHECK(out.stream.get_next(&out.stream, &second) == EIO);
    CHECK(second.release == nullptr);
}

namespace {

struct JoinWidths {
    TypeId left;
    TypeId right;
};

struct Rows {
    std::int64_t from;
    std::int64_t to;
};

dstd::Vector<std::int64_t> ids_of(Rows rows) {
    dstd::Vector<std::int64_t> out;
    for (std::int64_t i = rows.from; i < rows.to; ++i) out.push_back(i);
    return out;
}

dstd::String text_of(std::int64_t id) {
    return dstd::fmt<"the key of a row, longer than a view holds inline: {}">(
        id);
}

/// The text of `ids` as `type` in the column `key`, and again in `name`.
DataFrame keyed_frame(dstd::Span<const std::int64_t> ids, TypeId type,
                      dstd::StringView key, dstd::StringView name) {
    dstd::Vector<dstd::String> text;
    for (const std::int64_t id : ids) text.push_back(text_of(id));
    const Series keys =
        Series::strings(text).cast(narrow_varwidth_type(type)).cast(type);
    return test_types::frame_of(key, keys.share(), name, keys.share());
}

/// @ref keyed_frame in frames of `morsel` rows.
LazyFrame keyed_scan(dstd::Span<const std::int64_t> ids, TypeId type,
                     dstd::StringView key, dstd::StringView name,
                     std::size_t morsel = 50) {
    dstd::Vector<DataFrame> frames;
    for (std::size_t at = 0; at < ids.size(); at += morsel)
        frames.push_back(
            keyed_frame(ids.subspan(at, std::min(morsel, ids.size() - at)),
                        type, key, name));
    Schema schema;
    schema.fields.push_back(Field{dstd::String{key}, scalar(type), true});
    schema.fields.push_back(Field{dstd::String{name}, scalar(type), true});
    return LazyFrame::scan(
        dstd::make_shared<const ScriptedSource>(schema, std::move(frames)));
}

void add_rows(dstd::Vector<dstd::String>& rows, const DataFrame& frame) {
    dstd::Vector<dstd::Vector<dstd::String>> columns;
    for (const Series& c : frame.columns) columns.push_back(cell_texts(c));
    for (std::int64_t r = 0; r < frame.num_rows(); ++r) {
        dstd::String row;
        for (const auto& c : columns)
            dstd::fmt_append<"{}|">(row, c[static_cast<std::size_t>(r)]);
        rows.push_back(std::move(row));
    }
}

dstd::Vector<dstd::String> sorted_rows(dstd::Span<const DataFrame> frames) {
    dstd::Vector<dstd::String> out;
    for (const DataFrame& f : frames) add_rows(out, f);
    std::sort(out.begin(), out.end());
    return out;
}

void check_types(const DataFrame& frame, const Schema& declared) {
    REQUIRE(frame.columns.size() == declared.fields.size());
    for (std::size_t c = 0; c < frame.columns.size(); ++c) {
        CAPTURE(c);
        CHECK(frame.columns[c].data_type() == declared.fields[c].type);
    }
}

/// Each batch of `plan`, alone, in an IPC file and in an Arrow stream, has the
/// types that the plan declares, and the rows are `want`.
void check_batches(const LazyFrame& plan, dstd::Span<const dstd::String> want) {
    const Schema declared = plan.output_schema();
    const auto same = [&](dstd::Span<const DataFrame> frames) {
        const auto rows = sorted_rows(frames);
        CHECK(std::equal(rows.begin(), rows.end(), want.begin(), want.end()));
    };
    const auto frames = test_types::morsels(plan);
    Writer writer = Writer::to_buffer();
    for (const DataFrame& f : frames) {
        check_types(f, declared);
        CHECK(writer.write(f).has_value());
    }
    same(frames);

    StreamGuard out;
    REQUIRE(to_arrow_stream(plan, default_runtime(), &out.stream).has_value());
    const auto streamed = dataframe_from_arrow_stream(&out.stream);
    CHECK(streamed.has_value());
    if (streamed) same({&*streamed, 1});
}

std::uint64_t rows_from_disk() {
    std::uint64_t rows = cross_join_spooled_rows();
#if DFTRACER_UTILS_TEST_PROBES
    rows += g_grace_rows_read.load();
#endif
    return rows;
}

/// Whether `rows_from_disk` counts the rows of a join of this kind.
constexpr bool counts_disk(JoinHow how) {
    return how == JoinHow::Cross || DFTRACER_UTILS_TEST_PROBES;
}

constexpr JoinHow JOIN_KINDS[] = {
    JoinHow::Inner, JoinHow::Left,   JoinHow::Right,
    JoinHow::Outer, JoinHow::Semi,   JoinHow::Anti,
    JoinHow::Cross, JoinHow::Lookup, JoinHow::Nest};

constexpr JoinWidths JOIN_WIDTHS[] = {
    {TypeId::String, TypeId::String},
    {TypeId::LargeString, TypeId::String},
    {TypeId::String, TypeId::LargeString},
    {TypeId::LargeString, TypeId::LargeString},
    {TypeId::Binary, TypeId::Binary},
    {TypeId::LargeBinary, TypeId::Binary},
    {TypeId::Binary, TypeId::LargeBinary},
    {TypeId::LargeBinary, TypeId::LargeBinary},
};

constexpr std::uint64_t JOIN_SMALL_BUDGET = 16384;
constexpr std::uint64_t JOIN_LARGE_BUDGET = std::uint64_t{64} << 20;
constexpr std::uint64_t JOIN_BUDGETS[] = {memory::NO_SPILL_BUDGET,
                                          JOIN_LARGE_BUDGET, JOIN_SMALL_BUDGET};

}  // namespace

TEST_CASE("arrow stream: a join gives each column its declared type") {
    // A cross join makes a row of each pair, so its sides are small.
    struct Sides {
        Rows left;
        Rows right;
        Rows cross_left;
        Rows cross_right;
    };
    const Sides sides[] = {
        {{0, 300}, {200, 900}, {0, 3}, {0, 120}},
        {{0, 0}, {200, 900}, {0, 0}, {0, 120}},
        {{0, 300}, {200, 200}, {0, 3}, {0, 0}},
    };
    for (const JoinWidths& w : JOIN_WIDTHS)
        for (const JoinHow how : JOIN_KINDS)
            for (const Sides& side : sides)
                for (const dstd::StringView right_key : {"k", "rk"}) {
                    CAPTURE(dstd::StringView(type_name(w.left)));
                    CAPTURE(dstd::StringView(type_name(w.right)));
                    CAPTURE(static_cast<int>(how));
                    CAPTURE(right_key);
                    const bool cross = how == JoinHow::Cross;
                    const Rows l = cross ? side.cross_left : side.left;
                    const Rows r = cross ? side.cross_right : side.right;
                    const auto left_ids = ids_of(l);
                    const auto right_ids = ids_of(r);
                    CAPTURE(l.to);
                    CAPTURE(r.to);
                    dstd::Vector<dstd::String> left_on;
                    dstd::Vector<dstd::String> right_on;
                    if (!cross) {
                        left_on.emplace_back("k");
                        right_on.emplace_back(right_key);
                    }
                    const DataFrame left =
                        keyed_frame(left_ids, w.left, "k", "l");
                    const DataFrame right =
                        keyed_frame(right_ids, w.right, right_key, "r");
                    const DataFrame eager = dftu_utils_test::ok(
                        left.join(right, left_on, right_on, how));
                    const auto want = sorted_rows({&eager, 1});
                    const LazyFrame resident =
                        left.lazy().join(right.lazy(), left_on, right_on, how);
                    check_types(eager, resident.output_schema());
                    const DataFrame collected = dftu_utils_test::ok(
                        default_runtime().submit(resident.collect()).get());
                    check_types(collected, resident.output_schema());
                    CHECK(sorted_rows({&collected, 1}) == want);

                    const bool both = l.to > l.from && r.to > r.from;
                    if (both &&
                        (how == JoinHow::Right || how == JoinHow::Outer)) {
                        dstd::Vector<dstd::String> pairs;
                        for (std::int64_t i = 0; i < r.to; ++i) {
                            if (i < r.from && how == JoinHow::Right) continue;
                            const auto text = text_of(i);
                            const dstd::StringView key = text;
                            const dstd::StringView none = "<null>";
                            const auto lt = i < l.to ? key : none;
                            const auto rt = i < r.from ? none : key;
                            pairs.push_back(
                                right_key == "k"
                                    ? dstd::fmt<"{}|{}|{}|">(key, lt, rt)
                                    : dstd::fmt<"{}|{}|{}|{}|">(lt, lt, rt,
                                                                rt));
                        }
                        std::sort(pairs.begin(), pairs.end());
                        CHECK(want == pairs);
                    }
                    for (const std::uint64_t budget : JOIN_BUDGETS) {
                        CAPTURE(budget);
                        const std::uint64_t before = rows_from_disk();
                        check_batches(keyed_scan(left_ids, w.left, "k", "l")
                                          .memory_budget(budget)
                                          .join(keyed_scan(right_ids, w.right,
                                                           right_key, "r"),
                                                left_on, right_on, how),
                                      want);
                        if (both && counts_disk(how))
                            CHECK((rows_from_disk() > before) ==
                                  (budget == JOIN_SMALL_BUDGET));
                    }
                }
}

TEST_CASE("arrow stream: a join on a join gives the declared types") {
    for (const JoinWidths& w : JOIN_WIDTHS)
        for (const JoinHow how : JOIN_KINDS) {
            CAPTURE(dstd::StringView(type_name(w.left)));
            CAPTURE(dstd::StringView(type_name(w.right)));
            CAPTURE(static_cast<int>(how));
            const bool cross = how == JoinHow::Cross;
            const Rows l = cross ? Rows{0, 3} : Rows{0, 300};
            const Rows r = cross ? Rows{0, 120} : Rows{200, 900};
            const auto left_ids = ids_of(l);
            const auto right_ids = ids_of(r);
            const dstd::Vector<dstd::String> k{"k"};
            const dstd::Vector<dstd::String> on =
                cross ? dstd::Vector<dstd::String>{} : k;
            const DataFrame inner = dftu_utils_test::ok(
                keyed_frame(right_ids, w.right, "k", "r")
                    .join(keyed_frame(right_ids, w.left, "k", "s"), k,
                          JoinHow::Inner));
            const DataFrame eager =
                dftu_utils_test::ok(keyed_frame(left_ids, w.left, "k", "l")
                                        .join(inner, on, on, how));
            const auto want = sorted_rows({&eager, 1});
            for (const std::uint64_t budget : JOIN_BUDGETS) {
                CAPTURE(budget);
                const std::uint64_t before = rows_from_disk();
                check_batches(
                    keyed_scan(left_ids, w.left, "k", "l")
                        .memory_budget(budget)
                        .join(keyed_scan(right_ids, w.right, "k", "r")
                                  .memory_budget(JOIN_LARGE_BUDGET)
                                  .join(keyed_scan(right_ids, w.left, "k", "s"),
                                        k, JoinHow::Inner),
                              on, on, how),
                    want);
                if (counts_disk(how))
                    CHECK((rows_from_disk() > before) ==
                          (budget == JOIN_SMALL_BUDGET));
            }
        }
}

TEST_CASE("arrow stream: a join of uneven parts gives the declared types") {
    struct Side {
        std::int64_t rows;
        std::size_t morsel;
        // The rows below this one share one key, each `step`th one of them.
        std::int64_t shared = 0;
        std::int64_t step = 1;
    };
    struct Shape {
        JoinHow how;
        Side left;
        Side right;
        std::uint64_t budget;
    };
    // A nest whose partitions hold none, one or many right morsels, one with a
    // key that fills a partition, and a cross join that joins the morsels of
    // its right side, then of its left one.
    const Shape shapes[] = {
        {JoinHow::Nest, {500, 500}, {45, 15}, 2048},
        {JoinHow::Nest, {200, 50, 200, 2}, {350, 50, 250}, 8192},
        {JoinHow::Cross, {1, 1}, {14, 10}, 1024},
        {JoinHow::Cross, {300, 100}, {300, 100}, 32768},
        {JoinHow::Cross, {300, 100}, {400, 100}, 65536},
    };
    const auto ids = [](const Side& side) {
        dstd::Vector<std::int64_t> out;
        for (std::int64_t i = 0; i < side.rows; ++i)
            out.push_back(i < side.shared && i % side.step == 0 ? 1000 : i);
        return out;
    };
    const dstd::Vector<dstd::String> on{"k"};
    for (const Shape& shape : shapes)
        for (const JoinWidths& w :
             {JoinWidths{TypeId::LargeString, TypeId::LargeString},
              JoinWidths{TypeId::String, TypeId::LargeString},
              JoinWidths{TypeId::LargeBinary, TypeId::Binary}}) {
            CAPTURE(dstd::StringView(type_name(w.left)));
            CAPTURE(dstd::StringView(type_name(w.right)));
            CAPTURE(static_cast<int>(shape.how));
            CAPTURE(shape.left.rows);
            CAPTURE(shape.right.rows);
            CAPTURE(shape.budget);
            const auto left = ids(shape.left);
            const auto right = ids(shape.right);
            const auto keys =
                shape.how == JoinHow::Cross ? dstd::Vector<dstd::String>{} : on;
            const DataFrame eager = dftu_utils_test::ok(
                keyed_frame(left, w.left, "k", "l")
                    .join(keyed_frame(right, w.right, "k", "r"), keys, keys,
                          shape.how));
            const std::uint64_t before = rows_from_disk();
            check_batches(keyed_scan(left, w.left, "k", "l", shape.left.morsel)
                              .memory_budget(shape.budget)
                              .join(keyed_scan(right, w.right, "k", "r",
                                               shape.right.morsel),
                                    keys, keys, shape.how),
                          sorted_rows({&eager, 1}));
            if (counts_disk(shape.how)) CHECK(rows_from_disk() > before);
        }
}

TEST_CASE("lazy concat reads Arrow streams with a required struct field") {
    StreamGuard streams[2];
    dstd::Vector<LazyFrame> plans;
    for (auto unit : {TimeUnit::Milli, TimeUnit::Nano}) {
        const std::int64_t values[] = {3};
        dstd::Vector<Series> fields;
        fields.push_back(test_types::make_timestamp(values, unit));
        DataFrame frame;
        frame.names.emplace_back("c");
        frame.columns.push_back(Series::structs({"a"}, std::move(fields)));
        auto batch = dftu_utils_test::ok(to_arrow(frame));
        ArrowSchema schema{};
        ArrowArray array{};
        batch.release_into(&schema, &array);
        schema.children[0]->children[0]->flags &= ~ARROW_FLAG_NULLABLE;
        auto& stream = streams[plans.size()].stream;
        REQUIRE(ArrowBasicArrayStreamInit(&stream, &schema, 1) == NANOARROW_OK);
        ArrowBasicArrayStreamSetArray(&stream, 0, &array);
        plans.push_back(
            dftu_utils_test::ok(lazyframe_from_arrow_stream(&stream)));
    }
    auto plan = plans[0].concat(std::move(plans[1]));
    const auto out = run(plan.collect());
    REQUIRE(out.num_rows() == 2);
    const auto child = out.columns[0].materialize().child(0);
    CHECK(child.data_type().time_unit() == TimeUnit::Nano);
    CHECK(i64_values(child) == dstd::Vector<std::int64_t>{3000000, 3});
}
