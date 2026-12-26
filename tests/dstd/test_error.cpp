// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <doctest/doctest.h>

#include <cstdint>
#include <utility>

using namespace dftracer::utils;

namespace {

enum class TestError : std::int32_t {
    NotFound = 42,
    Parse = 7,
};

constexpr dstd::ErrorDomain TEST_ERROR_DOMAIN = dstd::make_error_domain("test");

constexpr dstd::ErrorCodeInfo TEST_ERROR_INFOS[] = {
    {&TEST_ERROR_DOMAIN, static_cast<std::int32_t>(TestError::NotFound),
     dstd::Condition::NotFound, "NOT_FOUND"},
    {&TEST_ERROR_DOMAIN, static_cast<std::int32_t>(TestError::Parse),
     dstd::Condition::Parse, "PARSE"},
};

constexpr const dstd::ErrorCodeInfo& error_info(TestError code) noexcept {
    switch (code) {
        case TestError::NotFound:
            return TEST_ERROR_INFOS[0];
        case TestError::Parse:
            return TEST_ERROR_INFOS[1];
    }
    return TEST_ERROR_INFOS[0];
}

memory::Pool& root() { return memory::detail::Manager::get().root(); }

/// A pool of its own that allocations go to, with the bytes live before them.
struct TrackedPool {
    explicit TrackedPool(dstd::StringView name) : pool(root().child(name)) {
        REQUIRE(pool);
        scope.emplace(*pool);
        base = root().live();
    }

    memory::PoolHandle pool;
    dstd::Optional<memory::detail::Scope> scope;
    std::size_t base = 0;
};

}  // namespace

static_assert(sizeof(dstd::Error) == 16);
static_assert(dstd::ErrorEnum<TestError>);
static_assert(dstd::ErrorEnum<dstd::Condition>);

TEST_CASE("Error carries domain code condition and name") {
    const dstd::Error err{TestError::NotFound};
    CHECK(err.code() == 42);
    CHECK(err.condition() == dstd::Condition::NotFound);
    CHECK(err.is(dstd::Condition::NotFound));
    CHECK(!err.is(dstd::Condition::Parse));
    CHECK(err.is_code(TestError::NotFound));
    CHECK(!err.is_code(TestError::Parse));
    CHECK(!err.is_code(dstd::Condition::NotFound));
    CHECK(err.in_domain(TEST_ERROR_DOMAIN));
    CHECK(!err.in_domain(dstd::CORE_ERROR_DOMAIN));
    CHECK(err.domain().name == "test");
    CHECK(err.domain().id == TEST_ERROR_DOMAIN.id);
    CHECK(err.name() == "NOT_FOUND");
    CHECK(err.message().empty());
}

TEST_CASE("a message is the only allocation and copies share it") {
    const TrackedPool tracked("error_message");
    const std::size_t base = tracked.base;
    {
        const dstd::Error plain{TestError::Parse};
        CHECK(root().live() == base);
        dstd::Error with_message{TestError::NotFound, "missing thing"};
        CHECK(root().live() > base);
        const void* message = with_message.message().data();
        dstd::Error copy = with_message;
        CHECK(copy.message().data() == message);
        CHECK(copy.message() == "missing thing");
        dstd::Error moved = std::move(with_message);
        CHECK(with_message.message().empty());
        CHECK(moved.message().data() == message);
        CHECK(moved.message() == "missing thing");
        moved = dstd::Error{TestError::Parse};
        CHECK(copy.message().data() == message);
    }
    CHECK(root().live() == base);
}

TEST_CASE("copy assignment drops the old message and shares the new one") {
    const TrackedPool tracked("error_assign");
    const std::size_t base = tracked.base;
    {
        dstd::Error target{TestError::Parse, "old text"};
        const dstd::Error source{TestError::NotFound, "new text"};
        target = source;
        CHECK(target.message() == "new text");
        CHECK(target.message().data() == source.message().data());
        CHECK(target.code() == 42);
        const dstd::Error& same = target;
        target = same;
        CHECK(target.message() == "new text");
    }
    CHECK(root().live() == base);
}

TEST_CASE("a format with no holes allocates nothing") {
    const TrackedPool tracked("error_static");
    const std::size_t base = tracked.base;
    {
        dstd::Error err =
            dstd::Error::from_format<"no holes here">(TestError::NotFound);
        CHECK(root().live() == base);
        CHECK(err.message() == "no holes here");
        CHECK(dstd::StringView(err.c_str()) == "no holes here");
        CHECK(err.code() == 42);
        CHECK(err.format() == "test#42 NOT_FOUND: no holes here");

        dstd::Error copy = err;
        dstd::Error moved = std::move(copy);
        CHECK(root().live() == base);
        CHECK(moved.message().data() == err.message().data());
        CHECK(moved.message() == "no holes here");

        dstd::Error heap{TestError::Parse, "heap text"};
        const std::size_t with_heap = root().live();
        CHECK(with_heap > base);
        heap = err;
        CHECK(root().live() == base);
        CHECK(heap.message() == "no holes here");
        heap = dstd::Error{TestError::Parse, "again heap"};
        CHECK(root().live() > base);
        err = heap;
        CHECK(err.message() == "again heap");
        err = dstd::Error::from_format<"back to static">(TestError::Parse);
        CHECK(heap.message() == "again heap");
        CHECK(err.message() == "back to static");
    }
    CHECK(root().live() == base);
}

TEST_CASE("a no-hole format unescapes braces without allocating") {
    const TrackedPool tracked("error_static_braces");
    const std::size_t base = tracked.base;
    {
        const dstd::Error err =
            dstd::Error::from_format<"json {{}} and {x}">(TestError::Parse);
        CHECK(root().live() == base);
        CHECK(err.message() == "json {} and {x}");
        CHECK(dstd::StringView(err.c_str()) == "json {} and {x}");
        const dstd::Error value_form =
            dstd::Error::from_format(TestError::Parse, "plain"_f);
        CHECK(root().live() == base);
        CHECK(value_form.message() == "plain");
    }
    CHECK(root().live() == base);
}

TEST_CASE("an empty format has no message and a format with holes allocates") {
    const TrackedPool tracked("error_static_holes");
    const std::size_t base = tracked.base;
    {
        const dstd::Error empty =
            dstd::Error::from_format<"">(TestError::Parse);
        CHECK(empty.message().empty());
        CHECK(dstd::StringView(empty.c_str()).empty());
        CHECK(root().live() == base);
        const dstd::Error filled =
            dstd::Error::from_format<"value {}">(TestError::Parse, 7);
        CHECK(filled.message() == "value 7");
        CHECK(root().live() > base);
    }
    CHECK(root().live() == base);
}

TEST_CASE("an attachment goes with the last copy of its error") {
    struct Counted : dstd::ErrorAttachment {
        int count = 0;
    };
    const auto count = [](dstd::ErrorAttachment* self) noexcept {
        ++static_cast<Counted*>(self)->count;
    };
    Counted first{{count}};
    Counted second{{count}};
    {
        dstd::Error error{TestError::NotFound, "missing thing"};
        CHECK(error.attachment() == nullptr);
        CHECK(error.attach(&first));
        CHECK_FALSE(error.attach(&second));
        const dstd::Error copy = error;
        CHECK(copy.attachment() == &first);
        {
            const dstd::Error moved = std::move(error);
            CHECK(moved.attachment() == &first);
        }
        CHECK(first.count == 0);
    }
    CHECK(first.count == 1);
    CHECK(second.count == 0);

    dstd::Error bare{TestError::NotFound};
    CHECK_FALSE(bare.attach(&second));
    dstd::Error constant =
        dstd::Error::from_format<"constant text">(TestError::NotFound);
    CHECK_FALSE(constant.attach(&second));
    CHECK(constant.attachment() == nullptr);
    CHECK(second.count == 0);
}

TEST_CASE("Error formats like the legacy error") {
    const dstd::Error err{TestError::NotFound, "missing thing"};
    CHECK(err.format() == "test#42 NOT_FOUND: missing thing");

    const dstd::Error core{dstd::Condition::Timeout, "late"};
    CHECK(core.format() == "dftracer.utils.core#7 TIMEOUT: late");
}

TEST_CASE("Condition is a core error enum") {
    const dstd::Error err{dstd::Condition::Timeout};
    CHECK(err.code() == static_cast<std::int32_t>(dstd::Condition::Timeout));
    CHECK(err.domain().id == dstd::CORE_ERROR_DOMAIN.id);
    CHECK(err.domain().name == "dftracer.utils.core");
    CHECK(err.name() == "TIMEOUT");
    CHECK(err.condition() == dstd::Condition::Timeout);
    CHECK(err.is(dstd::Condition::Timeout));
}

TEST_CASE("Expected holds an Error") {
    dstd::Expected<int, dstd::Error> result = dstd::Unexpected<dstd::Error>(
        dstd::Error{dstd::Condition::Unsupported});
    REQUIRE(!result.has_value());
    CHECK(result.error().is(dstd::Condition::Unsupported));
    CHECK(result.error().message().empty());
}
