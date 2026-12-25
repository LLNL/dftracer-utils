// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_SCOPED_ENV_H
#define DFTRACER_UTILS_TESTS_SCOPED_ENV_H

#include <dftracer/utils/common/env.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>
#include <stdlib.h>

#include <utility>

namespace dftu_utils_test {

// Sets the environment variable `name` to `value`, or unsets it without a
// value, and puts the value from before back at its end. An empty value counts
// as unset, as in Env::get.
class ScopedEnv {
   public:
    explicit ScopedEnv(dftracer::utils::dstd::String name)
        : name_(std::move(name)) {
        if (const auto old = dftracer::utils::common::Env::get(name_))
            old_.emplace(*old);
        REQUIRE(::unsetenv(name_.c_str()) == 0);
    }
    ScopedEnv(dftracer::utils::dstd::String name,
              dftracer::utils::dstd::CStringView value)
        : ScopedEnv(std::move(name)) {
        REQUIRE(::setenv(name_.c_str(), value.c_str(), 1) == 0);
    }
    ~ScopedEnv() {
        if (old_)
            CHECK(::setenv(name_.c_str(), old_->c_str(), 1) == 0);
        else
            CHECK(::unsetenv(name_.c_str()) == 0);
    }
    ScopedEnv(const ScopedEnv&) = delete;
    ScopedEnv& operator=(const ScopedEnv&) = delete;

   private:
    dftracer::utils::dstd::String name_;
    dftracer::utils::dstd::Optional<dftracer::utils::dstd::String> old_;
};

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_SCOPED_ENV_H
