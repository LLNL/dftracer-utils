// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_DETAIL_FUNCTION_HANDLE_H
#define DFTRACER_UTILS_DATAFRAME_DETAIL_FUNCTION_HANDLE_H

#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>

#include <utility>

namespace dftracer::utils::dataframe::detail {

/// What the handles of a UDF and of a UDAF share: the name, the record and
/// whether the handle owns the registration, which its destruction then
/// removes. `Handle` is the class that derives from it. Move-only.
template <class Handle>
class FunctionHandle {
   public:
    FunctionHandle(dstd::String name, dstd::SharedPtr<const void> record,
                   bool is_owning) noexcept
        : name_(std::move(name)),
          record_(std::move(record)),
          is_owning_(is_owning) {}
    FunctionHandle(FunctionHandle&& other) noexcept
        : name_(std::move(other.name_)),
          record_(std::move(other.record_)),
          is_owning_(std::exchange(other.is_owning_, false)) {
        other.name_.clear();
    }
    FunctionHandle& operator=(FunctionHandle&& other) noexcept {
        if (this != &other) {
            if (is_owning_) unregister(name_);
            name_ = std::move(other.name_);
            record_ = std::move(other.record_);
            is_owning_ = std::exchange(other.is_owning_, false);
            other.name_.clear();
        }
        return *this;
    }
    FunctionHandle(const FunctionHandle&) = delete;
    FunctionHandle& operator=(const FunctionHandle&) = delete;
    ~FunctionHandle() {
        if (is_owning_) unregister(name_);
    }

    dstd::StringView name() const noexcept { return name_; }

    /// Whether destroying this handle removes the name from the registry.
    bool is_owning() const noexcept { return is_owning_; }

   private:
    dstd::String name_;

   protected:
    dstd::SharedPtr<const void> record_;

   private:
    /// Takes `name` out of the registry of `Handle`.
    static void unregister(dstd::StringView name);

    bool is_owning_;
};

}  // namespace dftracer::utils::dataframe::detail

#endif  // DFTRACER_UTILS_DATAFRAME_DETAIL_FUNCTION_HANDLE_H
