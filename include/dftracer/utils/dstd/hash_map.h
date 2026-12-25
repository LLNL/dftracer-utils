// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_HASH_MAP_H
#define DFTRACER_UTILS_DSTD_HASH_MAP_H

#include <dftracer/utils/dstd/hasher.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/vendor/unordered_dense.h>
#include <dftracer/utils/memory/allocator.h>

#include <cstddef>
#include <functional>
#include <utility>

namespace dftracer::utils::dstd {

/// The equality is transparent, so with a transparent hasher such as
/// Hash<String> the table finds by std::string_view.
template <class K, class V, class H = Hash<K>, class Eq = Equal<K>>
using HashMap =
    ankerl::unordered_dense::map<K, V, H, Eq, memory::Allocator<Pair<K, V>>>;

template <class T, class H = Hash<T>, class Eq = Equal<T>>
using HashSet = ankerl::unordered_dense::set<T, H, Eq, memory::Allocator<T>>;

/// Charged to the pool their allocator names, on any thread.
template <class K, class V, class H = Hash<K>, class Eq = Equal<K>>
using PoolHashMap =
    ankerl::unordered_dense::map<K, V, H, Eq,
                                 memory::PoolAllocator<Pair<K, V>>>;

template <class T, class H = Hash<T>, class Eq = Equal<T>>
using PoolHashSet =
    ankerl::unordered_dense::set<T, H, Eq, memory::PoolAllocator<T>>;

namespace detail {
/// Gives no block, so a table that holds no entry sizes itself and takes
/// nothing.
template <class T>
struct SizingAllocator {
    using value_type = T;
    SizingAllocator() noexcept = default;
    template <class U>
    constexpr SizingAllocator(const SizingAllocator<U>&) noexcept {}
    T* allocate(std::size_t) noexcept { return nullptr; }
    void deallocate(T*, std::size_t) noexcept {}
    template <class U>
    constexpr bool operator==(const SizingAllocator<U>&) const noexcept {
        return true;
    }
};
}  // namespace detail

/// The bytes `reserve(n)` takes in an empty HashMap<K, V, H, Eq>.
template <class K, class V, class H = Hash<K>, class Eq = Equal<K>>
std::size_t hash_map_bytes(std::size_t n) {
    using Table =
        ankerl::unordered_dense::map<K, V, H, Eq,
                                     detail::SizingAllocator<Pair<K, V>>>;
    Table table;
    table.reserve(0);
    table.rehash(n);
    return n * sizeof(typename Table::value_type) +
           table.bucket_count() * sizeof(typename Table::bucket_type);
}

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_HASH_MAP_H
