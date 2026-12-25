// SPDX-License-Identifier: MIT
#include <dftracer/utils/memory/block.h>
#include <dftracer/utils/memory/detail/heap.h>

#include <cassert>
#include <limits>
#include <new>

namespace dftracer::utils::memory {

static_assert(sizeof(Block) == 40);

namespace {

std::size_t header_span(std::size_t align) noexcept {
    return (sizeof(Block) + align - 1) & ~(align - 1);
}

std::size_t owned_bytes(std::size_t head, std::size_t bytes) noexcept {
    return head + bytes + BLOCK_PADDING;
}

}  // namespace

BlockRef Block::allocate(std::size_t bytes, std::size_t align) {
    if (align < BLOCK_ALIGN) align = BLOCK_ALIGN;
    std::size_t head = header_span(align);
    if (bytes >
        std::numeric_limits<std::size_t>::max() - 2 * head - BLOCK_PADDING) {
        detail::size_overflow();
    }
    // From our heap, not the C library: glibc keeps the pages a worker
    // thread's arena freed, and a large run here is mapped and given back.
    auto* base = static_cast<std::uint8_t*>(
        detail::allocate(owned_bytes(head, bytes), head));
    return BlockRef(
        ::new (base) Block(base + head, bytes, nullptr, nullptr, Kind::Owned));
}

BlockRef Block::try_allocate(std::size_t bytes, std::size_t align) noexcept {
    if (align < BLOCK_ALIGN) align = BLOCK_ALIGN;
    const std::size_t head = header_span(align);
    if (bytes >
        std::numeric_limits<std::size_t>::max() - 2 * head - BLOCK_PADDING)
        return BlockRef();
    auto* base = static_cast<std::uint8_t*>(
        detail::try_allocate(owned_bytes(head, bytes), head));
    if (base == nullptr) return BlockRef();
    return BlockRef(
        ::new (base) Block(base + head, bytes, nullptr, nullptr, Kind::Owned));
}

BlockRef Block::borrow(void* data, std::size_t bytes, Release release,
                       void* context, Kind kind) {
    assert(release != nullptr && kind != Kind::Owned);
    void* p = memory::detail::allocate(sizeof(Block), alignof(Block));
    return BlockRef(::new (p) Block(static_cast<std::uint8_t*>(data), bytes,
                                    release, context, kind));
}

void Block::destroy() noexcept {
    if (kind_ == Kind::Owned) {
        auto* base = reinterpret_cast<std::uint8_t*>(this);
        auto head = static_cast<std::size_t>(data_ - base);
        std::size_t total = owned_bytes(head, size_);
        this->~Block();
        memory::detail::deallocate(base, total);
        return;
    }
    Release release_fn = release_;
    void* context = context_;
    this->~Block();
    memory::detail::deallocate(this, sizeof(Block));
    release_fn(context);
}

}  // namespace dftracer::utils::memory
