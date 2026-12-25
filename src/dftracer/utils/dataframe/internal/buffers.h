// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_BUFFERS_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_BUFFERS_H

#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/block.h>

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <utility>

namespace dftracer::utils::dataframe {

using memory::BufferView;

/// A new owned block of `bytes` on the memory heap, viewed whole. The bytes
/// are not initialized.
inline BufferView new_buffer(std::size_t bytes,
                             std::size_t align = memory::BLOCK_ALIGN) {
    return BufferView(memory::Block::allocate(bytes, align));
}

/// @ref new_buffer, or an empty view when the memory is not available.
inline BufferView try_new_buffer(std::size_t bytes) {
    memory::BlockRef block = memory::Block::try_allocate(bytes);
    return block ? BufferView(std::move(block)) : BufferView();
}

/// The bytes of `view` for writing while the column that holds it is being
/// built. The view must be the only reference to an owned block, so no
/// reader sees the bytes change. Debug builds assert.
inline std::uint8_t* writable(BufferView& view) noexcept {
    assert(view.block() && view.block().kind() == memory::Block::Kind::Owned &&
           view.block().unique());
    return const_cast<std::uint8_t*>(view.data());
}

/// A new owned block holding a copy of the `bytes` bytes at `data`.
inline BufferView copy_buffer(const void* data, std::size_t bytes) {
    BufferView out = new_buffer(bytes);
    if (bytes != 0) std::memcpy(writable(out), data, bytes);
    return out;
}

/// A new owned bitmap block holding a copy of the validity bits of `n` rows.
inline BufferView copy_bitmap(const std::uint8_t* bits, std::int64_t n) {
    return copy_buffer(bits, static_cast<std::size_t>((n + 7) / 8));
}

/// The Arrow bitmap of `flags`, a sized and indexed sequence: bit i, least
/// significant first, is set when `flags[i]` is true.
template <class Flags>
dstd::Vector<std::uint8_t> bitmap_of(const Flags& flags) {
    dstd::Vector<std::uint8_t> bits((flags.size() + 7) / 8, 0);
    for (std::size_t i = 0; i < flags.size(); ++i)
        if (flags[i]) bits[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
    return bits;
}

/// `bytes` foreign bytes at `data`, kept alive by a copy of `owner` that is
/// dropped when the last view of the block goes, on that thread.
inline BufferView borrow_buffer(
    const void* data, std::size_t bytes, dstd::SharedPtr<const void> owner,
    memory::Block::Kind kind = memory::Block::Kind::Borrowed) {
    auto held =
        dstd::make_unique<dstd::SharedPtr<const void>>(std::move(owner));
    BufferView view(memory::Block::borrow(
        const_cast<void*>(data), bytes,
        [](void* context) {
            dstd::UniquePtr<dstd::SharedPtr<const void>>(
                static_cast<dstd::SharedPtr<const void>*>(context))
                .reset();
        },
        held.get(), kind));
    held.release();
    return view;
}

/// A scratch array of trivially copyable T in one owned block with no value
/// initialization, the same allocation path as a column. Move only.
template <class T>
class Scratch {
   public:
    Scratch() = default;
    explicit Scratch(std::size_t n) { resize(n); }
    Scratch(const Scratch&) = delete;
    Scratch& operator=(const Scratch&) = delete;
    Scratch(Scratch&&) noexcept = default;
    Scratch& operator=(Scratch&&) noexcept = default;

    void resize(std::size_t n) {
        buf_ = memory::Block::allocate(n * sizeof(T));
        n_ = n;
    }
    void reset() {
        buf_.reset();
        n_ = 0;
    }
    T* data() {
        return buf_ ? reinterpret_cast<T*>(buf_.mutable_data()) : nullptr;
    }
    const T* data() const {
        return buf_ ? reinterpret_cast<const T*>(buf_.data()) : nullptr;
    }
    std::size_t size() const { return n_; }
    T& operator[](std::size_t i) { return data()[i]; }
    const T& operator[](std::size_t i) const { return data()[i]; }
    void swap(Scratch& o) noexcept {
        buf_.swap(o.buf_);
        std::swap(n_, o.n_);
    }

   private:
    memory::BlockRef buf_;
    std::size_t n_ = 0;
};

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_BUFFERS_H
