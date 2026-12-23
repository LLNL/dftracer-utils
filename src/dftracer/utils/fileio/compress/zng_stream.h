// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_FILEIO_COMPRESS_ZNG_STREAM_H
#define DFTRACER_UTILS_FILEIO_COMPRESS_ZNG_STREAM_H

#include <zlib-ng.h>

#include <cstdint>

namespace dftracer::utils::fileio::compress {

/// Opens `zs` for inflate with zng_inflateInit2. A positive `window_bits` (zlib
/// or gzip format) makes zlib-ng verify the checksum itself, and the open is
/// counted in zlib_checksum_streams_opened(), a raw stream is not. The first
/// call also runs zlib-ng's one-time CPU-feature init before concurrent use.
/// The stream allocates through memory::detail::c_malloc, so its state is
/// tracked.
std::int32_t open_inflate_stream(zng_stream& zs, int window_bits);

/// Runs zng_inflate, zng_inflateReset or zng_inflateEnd on a stream from
/// open_inflate_stream. Each library that calls zlib-ng itself links its own
/// copy, whose CPU-feature init open_inflate_stream does not run.
std::int32_t run_inflate_stream(zng_stream& zs, int flush);
std::int32_t reset_inflate_stream(zng_stream& zs);
void close_inflate_stream(zng_stream& zs);

}  // namespace dftracer::utils::fileio::compress

#endif  // DFTRACER_UTILS_FILEIO_COMPRESS_ZNG_STREAM_H
