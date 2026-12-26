# SPDX-License-Identifier: MIT
# ##############################################################################
# Dependencies
# ##############################################################################

add_rpath()

need_zlib()
need_libdeflate()
need_zstd()
need_simdjson()
need_boost_math()

need_nanoarrow()
need_highway()
need_pcre2()
need_utf8proc()
if(DFTRACER_UTILS_ENABLE_VECTORSCAN)
  need_vectorscan()
endif()
install_private_static_deps()

# Packages a static library finds beside its own, because its archive links
# them privately. Highway and utf8proc come from dftracer_utils_deps.
set(DFTU_ARROW_PACKAGES)
set(DFTU_PC_NANOARROW)
set(DFTU_ARROW_PACKAGES nanoarrow)
set(DFTU_PC_NANOARROW "-lnanoarrow")
# The archives that a static library of ours needs beside it, for the Libs.private
# line of its pkg-config file.
set(DFTU_PC_VECTORSCAN)
set(DFTU_VECTORSCAN_PACKAGES)
if(DFTRACER_UTILS_ENABLE_VECTORSCAN)
  set(DFTU_VECTORSCAN_PACKAGES dftracer_utils_vectorscan)
  set(DFTU_PC_VECTORSCAN "-ldftracer_utils_hs")
endif()
set(DFTU_PC_PRIVATE_memory "-lpthread -ldl")
set(DFTU_PC_PRIVATE_common "-lpthread")
if(DFTRACER_UTILS_HAVE_LUSTREAPI)
  set(DFTU_PC_PRIVATE_common "${DFTU_PC_PRIVATE_common} -llustreapi")
endif()
set(DFTU_PC_PRIVATE_comm "")
set(DFTU_PC_PRIVATE_json "-lsimdjson")
set(DFTU_PC_PRIVATE_fileio "-ldftracer_utils_zlib -ldeflate")
set(DFTU_PC_PRIVATE_store "-ldeflate -lzstd")
# Keep the static Vectorscan archive's symbols out of a shared library's
# dynamic symbol table (GNU-style linkers only).
function(dftu_exclude_vectorscan_symbols target)
  if(APPLE OR WIN32)
    return()
  endif()
  get_target_property(hs_lib dftracer_utils_vectorscan::hs IMPORTED_LOCATION)
  if(hs_lib)
    get_filename_component(hs_name "${hs_lib}" NAME)
    target_link_options(${target} PRIVATE "LINKER:--exclude-libs,${hs_name}")
  endif()
endfunction()

set(DFTU_PC_PRIVATE_duql "-lsimdjson -lpcre2-8 ${DFTU_PC_VECTORSCAN} -ldftracer_utils_hwy")
set(DFTU_PC_PRIVATE_yaml "-ldftracer_utils_hwy")
set(DFTU_PC_PRIVATE_dataframe "-lsimdjson -ldftracer_utils_hwy_contrib -ldftracer_utils_hwy -ldftracer_utils_utf8proc_static -lzstd")
set(DFTU_PC_PRIVATE_trace "-lsimdjson -ldftracer_utils_zlib -ldeflate -lzstd")
set(DFTU_PC_PRIVATE_plugins "-lsimdjson")
set(DFTU_PC_PRIVATE_arrow "${DFTU_PC_NANOARROW} -lzstd")

# Branch padding against the Intel JCC erratum. The flag acts on the assembler,
# so a padded kernel is a second compile of the same source (string_match_jcc.cpp,
# prefilter_kernel_jcc.cpp); a dispatch file picks one copy at run time.
set(DFTU_HAS_JCC_VARIANT 0)
if(CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|AMD64|amd64)$")
  include(CheckCXXCompilerFlag)
  if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    set(DFTU_JCC_FLAG "-mbranches-within-32B-boundaries")
  elseif(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    set(DFTU_JCC_FLAG "-Wa,-mbranches-within-32B-boundaries")
  endif()
  if(DFTU_JCC_FLAG)
    check_cxx_compiler_flag("${DFTU_JCC_FLAG}" DFTU_COMPILER_HAS_JCC_FLAG)
    if(DFTU_COMPILER_HAS_JCC_FLAG)
      set(DFTU_HAS_JCC_VARIANT 1)
    endif()
  endif()
endif()

# ##############################################################################
# Libraries
# ##############################################################################

# -----------------------------------------
# Memory library sources
# -----------------------------------------

set(DFTRACER_UTILS_MEMORY_SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/memory/arena.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/memory/block.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/memory/budget.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/memory/cgroup.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/memory/debug.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/memory/heap.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/memory/heap_page.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/memory/heap_system.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/memory/manager.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/memory/pressure.cpp)

# -----------------------------------------
# Dstd library sources
# -----------------------------------------

set(DFTRACER_UTILS_DSTD_SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dstd/base64.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dstd/bits.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dstd/concurrent_queue.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dstd/error.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dstd/fatal.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dstd/fmt.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dstd/dir.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dstd/file_buffer.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dstd/temp_dir.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dstd/temp_file.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dstd/file.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dstd/fs.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dstd/os.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dstd/path.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dstd/process.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dstd/shared_string.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dstd/shutdown.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dstd/simd.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dstd/string_intern.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dstd/thread.cpp)

# -----------------------------------------
# Common library sources
# -----------------------------------------

set(DFTRACER_UTILS_COMMON_SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/common/c_api_error.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/common/column_name.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/common/logging.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/common/symbolize.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/common/format_detector.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/common/filesystem_info.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/common/input_stat.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/common/scratch.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/common/memory_budget.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/common/memory_config.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/common/spill_dir.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/common/spill_file.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/common/env.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/common/cpu_features.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/common/cpu_limits.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/common/worker_share.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/common/intern_table.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/common/timer.cpp)

# -----------------------------------------
# Coro library sources
# -----------------------------------------

set(DFTRACER_UTILS_CORO_SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/coro/coro.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/coro/executor.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/coro/hooks.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/coro/monitor.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/coro/parallel.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/coro/process_timers.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/coro/run_loop.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/coro/async_event.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/coro/combinators.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/coro/scope.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/coro/stop_token.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/coro/timer_service.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/coro/yield.cpp)

# -----------------------------------------
# Runtime library sources
# -----------------------------------------

set(DFTRACER_UTILS_RUNTIME_SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/runtime/scheduler/run_queues.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/runtime/scheduler/thread_pool_executor.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/runtime/scheduler/task_executor.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/runtime/scheduler/watchdog.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/runtime/runtime.cpp
    # Runtime C API
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/runtime/c_api.cpp
    # Async I/O
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/runtime/fs/filesystem.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/runtime/fs/fs.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/runtime/fs/inputs.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/runtime/fs/local_stat.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/runtime/fs_on_pool.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/runtime/io/io.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/runtime/io/io_awaitable.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/runtime/io/io_thread_pool.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/runtime/io/thread_pool_file_ops.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/runtime/io/thread_pool_backend.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/runtime/io/io_backend_factory.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/runtime/io/io_completion_thread.cpp
)

# Conditionally add io_uring backend sources
if(DFTRACER_UTILS_HAVE_IO_URING)
  list(APPEND DFTRACER_UTILS_RUNTIME_SOURCES
       ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/runtime/io/io_uring_backend.cpp
       ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/runtime/io/io_uring_register.cpp)
endif()

# Linux: add epoll+threadpool backend
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  list(
    APPEND
    DFTRACER_UTILS_RUNTIME_SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/runtime/io/epoll_thread_pool_backend.cpp
  )
endif()

# macOS/BSD: add kqueue+threadpool backend
if(DFTRACER_UTILS_HAVE_KQUEUE)
  list(
    APPEND
    DFTRACER_UTILS_RUNTIME_SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/runtime/io/kqueue_thread_pool_backend.cpp
  )
endif()

# -----------------------------------------
# Comm library sources
# -----------------------------------------

set(DFTRACER_UTILS_COMM_SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/comm/codec.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/comm/op.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/comm/bulk.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/comm/channel.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/comm/group.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/comm/detail/observe.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/comm/backend/loader.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/comm/backend/local.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/comm/backend/bulk_support.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/comm/backend/local_bulk.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/comm/backend/message_bulk.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/comm/backend/linear_collectives.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/comm/backend/fault_messaging.cpp)

# The MPI backend is its own library, loaded at run time by comm. The stamp
# names this configure, so a comm_mpi built by another one is refused.
string(TIMESTAMP DFTU_COMM_STAMP_TIME "%Y%m%d%H%M%S")
set(DFTU_COMM_BUILD_STAMP "${PROJECT_VERSION}-${DFTU_COMM_STAMP_TIME}"
    CACHE INTERNAL "The stamp of this configure of comm")
set(DFTRACER_UTILS_COMM_MPI_SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/comm/mpi/bootstrap.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/comm/mpi/c_api.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/comm/mpi/collectives.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/comm/mpi/context.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/comm/mpi/messaging.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/comm/mpi/mpi_backend.cpp)

# -----------------------------------------
# Utilities library sources
# -----------------------------------------

set(DFTRACER_UTILS_DOMAINS_SOURCES
    # DLIO config generation
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/workload/dlio/distributions.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/workload/dlio/mixture.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/workload/dlio/barrier_simulator.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/workload/dlio/trace_loader.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/workload/dlio/optimizer.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/workload/dlio/yaml_emit.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/workload/dlio/event_map_yaml.cpp
)

set(DFTRACER_UTILS_INDEX_SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/store/error.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/store/internal/index_decoding.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/store/internal/index_encoding.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/store/internal/statistics_codec.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/store/layout.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/store/shard_manifest.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/store/store_layout.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/gzip/checkpoint_size.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/gzip/gzip_indexer.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/gzip/checkpoint_indexer_factory.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/c_api.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/adopt.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/index.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/store/root_layout.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/file_charge.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/format_index.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/indexer.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/key.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/record_schema.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/record_schema_yaml.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/source.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/write_feed.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/tables.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/extensions/bloom_filter.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/extensions/bloom_fold.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/extensions/catalog_fold.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/extensions/chunk_dimension_stats.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/extensions/rowset_fold.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/extensions/kinds/payloads.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/extensions/extension_registry.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/extensions/kinds/time_bounds.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/extensions/scalable_bloom_filter.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/extensions/column_feeder.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/extensions/json_feeder.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/extensions/plugin_columns.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/extensions/summaries.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/extensions/summary.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/extensions/zone_bounds.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/schemas/dft/agg/agg_store.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/schemas/dft/agg/aggregation_config.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/schemas/dft/agg/aggregation_drain.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/schemas/dft/agg/aggregation_fold.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/schemas/dft/agg/aggregation_metrics.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/schemas/dft/agg/quantile_store.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/schemas/dft/agg/agg_partial.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/agg_event_fold.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/agg_query.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/schemas/dft/agg/chunk_columns.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/schemas/dft/bloom_core.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/schemas/dft/merged_statistics.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/schemas/dft/chunk_statistics.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/build/chunk_indexer.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/build/aggregation_run.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/build/batch_builder.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/build/parser_cache.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/build/file_group.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/build/new_members.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/build/table_rows.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/build/resolver.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/build/index_write_lock.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/build/resolve_and_build.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/plan/chunk_pruner.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/plan/conditions.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/plan/file_index_data.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/plan/prefilter.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/plan/prefilter_kernel.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/plan/prune.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/plan/rowsets.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/plan/view_resolver.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/cache/cache_store.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/cache/lookup_store.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/cache/mv_store.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/cache/phase_seed_store.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/cache/rollup_store.cpp
)

list(APPEND DFTRACER_UTILS_DOMAINS_SOURCES
    # DFT Statistics (trace statistics, aggregation, querying)
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/analysis/statistics/trace_statistics.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/analysis/statistics/statistics_query_utility.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/analysis/statistics/detailed_statistics.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/analysis/statistics/detail_stats_view.cpp

    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/analysis/provenance/provenance_graph.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/workload/genesis/discover.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/workload/genesis/process.cpp

    # DFT Comparator
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/analysis/comparator/comparison_aggregation.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/analysis/comparator/comparison_config.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/analysis/comparator/comparison_result.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/analysis/comparator/comparison_utility.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/analysis/comparator/tree_table_formatter.cpp

    # Replay
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/workload/replay/replay.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/workload/replay/replay_executors.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/workload/replay/replay_result.cpp
    # Server (HTTP/TCP)
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/cancel.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/cursor.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/http_connection.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/http_request.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/http_response.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/router.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/signal_handler.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/tcp_listener.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/trace_index.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/trace_api.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/viz_result_cache.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/viz/api.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/viz/prov.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/viz/calltree.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/viz/counters.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/viz/density.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/viz/events.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/viz/histogram.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/viz/misc.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/viz/proctree.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/viz/stats.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/viz/summary_build.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/http_parser.cpp
)

# Plugins (C ABI fold adapter + dlopen host + config tree builder)
set(DFTRACER_UTILS_PLUGINS_SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/abi_context.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/task_abi.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/borrow_release_pin.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/explain_abi.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/plan_abi.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/host_ops.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/build_host.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/plugin_memory.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/cursor_host.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/config.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/provider_source.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/file_format_source.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/node_adapter.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/fold_adapter.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/fold_adapter/agg.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/fold_adapter/result.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/fold_adapter/ops.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/fold_adapter/state.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/fold_adapter/task.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/fold_adapter/providers.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/fold_adapter/file_formats.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/fold_adapter/index.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/fold_adapter/nodes.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/fold_adapter/fileio.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/fold_adapter/fs.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/fold_adapter/format.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/fold_adapter/memory.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/fold_adapter/store.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/fold_adapter/ports.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/port_hub.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/phase_seed.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/state_registry.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/plugin_abi.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/global_plugins.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/plugins/host/plugins.cpp
)

set(DFTRACER_UTILS_TRACE_SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/chunk_extractor_utility.cpp
    ${DFTRACER_UTILS_INDEX_SOURCES}
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/metadata_collector_utility.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/reader/indexed_file_reader_utility.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/internal/index_root.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/internal/utils.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/event.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/trace_config.cpp

    # Views (filtered lenses over trace files)
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/view_definition.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/view_scanner_utility.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/view_planner_utility.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/view.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/live_view.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/view_source.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/view_plan_ops.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/view_duql.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/view_duql_analyze.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/view_duql_group.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/view_duql_lookup.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/view_duql_reshape.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/view_duql_terms.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/view_duql_window.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/view_duql_sides.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/view_duql_sources.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/view_aggregate.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/view_agg_engine.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/view_agg_partials.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/index_rule_fold.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/view_system_collect.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/view_scan.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/native_row_fold.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/stream_row_fold.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/containment_fold.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/fold.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/pipeline.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/batch_bridge.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/view_counter_format.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/view_executor.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/sharded_view.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/result_join.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/c_api.cpp

    # Reader
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/reader/trace_reader.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/reader/internal/member_decode_cache.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/reader/internal/gzip_reader.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/reader/internal/reader_factory.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/reader/error.cpp

    # Writer
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/writer/trace_writer.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/writer/output_writer.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/writer/sink_plan.cpp

    # Table codec
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/table/table_header.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/table/table_decode.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/table/table_reader.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/table/table_source.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/table/table_writer.cpp)

set(DFTRACER_UTILS_ARROW_SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/arrow/arrow.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/arrow/arrow_bridge.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/arrow/index_metadata.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/arrow/ipc_reader.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/arrow/ipc_writer.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/arrow/schema_reconcile.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/arrow/schema_reconcile.h
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/arrow/stream.cpp)

# Determine which dependencies to require based on what was found vs built with
# CPM
set(PKG_CONFIG_REQUIRES "")
set(PKG_CONFIG_LIBS_PRIVATE "")

# Add Threads (always required)
set(PKG_CONFIG_LIBS_PRIVATE "${PKG_CONFIG_LIBS_PRIVATE} -lpthread")

# The static utilities library needs the zlib-ng archive it was built with.
set(PKG_CONFIG_LIBS_PRIVATE "${PKG_CONFIG_LIBS_PRIVATE} -ldftracer_utils_zlib")

# Add other dependencies built with CPM
set(PKG_CONFIG_LIBS_PRIVATE "${PKG_CONFIG_LIBS_PRIVATE} -lsimdjson")

# +++++++++++++++++++++++++++++++++++++++++
# Runtime Library
# +++++++++++++++++++++++++++++++++++++++++

# Collect all dependency libraries
if(DFTRACER_UTILS_BUILD_SHARED OR DFTRACER_UTILS_BUILD_STATIC)
  # noop
endif()

# Compile options for coverage
set(COVERAGE_COMPILE_OPTIONS "")
set(COVERAGE_LINK_OPTIONS "")
if(DFTRACER_UTILS_COVERAGE AND CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
  set(COVERAGE_COMPILE_OPTIONS --coverage -fprofile-arcs -ftest-coverage)
  set(COVERAGE_LINK_OPTIONS --coverage)
endif()

# +++++++++++++++++++++++++++++++++++++++++
# Configure Precompiled Headers
# +++++++++++++++++++++++++++++++++++++++++

# Set global PCH configuration (used by use_precompiled_header function)
if(DFTRACER_UTILS_ENABLE_PCH)
  set(DFTRACER_UTILS_PCH_MIN_COUNT 2)
endif()

# Dependencies are linked to each variant and, for their usage requirements, to
# the object target, which follows the shared variant when it is built.
set(DFTU_LINK_TYPE_shared SHARED)
set(DFTU_LINK_TYPE_static STATIC)
if(DFTRACER_UTILS_BUILD_SHARED)
  set(DFTU_LINK_TYPE_objects SHARED)
else()
  set(DFTU_LINK_TYPE_objects STATIC)
endif()

create_library(
  NAME
  dftracer_utils_memory
  NAMESPACE
  dftracer_utils_memory
  SOURCES
  ${DFTRACER_UTILS_MEMORY_SOURCES}
  VERSION
  ${PROJECT_VERSION}
  DESCRIPTION
  "DFTracer utils memory library (allocator)"
  URL
  "https://github.com/llnl-asr/dftracer-utils"
  BUILD_SHARED
  ${DFTRACER_UTILS_BUILD_SHARED}
  BUILD_STATIC
  ${DFTRACER_UTILS_BUILD_STATIC}
  PUBLIC_LINK_LIBRARIES
  Threads::Threads ${CMAKE_DL_LIBS}
  PUBLIC_INCLUDE_DIRS
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  PRIVATE_COMPILE_OPTIONS
  ${COVERAGE_COMPILE_OPTIONS}
  PKG_CONFIG_LIBS_PRIVATE
  "${DFTU_PC_PRIVATE_memory}"
  FIND_DEPENDENCIES
  Threads)

foreach(variant objects shared static)
  dftu_variant_target(VARIANT_TARGET dftracer_utils_memory ${variant})
  if(TARGET ${VARIANT_TARGET})
    if(variant STREQUAL "objects")
      target_set_warnings(dftracer_utils_memory_objects)
      target_compile_options(dftracer_utils_memory_objects
                             PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>)
      if(DFTRACER_UTILS_MEMORY_BACKEND STREQUAL "system")
        target_compile_definitions(dftracer_utils_memory_objects
                                   PRIVATE DFTRACER_UTILS_MEMORY_BACKEND_SYSTEM)
      endif()
      target_compile_definitions(
        dftracer_utils_memory_objects
        PRIVATE
          $<$<OR:$<BOOL:${DFTRACER_UTILS_DEBUG}>,$<CONFIG:Debug>>:DFTRACER_UTILS_MEMORY_CHECKS>
      )
    elseif(COVERAGE_LINK_OPTIONS)
      target_link_libraries(${VARIANT_TARGET}
                            PRIVATE ${COVERAGE_LINK_OPTIONS})
    endif()
  endif()
endforeach()

# The global operator new and delete of an executable. Only executables link
# it: inside a shared library it would interpose for the whole host process.
# Sanitizers bring their own allocator, so they keep the system one.
if(NOT DFTRACER_UTILS_ENABLE_ASAN AND NOT DFTRACER_UTILS_ENABLE_TSAN)
  add_library(dftracer_utils_global_new OBJECT
              ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/memory/global_new.cpp)
  target_include_directories(
    dftracer_utils_global_new PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include
                                      ${CMAKE_CURRENT_SOURCE_DIR})
  target_set_warnings(dftracer_utils_global_new)
  target_compile_options(dftracer_utils_global_new
                         PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>)
endif()

create_library(
  NAME
  dftracer_utils_dstd
  NAMESPACE
  dftracer_utils_dstd
  SOURCES
  ${DFTRACER_UTILS_DSTD_SOURCES}
  VERSION
  ${PROJECT_VERSION}
  DESCRIPTION
  "DFTracer utils dstd library (standard-library extensions)"
  URL
  "https://github.com/llnl-asr/dftracer-utils"
  BUILD_SHARED
  ${DFTRACER_UTILS_BUILD_SHARED}
  BUILD_STATIC
  ${DFTRACER_UTILS_BUILD_STATIC}
  SHARED_LINK_LIBRARIES
  dftracer_utils_memory::shared
  STATIC_LINK_LIBRARIES
  dftracer_utils_memory::static
  PUBLIC_INCLUDE_DIRS
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  PRIVATE_COMPILE_OPTIONS
  ${COVERAGE_COMPILE_OPTIONS}
  PKG_CONFIG_REQUIRES
  "dftracer_utils_memory"
  FIND_DEPENDENCIES
  dftracer_utils_memory)

foreach(variant objects shared static)
  dftu_variant_target(VARIANT_TARGET dftracer_utils_dstd ${variant})
  if(TARGET ${VARIANT_TARGET})
    if(variant STREQUAL "objects")
      target_set_warnings(dftracer_utils_dstd_objects)
      target_compile_options(dftracer_utils_dstd_objects
                             PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>)
    elseif(COVERAGE_LINK_OPTIONS)
      target_link_libraries(${VARIANT_TARGET}
                            PRIVATE ${COVERAGE_LINK_OPTIONS})
    endif()
  endif()
endforeach()

create_library(
  NAME
  dftracer_utils_common
  NAMESPACE
  dftracer_utils_common
  SOURCES
  ${DFTRACER_UTILS_COMMON_SOURCES}
  VERSION
  ${PROJECT_VERSION}
  DESCRIPTION
  "DFTracer utils common library (logging, env, filesystem, memory budget, spill)"
  URL
  "https://github.com/llnl-asr/dftracer-utils"
  BUILD_SHARED
  ${DFTRACER_UTILS_BUILD_SHARED}
  BUILD_STATIC
  ${DFTRACER_UTILS_BUILD_STATIC}
  SHARED_LINK_LIBRARIES
  dftracer_utils_memory::shared
  dftracer_utils_dstd::shared
  STATIC_LINK_LIBRARIES
  dftracer_utils_memory::static
  dftracer_utils_dstd::static
  PUBLIC_LINK_LIBRARIES
  Threads::Threads
  PUBLIC_INCLUDE_DIRS
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
  $<BUILD_INTERFACE:${CMAKE_BINARY_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  PRIVATE_COMPILE_OPTIONS
  ${COVERAGE_COMPILE_OPTIONS}
  PKG_CONFIG_REQUIRES
  "dftracer_utils_memory dftracer_utils_dstd"
  PKG_CONFIG_LIBS_PRIVATE
  "${DFTU_PC_PRIVATE_common}"
  FIND_DEPENDENCIES
  dftracer_utils_memory
  dftracer_utils_dstd)

foreach(variant objects shared static)
  dftu_variant_target(VARIANT_TARGET dftracer_utils_common ${variant})
  if(TARGET ${VARIANT_TARGET})
    # symbolize.cpp calls dladdr(), which lives in libdl on older glibc.
    target_link_libraries(${VARIANT_TARGET}
                          PUBLIC ${CMAKE_DL_LIBS})


    if(DFTRACER_UTILS_HAVE_LUSTREAPI)
      target_link_libraries(${VARIANT_TARGET}
                            PRIVATE ${LUSTREAPI_LIBRARY})
    endif()

    if(variant STREQUAL "objects")
      target_set_warnings(dftracer_utils_common_objects)
      target_compile_options(dftracer_utils_common_objects
                             PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>)
    elseif(COVERAGE_LINK_OPTIONS)
      target_link_libraries(${VARIANT_TARGET}
                            PRIVATE ${COVERAGE_LINK_OPTIONS})
    endif()
  endif()
endforeach()

create_library(
  NAME
  dftracer_utils_coro
  NAMESPACE
  dftracer_utils_coro
  SOURCES
  ${DFTRACER_UTILS_CORO_SOURCES}
  VERSION
  ${PROJECT_VERSION}
  DESCRIPTION
  "DFTracer utils coro library (coroutine tasks, awaitables, executors)"
  URL
  "https://github.com/llnl-asr/dftracer-utils"
  BUILD_SHARED
  ${DFTRACER_UTILS_BUILD_SHARED}
  BUILD_STATIC
  ${DFTRACER_UTILS_BUILD_STATIC}
  SHARED_LINK_LIBRARIES
  dftracer_utils_memory::shared
  dftracer_utils_dstd::shared
  dftracer_utils_common::shared
  STATIC_LINK_LIBRARIES
  dftracer_utils_memory::static
  dftracer_utils_dstd::static
  dftracer_utils_common::static
  PUBLIC_LINK_LIBRARIES
  Threads::Threads
  PUBLIC_INCLUDE_DIRS
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
  $<BUILD_INTERFACE:${CMAKE_BINARY_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  PRIVATE_COMPILE_OPTIONS
  ${COVERAGE_COMPILE_OPTIONS}
  PKG_CONFIG_REQUIRES
  "dftracer_utils_memory dftracer_utils_dstd dftracer_utils_common"
  PKG_CONFIG_LIBS_PRIVATE
  "-lpthread"
  FIND_DEPENDENCIES
  dftracer_utils_memory
  dftracer_utils_dstd
  dftracer_utils_common)

foreach(variant objects shared static)
  dftu_variant_target(VARIANT_TARGET dftracer_utils_coro ${variant})
  if(TARGET ${VARIANT_TARGET})
    # monitor.cpp calls dladdr() for symbolization. On older glibc (e.g.
    # manylinux aarch64) dladdr lives in libdl; CMAKE_DL_LIBS is empty where the
    # symbol is already in libc or libSystem.
    target_link_libraries(${VARIANT_TARGET} PUBLIC ${CMAKE_DL_LIBS})

    if(variant STREQUAL "objects")
      target_set_warnings(dftracer_utils_coro_objects)
      target_compile_options(dftracer_utils_coro_objects
                             PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>)
    elseif(COVERAGE_LINK_OPTIONS)
      target_link_libraries(${VARIANT_TARGET}
                            PRIVATE ${COVERAGE_LINK_OPTIONS})
    endif()
  endif()
endforeach()

create_library(
  NAME
  dftracer_utils_runtime
  NAMESPACE
  dftracer_utils_runtime
  SOURCES
  ${DFTRACER_UTILS_RUNTIME_SOURCES}
  VERSION
  ${PROJECT_VERSION}
  DESCRIPTION
    "DFTracer utils runtime library (reader, pipeline)"
  URL
  "https://github.com/llnl-asr/dftracer-utils"
  BUILD_SHARED
  ${DFTRACER_UTILS_BUILD_SHARED}
  BUILD_STATIC
  ${DFTRACER_UTILS_BUILD_STATIC}
  SHARED_LINK_LIBRARIES
  dftracer_utils_memory::shared
  dftracer_utils_dstd::shared
  dftracer_utils_common::shared
  dftracer_utils_coro::shared
  STATIC_LINK_LIBRARIES
  dftracer_utils_memory::static
  dftracer_utils_dstd::static
  dftracer_utils_common::static
  dftracer_utils_coro::static
  PUBLIC_LINK_LIBRARIES
  Threads::Threads
  PUBLIC_INCLUDE_DIRS
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
  $<BUILD_INTERFACE:${CMAKE_BINARY_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  PRIVATE_COMPILE_OPTIONS
  ${COVERAGE_COMPILE_OPTIONS}
  PKG_CONFIG_REQUIRES
  "dftracer_utils_memory dftracer_utils_dstd dftracer_utils_common dftracer_utils_coro ${PKG_CONFIG_REQUIRES}"
  PKG_CONFIG_LIBS_PRIVATE
  "${PKG_CONFIG_LIBS_PRIVATE}"
  FIND_DEPENDENCIES
  dftracer_utils_memory
  dftracer_utils_dstd
  dftracer_utils_common
  dftracer_utils_coro)

# Post-process runtime library targets to add dependency linking and warnings
foreach(variant objects shared static)
  dftu_variant_target(VARIANT_TARGET dftracer_utils_runtime ${variant})
  set(VARIANT_UPPER ${DFTU_LINK_TYPE_${variant}})
  if(TARGET ${VARIANT_TARGET})
    target_link_libraries(${VARIANT_TARGET}
                          PUBLIC ${CMAKE_DL_LIBS})

    if(variant STREQUAL "objects")
      target_set_warnings(dftracer_utils_runtime_objects)
      target_compile_options(dftracer_utils_runtime_objects
                             PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>)

      # io_uring compile definition
      if(DFTRACER_UTILS_HAVE_IO_URING)
        target_compile_definitions(dftracer_utils_runtime_objects
                                   PRIVATE DFTRACER_UTILS_HAVE_IO_URING)
      endif()
    elseif(COVERAGE_LINK_OPTIONS)
      target_link_libraries(${VARIANT_TARGET}
                            PRIVATE ${COVERAGE_LINK_OPTIONS})
    endif()
  endif()
endforeach()

use_precompiled_header(dftracer_utils_runtime_objects)

# +++++++++++++++++++++++++++++++++++++++++
# Comm Library (MPI and other transports)
# +++++++++++++++++++++++++++++++++++++++++

# MPI is not in comm: the library comm_mpi below links it and comm loads that
# library at run time.
set(DFTRACER_UTILS_COMM_FIND_DEPENDENCIES
    dftracer_utils_memory
    dftracer_utils_dstd
    dftracer_utils_common
    dftracer_utils_coro
    dftracer_utils_runtime)

create_library(
  NAME
  dftracer_utils_comm
  NAMESPACE
  dftracer_utils_comm
  SOURCES
  ${DFTRACER_UTILS_COMM_SOURCES}
  VERSION
  ${PROJECT_VERSION}
  DESCRIPTION
  "DFTracer utils comm library (communicator, groups and collectives)"
  URL
  "https://github.com/llnl-asr/dftracer-utils"
  BUILD_SHARED
  ${DFTRACER_UTILS_BUILD_SHARED}
  BUILD_STATIC
  ${DFTRACER_UTILS_BUILD_STATIC}
  SHARED_LINK_LIBRARIES
  dftracer_utils_memory::shared
  dftracer_utils_dstd::shared
  dftracer_utils_common::shared
  dftracer_utils_coro::shared
  dftracer_utils_runtime::shared
  STATIC_LINK_LIBRARIES
  dftracer_utils_memory::static
  dftracer_utils_dstd::static
  dftracer_utils_common::static
  dftracer_utils_coro::static
  dftracer_utils_runtime::static
  PUBLIC_INCLUDE_DIRS
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
  $<BUILD_INTERFACE:${CMAKE_BINARY_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  PRIVATE_COMPILE_OPTIONS
  ${COVERAGE_COMPILE_OPTIONS}
  PKG_CONFIG_REQUIRES
  "dftracer_utils_memory dftracer_utils_dstd dftracer_utils_common dftracer_utils_coro dftracer_utils_runtime"
  PKG_CONFIG_LIBS_PRIVATE
  "${DFTU_PC_PRIVATE_comm}"
  FIND_DEPENDENCIES
  ${DFTRACER_UTILS_COMM_FIND_DEPENDENCIES})

foreach(variant objects shared static)
  dftu_variant_target(VARIANT_TARGET dftracer_utils_comm ${variant})
  set(VARIANT_UPPER ${DFTU_LINK_TYPE_${variant}})
  if(TARGET ${VARIANT_TARGET})
    target_compile_definitions(
      ${VARIANT_TARGET}
      PRIVATE DFTRACER_UTILS_COMM_BUILD_STAMP="${DFTU_COMM_BUILD_STAMP}")
    if(variant STREQUAL "objects")
      target_set_warnings(dftracer_utils_comm_objects)
      target_compile_options(dftracer_utils_comm_objects
                             PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>)
    elseif(COVERAGE_LINK_OPTIONS)
      target_link_libraries(${VARIANT_TARGET}
                            PRIVATE ${COVERAGE_LINK_OPTIONS})
    endif()
  endif()
endforeach()

# +++++++++++++++++++++++++++++++++++++++++
# Comm MPI Library (the MPI backend of comm, built only with MPI ON)
# +++++++++++++++++++++++++++++++++++++++++

if(DFTRACER_UTILS_ENABLE_MPI)
  create_library(
    NAME
    dftracer_utils_comm_mpi
    NAMESPACE
    dftracer_utils_comm_mpi
    SOURCES
    ${DFTRACER_UTILS_COMM_MPI_SOURCES}
    VERSION
    ${PROJECT_VERSION}
    DESCRIPTION
    "DFTracer utils MPI backend of comm"
    URL
    "https://github.com/llnl-asr/dftracer-utils"
    BUILD_SHARED
    ${DFTRACER_UTILS_BUILD_SHARED}
    BUILD_STATIC
    ${DFTRACER_UTILS_BUILD_STATIC}
    SHARED_LINK_LIBRARIES
    dftracer_utils_comm::shared
    STATIC_LINK_LIBRARIES
    dftracer_utils_comm::static
    PUBLIC_INCLUDE_DIRS
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
    $<BUILD_INTERFACE:${CMAKE_BINARY_DIR}/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
    PRIVATE_COMPILE_OPTIONS
    ${COVERAGE_COMPILE_OPTIONS}
    PKG_CONFIG_REQUIRES
    "dftracer_utils_comm"
    FIND_DEPENDENCIES
    dftracer_utils_comm
    MPI)

  foreach(variant objects shared static)
    dftu_variant_target(VARIANT_TARGET dftracer_utils_comm_mpi ${variant})
    if(TARGET ${VARIANT_TARGET})
      # MPI is linked here and nowhere else.
      target_link_libraries(${VARIANT_TARGET} PUBLIC MPI::MPI_CXX)
      target_compile_definitions(
        ${VARIANT_TARGET}
        PRIVATE DFTRACER_UTILS_COMM_BUILD_STAMP="${DFTU_COMM_BUILD_STAMP}")
      if(variant STREQUAL "objects")
        target_set_warnings(dftracer_utils_comm_mpi_objects)
        target_compile_options(
          dftracer_utils_comm_mpi_objects
          PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>)
      elseif(COVERAGE_LINK_OPTIONS)
        target_link_libraries(${VARIANT_TARGET}
                              PRIVATE ${COVERAGE_LINK_OPTIONS})
      endif()
    endif()
  endforeach()
endif()

# +++++++++++++++++++++++++++++++++++++++++
# Store Library (key-value store engine: data files, writer, snapshot)
# +++++++++++++++++++++++++++++++++++++++++

set(DFTRACER_UTILS_STORE_SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/store/c_api.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/store/committer.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/store/crc.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/store/data_file.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/store/extent_codec.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/store/extent_size.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/store/fold.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/store/io_fault.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/store/open_extent.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/store/page_cache.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/store/record.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/store/scope_directory.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/store/scope_filter.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/store/segment.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/store/snapshot.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/store/store.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/store/store_id.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/store/writer.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/store/writer_extents.cpp)

create_library(
  NAME
  dftracer_utils_store
  NAMESPACE
  dftracer_utils_store
  SOURCES
  ${DFTRACER_UTILS_STORE_SOURCES}
  VERSION
  ${PROJECT_VERSION}
  DESCRIPTION
  "DFTracer utils store library (key-value store engine)"
  URL
  "https://github.com/llnl-asr/dftracer-utils"
  BUILD_SHARED
  ${DFTRACER_UTILS_BUILD_SHARED}
  BUILD_STATIC
  ${DFTRACER_UTILS_BUILD_STATIC}
  SHARED_LINK_LIBRARIES
  dftracer_utils_memory::shared
  dftracer_utils_dstd::shared
  dftracer_utils_common::shared
  dftracer_utils_runtime::shared
  STATIC_LINK_LIBRARIES
  dftracer_utils_memory::static
  dftracer_utils_dstd::static
  dftracer_utils_common::static
  dftracer_utils_runtime::static
  PUBLIC_INCLUDE_DIRS
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
  $<BUILD_INTERFACE:${CMAKE_BINARY_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  PRIVATE_COMPILE_OPTIONS
  ${COVERAGE_COMPILE_OPTIONS}
  PKG_CONFIG_REQUIRES
  "dftracer_utils_runtime"
  PKG_CONFIG_LIBS_PRIVATE
  "${DFTU_PC_PRIVATE_store}"
  FIND_DEPENDENCIES
  dftracer_utils_runtime
  STATIC_BUNDLED_PACKAGES
  libdeflate
  zstd)

foreach(variant objects shared static)
  dftu_variant_target(VARIANT_TARGET dftracer_utils_store ${variant})
  set(VARIANT_UPPER ${DFTU_LINK_TYPE_${variant}})
  if(TARGET ${VARIANT_TARGET})
    # The crc of every page, record and block (crc.cpp).
    link_libdeflate(${VARIANT_TARGET})
    link_zstd(${VARIANT_TARGET})
    if(variant STREQUAL "objects")
      target_set_warnings(dftracer_utils_store_objects)
      target_compile_options(dftracer_utils_store_objects
                             PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>)
    elseif(COVERAGE_LINK_OPTIONS)
      target_link_libraries(${VARIANT_TARGET}
                            PRIVATE ${COVERAGE_LINK_OPTIONS})
    endif()
  endif()
endforeach()

use_precompiled_header(dftracer_utils_store_objects MIN_COUNT 1)

# +++++++++++++++++++++++++++++++++++++++++
# Vec Library (native vectorized columnar engine)
# +++++++++++++++++++++++++++++++++++++++++

set(DFTRACER_UTILS_VEC_SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/c_api.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/borrow_release_pin.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/c_api_enum_lockstep.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/op_registry.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/udf.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/udaf.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/udaf_states.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/agg.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/agg/state.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/agg/udaf.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/agg/finalize.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/agg/seed.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/agg/serialize.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/agg/spill.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/agg/group.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/agg_expr.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/expr.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/lazyframe.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/lazy/spill_sort.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/exec/parts.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/exec/run.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/ops/group_by.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/ops/group_by_spill.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/lazy/group_spill.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/lazy/group_dynamic.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/lazy/first_rows_spill.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/lazy/window_large.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/lazy/window_stream.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/lazy/compare_agg.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/lazy/asof_join.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/lazy/pivot.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/lazy/native_transform.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/lazy/column_op_types.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/lazy/column_scan.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/lazy/sink.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/group_transform.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/column_op.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/spill.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/parallel.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/parallel_runtime.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/batch_ops.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/nested_view.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/types.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/c_api_tz.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/tz/database.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/tz/footer.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/tz/tzif.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/tz/zone.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/validate.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/frame_buffers.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/decimal_text.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/frame_native.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/grace_join.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/join.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/sketch.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/log2_histogram.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/timestamp_histogram.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/sketch_keys.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/arithmetic.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/arithmetic_extra.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/temporal.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/cast.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/cast_simd.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/prims.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/sort.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/stats.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/stats_simd.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/moments.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/field_stat.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/elementwise.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/predicate.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/select.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/value_ids.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/comparison.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/dictionary.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/filter.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/view_builder.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/filter_simd.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/compare_simd.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/reduce_simd.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/group_by.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/logical.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/reduce.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/string_ops.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/string_match.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/string_match_dispatch.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/string_simd.cpp
)

# Highway per-target dispatch functions (N_SSE2 etc.) live in the named
# HWY_NAMESPACE for HWY_EXPORT and are referenced only within their own TU, so
# they legitimately have no forward declaration.
set_source_files_properties(
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/arithmetic.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/cast_simd.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/compare_simd.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/elementwise.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/field_stat.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/filter_simd.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/logical.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/moments.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/predicate.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/prims.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/reduce_simd.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/sketch_keys.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/stats_simd.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/string_simd.cpp
    PROPERTIES COMPILE_OPTIONS -Wno-missing-declarations)

# The columnar engine (DFTRACER_UTILS_VEC_SOURCES) is built as part of the
# single dftracer_utils_dataframe target below, not its own library.

# +++++++++++++++++++++++++++++++++++++++++
# JSON Library (leaf: simdjson-backed value + parser)
# +++++++++++++++++++++++++++++++++++++++++

set(DFTRACER_UTILS_JSON_SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/json/canonical.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/json/dom_form.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/json/dom_value.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/json/json_value.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/json/line.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/json/parser.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/json/value.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/json/writer.cpp)

create_library(
  NAME
  dftracer_utils_json
  NAMESPACE
  dftracer_utils_json
  SOURCES
  ${DFTRACER_UTILS_JSON_SOURCES}
  VERSION
  ${PROJECT_VERSION}
  DESCRIPTION
  "DFTracer utils json library (simdjson-backed JSON value + parser)"
  URL
  "https://github.com/llnl-asr/dftracer-utils"
  BUILD_SHARED
  ${DFTRACER_UTILS_BUILD_SHARED}
  BUILD_STATIC
  ${DFTRACER_UTILS_BUILD_STATIC}
  SHARED_LINK_LIBRARIES
  dftracer_utils_common::shared
  STATIC_LINK_LIBRARIES
  dftracer_utils_common::static
  PUBLIC_INCLUDE_DIRS
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
  $<BUILD_INTERFACE:${CMAKE_BINARY_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  PRIVATE_COMPILE_OPTIONS
  ${COVERAGE_COMPILE_OPTIONS}
  PKG_CONFIG_REQUIRES
  "dftracer_utils_common"
  PKG_CONFIG_LIBS_PRIVATE
  "${DFTU_PC_PRIVATE_json}"
  FIND_DEPENDENCIES
  dftracer_utils_common
  BUNDLED_PACKAGES
  simdjson)

foreach(variant objects shared static)
  dftu_variant_target(VARIANT_TARGET dftracer_utils_json ${variant})
  set(VARIANT_UPPER ${DFTU_LINK_TYPE_${variant}})
  if(TARGET ${VARIANT_TARGET})
    link_simdjson(${VARIANT_TARGET} ${VARIANT_UPPER})
    if(variant STREQUAL "objects")
      target_set_warnings(dftracer_utils_json_objects)
      target_compile_options(dftracer_utils_json_objects
                             PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>)
    elseif(COVERAGE_LINK_OPTIONS)
      target_link_libraries(${VARIANT_TARGET}
                            PRIVATE ${COVERAGE_LINK_OPTIONS})
    endif()
  endif()
endforeach()

use_precompiled_header(dftracer_utils_json_objects MIN_COUNT 1)

# +++++++++++++++++++++++++++++++++++++++++
# YAML Library (reader and block-style writer)
# +++++++++++++++++++++++++++++++++++++++++

set(DFTRACER_UTILS_YAML_SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/yaml/document.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/yaml/escape.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/yaml/flow_parser.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/yaml/line_index.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/yaml/line_index_simd.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/yaml/line_scalar.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/yaml/line_value.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/yaml/records.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/yaml/writer.cpp)

# Highway per-target dispatch functions are referenced only within their TU.
set_source_files_properties(
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/yaml/line_index_simd.cpp
    PROPERTIES COMPILE_OPTIONS -Wno-missing-declarations)

create_library(
  NAME
  dftracer_utils_yaml
  NAMESPACE
  dftracer_utils_yaml
  SOURCES
  ${DFTRACER_UTILS_YAML_SOURCES}
  VERSION
  ${PROJECT_VERSION}
  DESCRIPTION
  "DFTracer utils yaml library (reader and block-style writer)"
  URL
  "https://github.com/llnl-asr/dftracer-utils"
  BUILD_SHARED
  ${DFTRACER_UTILS_BUILD_SHARED}
  BUILD_STATIC
  ${DFTRACER_UTILS_BUILD_STATIC}
  SHARED_LINK_LIBRARIES
  dftracer_utils_memory::shared
  dftracer_utils_dstd::shared
  dftracer_utils_common::shared
  STATIC_LINK_LIBRARIES
  dftracer_utils_memory::static
  dftracer_utils_dstd::static
  dftracer_utils_common::static
  PUBLIC_INCLUDE_DIRS
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
  $<BUILD_INTERFACE:${CMAKE_BINARY_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  PRIVATE_COMPILE_OPTIONS
  ${COVERAGE_COMPILE_OPTIONS}
  PKG_CONFIG_REQUIRES
  "dftracer_utils_common"
  PKG_CONFIG_LIBS_PRIVATE
  "${DFTU_PC_PRIVATE_yaml}"
  FIND_DEPENDENCIES
  dftracer_utils_common
  STATIC_BUNDLED_PACKAGES
  dftracer_utils_deps)

foreach(variant objects shared static)
  dftu_variant_target(VARIANT_TARGET dftracer_utils_yaml ${variant})
  if(TARGET ${VARIANT_TARGET})
    if(NOT DFTRACER_UTILS_SINGLE_LIBRARY OR variant STREQUAL "objects")
      target_link_libraries(${VARIANT_TARGET} PRIVATE hwy)
    endif()
    if(variant STREQUAL "objects")
      target_set_warnings(dftracer_utils_yaml_objects)
      target_compile_options(dftracer_utils_yaml_objects
                             PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>)
    elseif(COVERAGE_LINK_OPTIONS)
      target_link_libraries(${VARIANT_TARGET}
                            PRIVATE ${COVERAGE_LINK_OPTIONS})
    endif()
  endif()
endforeach()

use_precompiled_header(dftracer_utils_yaml_objects MIN_COUNT 1)

# +++++++++++++++++++++++++++++++++++++++++
# IO Library (file I/O, gzip, hashing, text)
# +++++++++++++++++++++++++++++++++++++++++

set(DFTRACER_UTILS_FILEIO_SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/fileio/file_helpers.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/fileio/chunk_writer.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/fileio/compress/gzip_stream_inflater.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/fileio/compress/libdeflate_gzip.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/fileio/gzip_line_writer.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/fileio/parallel/layout.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/fileio/parallel/merge.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/fileio/parallel/output_file.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/fileio/parallel/padded_striped_writer.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/fileio/parallel/sharded_writer.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/fileio/parallel/striped_writer.cpp)

create_library(
  NAME
  dftracer_utils_fileio
  NAMESPACE
  dftracer_utils_fileio
  SOURCES
  ${DFTRACER_UTILS_FILEIO_SOURCES}
  VERSION
  ${PROJECT_VERSION}
  DESCRIPTION
  "DFTracer utils fileio library (gzip, line streams, file writers, hashing)"
  URL
  "https://github.com/llnl-asr/dftracer-utils"
  BUILD_SHARED
  ${DFTRACER_UTILS_BUILD_SHARED}
  BUILD_STATIC
  ${DFTRACER_UTILS_BUILD_STATIC}
  SHARED_LINK_LIBRARIES
  dftracer_utils_memory::shared
  dftracer_utils_dstd::shared
  dftracer_utils_common::shared
  dftracer_utils_coro::shared
  dftracer_utils_runtime::shared
  dftracer_utils_json::shared
  STATIC_LINK_LIBRARIES
  dftracer_utils_memory::static
  dftracer_utils_dstd::static
  dftracer_utils_common::static
  dftracer_utils_coro::static
  dftracer_utils_runtime::static
  dftracer_utils_json::static
  PUBLIC_INCLUDE_DIRS
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
  $<BUILD_INTERFACE:${CMAKE_BINARY_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  PRIVATE_COMPILE_OPTIONS
  ${COVERAGE_COMPILE_OPTIONS}
  PKG_CONFIG_REQUIRES
  "dftracer_utils_runtime dftracer_utils_json"
  PKG_CONFIG_LIBS_PRIVATE
  "${DFTU_PC_PRIVATE_fileio}"
  FIND_DEPENDENCIES
  dftracer_utils_runtime
  dftracer_utils_json
  STATIC_BUNDLED_PACKAGES
  dftracer_utils_zlib
  libdeflate)

foreach(variant objects shared static)
  dftu_variant_target(VARIANT_TARGET dftracer_utils_fileio ${variant})
  set(VARIANT_UPPER ${DFTU_LINK_TYPE_${variant}})
  if(TARGET ${VARIANT_TARGET})
    # The one library gets zlib-ng and libdeflate from domains, and a second
    # entry for either makes the linker warn about a duplicate.
    if(NOT DFTRACER_UTILS_SINGLE_LIBRARY OR variant STREQUAL "objects")
      link_zlib(${VARIANT_TARGET})
      link_libdeflate(${VARIANT_TARGET})
    endif()
    if(variant STREQUAL "objects")
      target_set_warnings(dftracer_utils_fileio_objects)
      target_compile_options(dftracer_utils_fileio_objects
                             PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>)
    elseif(COVERAGE_LINK_OPTIONS)
      target_link_libraries(${VARIANT_TARGET}
                            PRIVATE ${COVERAGE_LINK_OPTIONS})
    endif()
  endif()
endforeach()

use_precompiled_header(dftracer_utils_fileio_objects)

# +++++++++++++++++++++++++++++++++++++++++
# Query Library (predicate IR + string codec + evaluator)
# +++++++++++++++++++++++++++++++++++++++++

set(DFTRACER_UTILS_DUQL_SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/duql/ast.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/duql/builder.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/duql/parser.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/duql/syntax/lexer.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/duql/lower.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/duql/lookup_key.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/duql/decorrelate.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/duql/macros.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/duql/wildcard.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/duql/syntax/parser.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/duql/syntax/printer.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/duql/evaluator.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/duql/query.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/duql/path_join.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/duql/subsumption.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/duql/substr_simd.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/duql/pattern.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/duql/c_api.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/duql/literal_set.cpp)

# Highway per-target dispatch functions are referenced only within their TU.
set_source_files_properties(
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/duql/substr_simd.cpp
    PROPERTIES COMPILE_OPTIONS -Wno-missing-declarations)

create_library(
  NAME
    dftracer_utils_duql
  NAMESPACE
    dftracer_utils_duql
  SOURCES
    ${DFTRACER_UTILS_DUQL_SOURCES}
  VERSION
  ${PROJECT_VERSION}
  DESCRIPTION
    "DFTracer utils duql library (predicate IR, string parser, evaluator)"
  URL
  "https://github.com/llnl-asr/dftracer-utils"
  BUILD_SHARED
  ${DFTRACER_UTILS_BUILD_SHARED}
  BUILD_STATIC
  ${DFTRACER_UTILS_BUILD_STATIC}
  SHARED_LINK_LIBRARIES
  dftracer_utils_common::shared
  dftracer_utils_json::shared
  STATIC_LINK_LIBRARIES
  dftracer_utils_common::static
  dftracer_utils_json::static
  PUBLIC_INCLUDE_DIRS
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
  $<BUILD_INTERFACE:${CMAKE_BINARY_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  PRIVATE_COMPILE_OPTIONS
  ${COVERAGE_COMPILE_OPTIONS}
  PKG_CONFIG_REQUIRES
  "dftracer_utils_common dftracer_utils_json"
  PKG_CONFIG_LIBS_PRIVATE
  "${DFTU_PC_PRIVATE_duql}"
  FIND_DEPENDENCIES
  dftracer_utils_common
  dftracer_utils_json
  BUNDLED_PACKAGES
  simdjson
  STATIC_BUNDLED_PACKAGES
  pcre2
  dftracer_utils_deps
  ${DFTU_VECTORSCAN_PACKAGES})

foreach(variant objects shared static)
  dftu_variant_target(VARIANT_TARGET dftracer_utils_duql ${variant})
  set(VARIANT_UPPER ${DFTU_LINK_TYPE_${variant}})
  if(TARGET ${VARIANT_TARGET})
    target_link_libraries(${VARIANT_TARGET} PRIVATE pcre2-8-static)
    # The one library gets hwy from dataframe and vectorscan from domains, and
    # a second entry for either makes the linker warn about a duplicate.
    if(NOT DFTRACER_UTILS_SINGLE_LIBRARY OR variant STREQUAL "objects")
      target_link_libraries(${VARIANT_TARGET} PRIVATE hwy)
      if(DFTRACER_UTILS_ENABLE_VECTORSCAN)
        target_link_libraries(${VARIANT_TARGET}
                              PRIVATE dftracer_utils_vectorscan::hs)
        if(variant STREQUAL "shared")
          dftu_exclude_vectorscan_symbols(${VARIANT_TARGET})
        endif()
      endif()
    endif()
    link_simdjson(${VARIANT_TARGET} ${VARIANT_UPPER})
    if(variant STREQUAL "objects")
      target_set_warnings(dftracer_utils_duql_objects)
      target_compile_definitions(dftracer_utils_duql_objects
                                 PRIVATE PCRE2_CODE_UNIT_WIDTH=8 PCRE2_STATIC)
      target_compile_options(dftracer_utils_duql_objects
                             PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>)
    elseif(COVERAGE_LINK_OPTIONS)
      target_link_libraries(${VARIANT_TARGET}
                            PRIVATE ${COVERAGE_LINK_OPTIONS})
    endif()
  endif()
endforeach()

use_precompiled_header(dftracer_utils_duql_objects)

# +++++++++++++++++++++++++++++++++++++++++
# DataFrame Library (query execution over vec: mask + plan)
# +++++++++++++++++++++++++++++++++++++++++

set(DFTRACER_UTILS_DATAFRAME_SOURCES
    ${DFTRACER_UTILS_VEC_SOURCES}
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/series_methods.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/series_index.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/reshape.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/label_index.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/dataframe_methods.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/frame_index.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/frame_ops.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/order.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/ops/window.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/ops/gap_fill.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/ops/asof.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/ops/interval.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/c_api_dataframe.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/provider_registry.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/file_format_registry.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/node_registry.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/run_counters.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/c_api_schema.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/mask.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/query/vectorize.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/query/filter_duql.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/query/lookup.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/query/overlap.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/query/group_fold.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/plan.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/c_api_mask.cpp)

# A second build of the string-match kernels with branch padding (see
# DFTU_JCC_FLAG above); the dispatch file picks one at run time. It is the same
# source compiled by the same target, so every setting of the dataframe objects
# applies to it.
if(DFTU_HAS_JCC_VARIANT)
  set(DFTU_JCC_SOURCE
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/string_match_jcc.cpp
  )
  list(APPEND DFTRACER_UTILS_DATAFRAME_SOURCES ${DFTU_JCC_SOURCE})
  set_source_files_properties(${DFTU_JCC_SOURCE}
                              PROPERTIES COMPILE_OPTIONS "${DFTU_JCC_FLAG}")
endif()
set_source_files_properties(
  ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/dataframe/kernels/string_match_dispatch.cpp
  PROPERTIES COMPILE_DEFINITIONS
             DFTRACER_UTILS_HAS_JCC_VARIANT=${DFTU_HAS_JCC_VARIANT})

create_library(
  NAME
  dftracer_utils_dataframe
  NAMESPACE
  dftracer_utils_dataframe
  SOURCES
  ${DFTRACER_UTILS_DATAFRAME_SOURCES}
  VERSION
  ${PROJECT_VERSION}
  DESCRIPTION
  "DFTracer utils dataframe engine (columnar Series/DataFrame + kernels, expressions, query execution)"
  URL
  "https://github.com/llnl-asr/dftracer-utils"
  BUILD_SHARED
  ${DFTRACER_UTILS_BUILD_SHARED}
  BUILD_STATIC
  ${DFTRACER_UTILS_BUILD_STATIC}
  SHARED_LINK_LIBRARIES
    dftracer_utils_runtime::shared
    dftracer_utils_duql::shared
  STATIC_LINK_LIBRARIES
    dftracer_utils_runtime::static
    dftracer_utils_duql::static
  PUBLIC_INCLUDE_DIRS
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
  $<BUILD_INTERFACE:${CMAKE_BINARY_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  PRIVATE_COMPILE_OPTIONS
  ${COVERAGE_COMPILE_OPTIONS}
  PKG_CONFIG_REQUIRES
    "dftracer_utils_runtime dftracer_utils_duql"
  PKG_CONFIG_LIBS_PRIVATE
  "${DFTU_PC_PRIVATE_dataframe}"
  FIND_DEPENDENCIES
    dftracer_utils_runtime dftracer_utils_duql
  BUNDLED_PACKAGES
    simdjson
  STATIC_BUNDLED_PACKAGES
    dftracer_utils_deps zstd)

foreach(variant objects shared static)
  dftu_variant_target(VARIANT_TARGET dftracer_utils_dataframe ${variant})
  set(VARIANT_UPPER ${DFTU_LINK_TYPE_${variant}})
  if(TARGET ${VARIANT_TARGET})
    if(variant STREQUAL "objects")
      target_set_warnings(dftracer_utils_dataframe_objects)
      # Keep the many per-ISA Highway instantiations and header-inline helpers
      # out of the shared object's dynamic symbol table; the stable C ABI
      # (marked DFTU_EXPORT / default-visible) and the out-of-line C++ API stay
      # exported.
      set_target_properties(dftracer_utils_dataframe_objects
                            PROPERTIES VISIBILITY_INLINES_HIDDEN ON)
      target_compile_options(dftracer_utils_dataframe_objects
                             PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>)
    endif()
    if(NOT variant STREQUAL "objects")
      # A C++ plugin links this library. GCC binds the statics of inline
      # functions and templates as GNU unique symbols, which keep a plugin
      # mapped after the host unloads it, so every module that links this
      # library and is compiled by GCC gets -fno-gnu-unique.
      target_compile_options(
        ${VARIANT_TARGET}
        INTERFACE
          $<$<AND:$<CXX_COMPILER_ID:GNU>,$<COMPILE_LANGUAGE:CXX>,$<STREQUAL:$<TARGET_PROPERTY:TYPE>,MODULE_LIBRARY>>:-fno-gnu-unique>
      )
    endif()
    link_simdjson(${VARIANT_TARGET} ${VARIANT_UPPER})
    # Highway powers the SIMD kernels; hwy_contrib carries VQSort (argsort) and
    # publicly depends on hwy, so linking it pulls hwy in too. Fall back to hwy
    # alone when contrib is absent; linking both puts libhwy.a on the line
    # twice.
    if(TARGET hwy_contrib)
      target_link_libraries(${VARIANT_TARGET} PRIVATE hwy_contrib)
    elseif(TARGET hwy)
      target_link_libraries(${VARIANT_TARGET} PRIVATE hwy)
    endif()
    target_link_libraries(${VARIANT_TARGET} PRIVATE utf8proc_static)
    # Spill files compress each morsel with zstd (spill.cpp).
    link_zstd(${VARIANT_TARGET})
    if(NOT variant STREQUAL "objects" AND COVERAGE_LINK_OPTIONS)
      target_link_libraries(${VARIANT_TARGET}
                            PRIVATE ${COVERAGE_LINK_OPTIONS})
    endif()
  endif()
endforeach()

use_precompiled_header(dftracer_utils_dataframe_objects)

# +++++++++++++++++++++++++++++++++++++++++
# Arrow Library (Arrow C Data Interface and IPC; linked by Python and tests)
# +++++++++++++++++++++++++++++++++++++++++

create_library(
  NAME
  dftracer_utils_arrow
  NAMESPACE
  dftracer_utils_arrow
  SOURCES
  ${DFTRACER_UTILS_ARROW_SOURCES}
  VERSION
  ${PROJECT_VERSION}
  DESCRIPTION
  "DFTracer utils arrow library (Arrow conversion and IPC of dataframes)"
  URL
  "https://github.com/llnl-asr/dftracer-utils"
  BUILD_SHARED
  ${DFTRACER_UTILS_BUILD_SHARED}
  BUILD_STATIC
  ${DFTRACER_UTILS_BUILD_STATIC}
  # No core library holds Arrow or nanoarrow, not even the one library.
  STANDALONE
  SHARED_LINK_LIBRARIES
    dftracer_utils_memory::shared
    dftracer_utils_dstd::shared
    dftracer_utils_common::shared
    dftracer_utils_coro::shared
    dftracer_utils_runtime::shared
    dftracer_utils_dataframe::shared
  STATIC_LINK_LIBRARIES
    dftracer_utils_memory::static
    dftracer_utils_dstd::static
    dftracer_utils_common::static
    dftracer_utils_coro::static
    dftracer_utils_runtime::static
    dftracer_utils_dataframe::static
  PUBLIC_INCLUDE_DIRS
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
  $<BUILD_INTERFACE:${CMAKE_BINARY_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  PRIVATE_COMPILE_OPTIONS
  ${COVERAGE_COMPILE_OPTIONS}
  PKG_CONFIG_REQUIRES
  "dftracer_utils_memory dftracer_utils_dstd dftracer_utils_common dftracer_utils_coro dftracer_utils_runtime dftracer_utils_dataframe"
  PKG_CONFIG_LIBS_PRIVATE
  "${DFTU_PC_PRIVATE_arrow}"
  FIND_DEPENDENCIES
  dftracer_utils_memory
  dftracer_utils_dstd
  dftracer_utils_common
  dftracer_utils_coro
  dftracer_utils_runtime
  dftracer_utils_dataframe
  BUNDLED_PACKAGES
    ${DFTU_ARROW_PACKAGES}
  STATIC_BUNDLED_PACKAGES
    zstd)

foreach(variant objects shared static)
  dftu_variant_target(VARIANT_TARGET dftracer_utils_arrow ${variant})
  set(VARIANT_UPPER ${DFTU_LINK_TYPE_${variant}})
  if(TARGET ${VARIANT_TARGET})
    if(variant STREQUAL "objects")
      target_set_warnings(dftracer_utils_arrow_objects)
      target_compile_options(
        dftracer_utils_arrow_objects
        PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>)
    endif()
    link_nanoarrow(${VARIANT_TARGET} ${VARIANT_UPPER})
    # The IPC writer compresses record batches with zstd (ipc_writer.cpp).
    link_zstd(${VARIANT_TARGET})
    if(NOT variant STREQUAL "objects" AND COVERAGE_LINK_OPTIONS)
      target_link_libraries(${VARIANT_TARGET}
                            PRIVATE ${COVERAGE_LINK_OPTIONS})
    endif()
  endif()
endforeach()

use_precompiled_header(dftracer_utils_arrow_objects)

# What a test or benchmark links to call the arrow library.
if(DFTRACER_UTILS_BUILD_SHARED)
  set(DFTRACER_UTILS_ARROW_TARGET dftracer_utils_arrow::shared)
else()
  set(DFTRACER_UTILS_ARROW_TARGET dftracer_utils_arrow::static)
endif()
set(DFTRACER_UTILS_ARROW_TARGET ${DFTRACER_UTILS_ARROW_TARGET} PARENT_SCOPE)

# +++++++++++++++++++++++++++++++++++++++++
# Trace Library (index, views, reader)
# +++++++++++++++++++++++++++++++++++++++++

# Third-party code inlined here trips GCC's optimizer-based -Wstrict-overflow
# that -isystem cannot suppress; keep =2 for our own code.
set_source_files_properties(
  ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/reader/trace_reader.cpp
  ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/fold.cpp
  ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/views/view_scanner_utility.cpp
  PROPERTIES COMPILE_OPTIONS "$<$<CXX_COMPILER_ID:GNU>:-Wno-strict-overflow>")

# The padded copy of the prefilter's per-line code (prefilter_kernel_jcc.cpp),
# built like the string-match one in the dataframe library.
if(DFTU_HAS_JCC_VARIANT)
  set(DFTU_PREFILTER_JCC_SOURCE
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/plan/prefilter_kernel_jcc.cpp
  )
  list(APPEND DFTRACER_UTILS_TRACE_SOURCES ${DFTU_PREFILTER_JCC_SOURCE})
  set_source_files_properties(${DFTU_PREFILTER_JCC_SOURCE}
                              PROPERTIES COMPILE_OPTIONS "${DFTU_JCC_FLAG}")
endif()
set_source_files_properties(
  ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/trace/index/plan/prefilter.cpp
  PROPERTIES COMPILE_DEFINITIONS
             DFTRACER_UTILS_HAS_JCC_VARIANT=${DFTU_HAS_JCC_VARIANT})

create_library(
  NAME
  dftracer_utils_trace
  NAMESPACE
  dftracer_utils_trace
  SOURCES
  ${DFTRACER_UTILS_TRACE_SOURCES}
  VERSION
  ${PROJECT_VERSION}
  DESCRIPTION
  "DFTracer utils trace library (index, views, trace reader)"
  URL
  "https://github.com/llnl-asr/dftracer-utils"
  BUILD_SHARED
  ${DFTRACER_UTILS_BUILD_SHARED}
  BUILD_STATIC
  ${DFTRACER_UTILS_BUILD_STATIC}
  SHARED_LINK_LIBRARIES
    dftracer_utils_memory::shared
    dftracer_utils_dstd::shared
    dftracer_utils_common::shared
    dftracer_utils_coro::shared
    dftracer_utils_runtime::shared
    dftracer_utils_json::shared
    dftracer_utils_duql::shared
    dftracer_utils_store::shared
    dftracer_utils_fileio::shared
    dftracer_utils_yaml::shared
    dftracer_utils_dataframe::shared
  STATIC_LINK_LIBRARIES
    dftracer_utils_memory::static
    dftracer_utils_dstd::static
    dftracer_utils_common::static
    dftracer_utils_coro::static
    dftracer_utils_runtime::static
    dftracer_utils_json::static
    dftracer_utils_duql::static
    dftracer_utils_store::static
    dftracer_utils_fileio::static
    dftracer_utils_yaml::static
    dftracer_utils_dataframe::static
  PUBLIC_INCLUDE_DIRS
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
  $<BUILD_INTERFACE:${CMAKE_BINARY_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  PRIVATE_COMPILE_OPTIONS
  ${COVERAGE_COMPILE_OPTIONS}
  PKG_CONFIG_REQUIRES
  "dftracer_utils_runtime dftracer_utils_json dftracer_utils_duql dftracer_utils_store dftracer_utils_fileio dftracer_utils_yaml dftracer_utils_dataframe"
  PKG_CONFIG_LIBS_PRIVATE
  "${DFTU_PC_PRIVATE_trace}"
  FIND_DEPENDENCIES
  dftracer_utils_runtime
  dftracer_utils_json
  dftracer_utils_duql
  dftracer_utils_store
  dftracer_utils_fileio
  dftracer_utils_yaml
  dftracer_utils_dataframe
  BUNDLED_PACKAGES
    simdjson
  STATIC_BUNDLED_PACKAGES
    dftracer_utils_zlib
    libdeflate
    zstd)

foreach(variant objects shared static)
  dftu_variant_target(VARIANT_TARGET dftracer_utils_trace ${variant})
  set(VARIANT_UPPER ${DFTU_LINK_TYPE_${variant}})
  if(TARGET ${VARIANT_TARGET})
    link_simdjson(${VARIANT_TARGET} ${VARIANT_UPPER})
    # The one library gets zlib-ng, libdeflate, zstd from domains,
    # and a second entry for any of them makes the linker warn about a
    # duplicate. Vectorscan lives in duql; trace reaches it through duql.
    if(NOT DFTRACER_UTILS_SINGLE_LIBRARY OR variant STREQUAL "objects")
      link_zlib(${VARIANT_TARGET})
      link_libdeflate(${VARIANT_TARGET})
      link_zstd(${VARIANT_TARGET})
    endif()
    if(variant STREQUAL "objects")
      target_set_warnings(dftracer_utils_trace_objects)
      target_compile_options(dftracer_utils_trace_objects
                             PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>)
      # Calls to header-inline code (simdjson, dstd) stay inside trace and do
      # not bind through the PLT to another library's copy, which is built
      # with other flags.
      set_target_properties(dftracer_utils_trace_objects
                            PROPERTIES VISIBILITY_INLINES_HIDDEN ON)
    elseif(COVERAGE_LINK_OPTIONS)
      target_link_libraries(${VARIANT_TARGET}
                            PRIVATE ${COVERAGE_LINK_OPTIONS})
    endif()
  endif()
endforeach()

use_precompiled_header(dftracer_utils_trace_objects)

# +++++++++++++++++++++++++++++++++++++++++
# Plugin Host Library
# +++++++++++++++++++++++++++++++++++++++++

create_library(
  NAME
  dftracer_utils_plugins
  NAMESPACE
  dftracer_utils_plugins
  SOURCES
  ${DFTRACER_UTILS_PLUGINS_SOURCES}
  VERSION
  ${PROJECT_VERSION}
  DESCRIPTION
  "DFTracer utils plugin host library"
  URL
  "https://github.com/llnl-asr/dftracer-utils"
  BUILD_SHARED
  ${DFTRACER_UTILS_BUILD_SHARED}
  BUILD_STATIC
  ${DFTRACER_UTILS_BUILD_STATIC}
  SHARED_LINK_LIBRARIES
    dftracer_utils_runtime::shared
    dftracer_utils_dataframe::shared
    dftracer_utils_json::shared
    dftracer_utils_duql::shared
    dftracer_utils_store::shared
    dftracer_utils_fileio::shared
    dftracer_utils_trace::shared
  STATIC_LINK_LIBRARIES
    dftracer_utils_runtime::static
    dftracer_utils_dataframe::static
    dftracer_utils_json::static
    dftracer_utils_duql::static
    dftracer_utils_store::static
    dftracer_utils_fileio::static
    dftracer_utils_trace::static
  PUBLIC_INCLUDE_DIRS
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
  $<BUILD_INTERFACE:${CMAKE_BINARY_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  PRIVATE_COMPILE_OPTIONS
  ${COVERAGE_COMPILE_OPTIONS}
  PKG_CONFIG_REQUIRES
  "dftracer_utils_runtime dftracer_utils_json dftracer_utils_duql dftracer_utils_store dftracer_utils_fileio dftracer_utils_dataframe dftracer_utils_trace"
  PKG_CONFIG_LIBS_PRIVATE
  "${DFTU_PC_PRIVATE_plugins}"
  FIND_DEPENDENCIES
  dftracer_utils_runtime
  dftracer_utils_dataframe
  dftracer_utils_json
  dftracer_utils_duql
  dftracer_utils_store
  dftracer_utils_fileio
  dftracer_utils_trace)

foreach(variant objects shared static)
  dftu_variant_target(VARIANT_TARGET dftracer_utils_plugins ${variant})
  set(VARIANT_UPPER ${DFTU_LINK_TYPE_${variant}})
  if(TARGET ${VARIANT_TARGET})
    link_simdjson(${VARIANT_TARGET} ${VARIANT_UPPER})

    # The plugin host dlopen()s plugin shared libraries; libdl is empty where
    # the symbols already live in libc/libSystem.
    target_link_libraries(${VARIANT_TARGET}
                          PUBLIC ${CMAKE_DL_LIBS})

    if(variant STREQUAL "objects")
      target_set_warnings(dftracer_utils_plugins_objects)
      target_compile_options(dftracer_utils_plugins_objects
                             PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>)
    elseif(COVERAGE_LINK_OPTIONS)
      target_link_libraries(${VARIANT_TARGET}
                            PRIVATE ${COVERAGE_LINK_OPTIONS})
    endif()

    # The host ops (dftu.fs.*, dftu.file.*, dftu.text.*) register from a static
    # initializer that nothing references, so a linker drops it and the ops
    # silently do not exist. A static link drops the archive member; a shared
    # link under GNU ld drops the whole DT_NEEDED entry, since --as-needed is
    # the default on most Linux distros and no symbol of ours is referenced.
    # Force a reference through the unmangled anchor in both cases. Mach-O
    # prefixes an underscore, and does not default to --as-needed, which is why
    # the shared half only ever failed on Linux.
    if(APPLE)
      set(host_ops_anchor "_dftu_register_host_ops")
    else()
      set(host_ops_anchor "dftu_register_host_ops")
    endif()
    # The one library holds every object, so a shared link references it
    # directly and needs neither the anchor nor --no-as-needed.
    if(NOT variant STREQUAL "objects"
       AND NOT (DFTRACER_UTILS_SINGLE_LIBRARY AND variant STREQUAL "shared"))
      target_link_options(${VARIANT_TARGET} INTERFACE
                          "LINKER:-u,${host_ops_anchor}")
      # GNU ld does not count -u as a reference when deciding --as-needed, so
      # the shared library is still dropped from DT_NEEDED and its initializer
      # never runs. Keep the dependency explicitly; Mach-O has no --as-needed
      # and needs only the -u above.
      if(NOT APPLE AND variant STREQUAL "shared")
        target_link_options(${VARIANT_TARGET} INTERFACE
                            "LINKER:--no-as-needed")
      endif()
    endif()
  endif()
endforeach()

use_precompiled_header(dftracer_utils_plugins_objects)

# +++++++++++++++++++++++++++++++++++++++++
# Utilities Library
# +++++++++++++++++++++++++++++++++++++++++

create_library(
  NAME
  dftracer_utils_domains
  NAMESPACE
  dftracer_utils_domains
  SOURCES
  ${DFTRACER_UTILS_DOMAINS_SOURCES}
  VERSION
  ${PROJECT_VERSION}
  DESCRIPTION
  "DFTracer utils domains library (analysis, workload, server)"
  URL
  "https://github.com/llnl-asr/dftracer-utils"
  BUILD_SHARED
  ${DFTRACER_UTILS_BUILD_SHARED}
  BUILD_STATIC
  ${DFTRACER_UTILS_BUILD_STATIC}
  SHARED_LINK_LIBRARIES
    dftracer_utils_runtime::shared
    dftracer_utils_dataframe::shared
    dftracer_utils_json::shared
    dftracer_utils_duql::shared
    dftracer_utils_store::shared
    dftracer_utils_fileio::shared
    dftracer_utils_yaml::shared
    dftracer_utils_trace::shared
    dftracer_utils_plugins::shared
  STATIC_LINK_LIBRARIES
    dftracer_utils_runtime::static
    dftracer_utils_dataframe::static
    dftracer_utils_json::static
    dftracer_utils_duql::static
    dftracer_utils_store::static
    dftracer_utils_fileio::static
    dftracer_utils_yaml::static
    dftracer_utils_trace::static
    dftracer_utils_plugins::static
  PUBLIC_INCLUDE_DIRS
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
  $<BUILD_INTERFACE:${CMAKE_BINARY_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  PRIVATE_COMPILE_OPTIONS
  ${COVERAGE_COMPILE_OPTIONS}
  PKG_CONFIG_REQUIRES
  "dftracer_utils_runtime dftracer_utils_json dftracer_utils_duql dftracer_utils_store dftracer_utils_fileio dftracer_utils_yaml dftracer_utils_dataframe dftracer_utils_trace dftracer_utils_plugins"
  FIND_DEPENDENCIES
  dftracer_utils_runtime
  dftracer_utils_dataframe
  dftracer_utils_json
  dftracer_utils_duql
  dftracer_utils_store
  dftracer_utils_fileio
  dftracer_utils_yaml
  dftracer_utils_trace
  dftracer_utils_plugins)

# Boost.Math reports a domain, pole, overflow, evaluation or rounding error
# through errno and a NaN or infinite result, and never throws.
set_source_files_properties(
  ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/workload/dlio/distributions.cpp
  ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/workload/dlio/mixture.cpp
  PROPERTIES
    COMPILE_DEFINITIONS
    "BOOST_MATH_DOMAIN_ERROR_POLICY=errno_on_error;BOOST_MATH_POLE_ERROR_POLICY=errno_on_error;BOOST_MATH_OVERFLOW_ERROR_POLICY=errno_on_error;BOOST_MATH_EVALUATION_ERROR_POLICY=errno_on_error;BOOST_MATH_ROUNDING_ERROR_POLICY=errno_on_error"
)

foreach(variant objects shared static)
  dftu_variant_target(VARIANT_TARGET dftracer_utils_domains ${variant})
  set(VARIANT_UPPER ${DFTU_LINK_TYPE_${variant}})
  if(TARGET ${VARIANT_TARGET})
    # The one library carries the dependencies of the fileio, trace and domains
    # sources. Separate libraries link each where its sources are.
    if(DFTRACER_UTILS_SINGLE_LIBRARY AND NOT variant STREQUAL "objects")
      link_zlib(${VARIANT_TARGET})
      link_libdeflate(${VARIANT_TARGET})
      link_zstd(${VARIANT_TARGET})
      if(DFTRACER_UTILS_ENABLE_VECTORSCAN)
        target_link_libraries(${VARIANT_TARGET}
                              PRIVATE dftracer_utils_vectorscan::hs)
        if(variant STREQUAL "shared")
          dftu_exclude_vectorscan_symbols(${VARIANT_TARGET})
        endif()
      endif()
    endif()

    if(variant STREQUAL "objects")
      target_set_warnings(dftracer_utils_domains_objects)
      target_compile_options(dftracer_utils_domains_objects
                             PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>)

      # Boost.Math (standalone, header-only) for DLIO distribution fitting.
      link_boost_math(dftracer_utils_domains_objects)
    endif()

    # Link coverage if needed
    if(NOT variant STREQUAL "objects" AND COVERAGE_LINK_OPTIONS)
      target_link_libraries(${VARIANT_TARGET}
                            PRIVATE ${COVERAGE_LINK_OPTIONS})
    endif()

    # Lustre stripe query (optional). The config header carries the
    # DFTRACER_UTILS_HAVE_LUSTREAPI define; we just need to link the lib.
    if(DFTRACER_UTILS_HAVE_LUSTREAPI)
      target_link_libraries(${VARIANT_TARGET}
                            PRIVATE ${LUSTREAPI_LIBRARY})
    endif()
  endif()
endforeach()

use_precompiled_header(dftracer_utils_domains_objects)

if(NOT DFTRACER_UTILS_SINGLE_LIBRARY)
  # Create unified configs for runtime and utilities libraries This allows
  # discovery via "dftracer_utils_runtime" instead of
  # "dftracer_utils_runtime_shared"
  create_unified_library_config(
    NAME
    dftracer_utils_memory
    VERSION
    ${PROJECT_VERSION}
    DESCRIPTION
    "DFTracer utils memory library (allocator)"
    URL
    "https://github.com/llnl-asr/dftracer-utils"
    BUILD_SHARED
    ${DFTRACER_UTILS_BUILD_SHARED}
    BUILD_STATIC
    ${DFTRACER_UTILS_BUILD_STATIC}
    PKG_CONFIG_LIBS_PRIVATE
    "${DFTU_PC_PRIVATE_memory}")

  create_unified_library_config(
    NAME
    dftracer_utils_dstd
    VERSION
    ${PROJECT_VERSION}
    DESCRIPTION
    "DFTracer utils dstd library (standard-library extensions)"
    URL
    "https://github.com/llnl-asr/dftracer-utils"
    BUILD_SHARED
    ${DFTRACER_UTILS_BUILD_SHARED}
    BUILD_STATIC
    ${DFTRACER_UTILS_BUILD_STATIC}
    PKG_CONFIG_REQUIRES
    "dftracer_utils_memory"
    FIND_DEPENDENCIES
    dftracer_utils_memory)

  create_unified_library_config(
    NAME
    dftracer_utils_common
    VERSION
    ${PROJECT_VERSION}
    DESCRIPTION
    "DFTracer utils common library (logging, env, filesystem, memory budget, spill)"
    URL
    "https://github.com/llnl-asr/dftracer-utils"
    BUILD_SHARED
    ${DFTRACER_UTILS_BUILD_SHARED}
    BUILD_STATIC
    ${DFTRACER_UTILS_BUILD_STATIC}
    PKG_CONFIG_REQUIRES
    "dftracer_utils_memory dftracer_utils_dstd"
    PKG_CONFIG_LIBS_PRIVATE
    "${DFTU_PC_PRIVATE_common}"
    FIND_DEPENDENCIES
    dftracer_utils_memory
    dftracer_utils_dstd)

  create_unified_library_config(
    NAME
    dftracer_utils_coro
    VERSION
    ${PROJECT_VERSION}
    DESCRIPTION
    "DFTracer utils coro library (coroutine tasks, awaitables, executors)"
    URL
    "https://github.com/llnl-asr/dftracer-utils"
    BUILD_SHARED
    ${DFTRACER_UTILS_BUILD_SHARED}
    BUILD_STATIC
    ${DFTRACER_UTILS_BUILD_STATIC}
    PKG_CONFIG_REQUIRES
    "dftracer_utils_memory dftracer_utils_dstd dftracer_utils_common"
    FIND_DEPENDENCIES
    dftracer_utils_memory
    dftracer_utils_dstd
    dftracer_utils_common)

  create_unified_library_config(
    NAME
    dftracer_utils_runtime
    VERSION
    ${PROJECT_VERSION}
    DESCRIPTION
      "DFTracer utils runtime library (reader, pipeline)"
    URL
    "https://github.com/llnl-asr/dftracer-utils"
    PKG_CONFIG_REQUIRES
    "dftracer_utils_common dftracer_utils_coro"
    FIND_DEPENDENCIES
    dftracer_utils_common
    dftracer_utils_coro
    BUILD_SHARED
    ${DFTRACER_UTILS_BUILD_SHARED}
    BUILD_STATIC
    ${DFTRACER_UTILS_BUILD_STATIC})

  create_unified_library_config(
    NAME
    dftracer_utils_comm
    VERSION
    ${PROJECT_VERSION}
    DESCRIPTION
    "DFTracer utils comm library (communicator, groups and collectives)"
    URL
    "https://github.com/llnl-asr/dftracer-utils"
    PKG_CONFIG_REQUIRES
    "dftracer_utils_memory dftracer_utils_dstd dftracer_utils_common dftracer_utils_coro dftracer_utils_runtime"
    PKG_CONFIG_LIBS_PRIVATE
    "${DFTU_PC_PRIVATE_comm}"
    FIND_DEPENDENCIES
    ${DFTRACER_UTILS_COMM_FIND_DEPENDENCIES}
    BUILD_SHARED
    ${DFTRACER_UTILS_BUILD_SHARED}
    BUILD_STATIC
    ${DFTRACER_UTILS_BUILD_STATIC})

  create_unified_library_config(
    NAME
    dftracer_utils_store
    VERSION
    ${PROJECT_VERSION}
    DESCRIPTION
    "DFTracer utils store library (key-value store engine)"
    URL
    "https://github.com/llnl-asr/dftracer-utils"
    PKG_CONFIG_REQUIRES
    "dftracer_utils_runtime"
    PKG_CONFIG_LIBS_PRIVATE
    "${DFTU_PC_PRIVATE_store}"
    FIND_DEPENDENCIES
    dftracer_utils_runtime
    BUILD_SHARED
    ${DFTRACER_UTILS_BUILD_SHARED}
    BUILD_STATIC
    ${DFTRACER_UTILS_BUILD_STATIC})

  create_unified_library_config(
    NAME
    dftracer_utils_json
    VERSION
    ${PROJECT_VERSION}
    DESCRIPTION
    "DFTracer utils json library (JSON parser and values)"
    URL
    "https://github.com/llnl-asr/dftracer-utils"
    BUILD_SHARED
    ${DFTRACER_UTILS_BUILD_SHARED}
    BUILD_STATIC
    ${DFTRACER_UTILS_BUILD_STATIC}
    PKG_CONFIG_REQUIRES
    "dftracer_utils_common"
    PKG_CONFIG_LIBS_PRIVATE
    "${DFTU_PC_PRIVATE_json}"
    FIND_DEPENDENCIES
    dftracer_utils_common)

  create_unified_library_config(
    NAME
    dftracer_utils_yaml
    VERSION
    ${PROJECT_VERSION}
    DESCRIPTION
    "DFTracer utils yaml library (YAML reader and writer)"
    URL
    "https://github.com/llnl-asr/dftracer-utils"
    BUILD_SHARED
    ${DFTRACER_UTILS_BUILD_SHARED}
    BUILD_STATIC
    ${DFTRACER_UTILS_BUILD_STATIC}
    PKG_CONFIG_REQUIRES
    "dftracer_utils_common"
    PKG_CONFIG_LIBS_PRIVATE
    "${DFTU_PC_PRIVATE_yaml}"
    FIND_DEPENDENCIES
    dftracer_utils_common)

  create_unified_library_config(
    NAME
    dftracer_utils_fileio
    VERSION
    ${PROJECT_VERSION}
    DESCRIPTION
    "DFTracer utils fileio library (gzip, line streams, file writers, hashing)"
    URL
    "https://github.com/llnl-asr/dftracer-utils"
    BUILD_SHARED
    ${DFTRACER_UTILS_BUILD_SHARED}
    BUILD_STATIC
    ${DFTRACER_UTILS_BUILD_STATIC}
    PKG_CONFIG_REQUIRES
    "dftracer_utils_runtime dftracer_utils_json"
    PKG_CONFIG_LIBS_PRIVATE
    "${DFTU_PC_PRIVATE_fileio}"
    FIND_DEPENDENCIES
    dftracer_utils_runtime
    dftracer_utils_json)

  create_unified_library_config(
    NAME
    dftracer_utils_duql
    VERSION
    ${PROJECT_VERSION}
    DESCRIPTION
    "DFTracer utils duql library (query language)"
    URL
    "https://github.com/llnl-asr/dftracer-utils"
    BUILD_SHARED
    ${DFTRACER_UTILS_BUILD_SHARED}
    BUILD_STATIC
    ${DFTRACER_UTILS_BUILD_STATIC}
    PKG_CONFIG_REQUIRES
    "dftracer_utils_common dftracer_utils_json"
    PKG_CONFIG_LIBS_PRIVATE
    "${DFTU_PC_PRIVATE_duql}"
    FIND_DEPENDENCIES
    dftracer_utils_common dftracer_utils_json)

  create_unified_library_config(
    NAME
    dftracer_utils_dataframe
    VERSION
    ${PROJECT_VERSION}
    DESCRIPTION
    "DFTracer utils dataframe library (Series, DataFrame, LazyFrame)"
    URL
    "https://github.com/llnl-asr/dftracer-utils"
    BUILD_SHARED
    ${DFTRACER_UTILS_BUILD_SHARED}
    BUILD_STATIC
    ${DFTRACER_UTILS_BUILD_STATIC}
    PKG_CONFIG_REQUIRES
    "dftracer_utils_runtime dftracer_utils_duql"
    PKG_CONFIG_LIBS_PRIVATE
    "${DFTU_PC_PRIVATE_dataframe}"
    FIND_DEPENDENCIES
    dftracer_utils_runtime dftracer_utils_duql)

  create_unified_library_config(
    NAME
    dftracer_utils_trace
    VERSION
    ${PROJECT_VERSION}
    DESCRIPTION
    "DFTracer utils trace library (index, views, trace reader)"
    URL
    "https://github.com/llnl-asr/dftracer-utils"
    BUILD_SHARED
    ${DFTRACER_UTILS_BUILD_SHARED}
    BUILD_STATIC
    ${DFTRACER_UTILS_BUILD_STATIC}
    PKG_CONFIG_REQUIRES
    "dftracer_utils_runtime dftracer_utils_json dftracer_utils_duql dftracer_utils_store dftracer_utils_fileio dftracer_utils_yaml dftracer_utils_dataframe"
    PKG_CONFIG_LIBS_PRIVATE
    "${DFTU_PC_PRIVATE_trace}"
    FIND_DEPENDENCIES
    dftracer_utils_runtime
    dftracer_utils_json
    dftracer_utils_duql
    dftracer_utils_store
    dftracer_utils_fileio
    dftracer_utils_yaml
    dftracer_utils_dataframe)

  create_unified_library_config(
    NAME
    dftracer_utils_plugins
    VERSION
    ${PROJECT_VERSION}
    DESCRIPTION
    "DFTracer utils plugin host library"
    URL
    "https://github.com/llnl-asr/dftracer-utils"
    PKG_CONFIG_REQUIRES
    "dftracer_utils_runtime dftracer_utils_json dftracer_utils_duql dftracer_utils_store dftracer_utils_fileio dftracer_utils_dataframe dftracer_utils_trace"
    PKG_CONFIG_LIBS_PRIVATE
    "${DFTU_PC_PRIVATE_plugins}"
    FIND_DEPENDENCIES
    dftracer_utils_runtime
    dftracer_utils_json
    dftracer_utils_duql
    dftracer_utils_store
    dftracer_utils_fileio
    dftracer_utils_dataframe
    dftracer_utils_trace
    BUILD_SHARED
    ${DFTRACER_UTILS_BUILD_SHARED}
    BUILD_STATIC
    ${DFTRACER_UTILS_BUILD_STATIC})

  create_unified_library_config(
    NAME
    dftracer_utils_domains
    VERSION
    ${PROJECT_VERSION}
    DESCRIPTION
    "DFTracer utils domains library (analysis, workload, server)"
    URL
    "https://github.com/llnl-asr/dftracer-utils"
    PKG_CONFIG_REQUIRES
    "dftracer_utils_runtime dftracer_utils_json dftracer_utils_duql dftracer_utils_store dftracer_utils_fileio dftracer_utils_yaml dftracer_utils_dataframe dftracer_utils_trace dftracer_utils_plugins"
    FIND_DEPENDENCIES
    dftracer_utils_runtime
    dftracer_utils_json
    dftracer_utils_duql
    dftracer_utils_store
    dftracer_utils_fileio
    dftracer_utils_yaml
    dftracer_utils_dataframe
    dftracer_utils_trace
    dftracer_utils_plugins
    BUILD_SHARED
    ${DFTRACER_UTILS_BUILD_SHARED}
    BUILD_STATIC
    ${DFTRACER_UTILS_BUILD_STATIC})
endif()

# +++++++++++++++++++++++++++++++++++++++++
# Unified Interface Library
# +++++++++++++++++++++++++++++++++++++++++


# The arrow library is its own package in both modes; in single library mode
# its dependencies are the one library.
if(DFTRACER_UTILS_SINGLE_LIBRARY)
  set(DFTU_ARROW_REQUIRES "dftracer_utils")
  set(DFTU_ARROW_DEPENDENCIES dftracer_utils)
else()
  set(DFTU_ARROW_REQUIRES
      "dftracer_utils_memory dftracer_utils_dstd dftracer_utils_common dftracer_utils_coro dftracer_utils_runtime dftracer_utils_dataframe")
  set(DFTU_ARROW_DEPENDENCIES
      dftracer_utils_memory dftracer_utils_dstd dftracer_utils_common
      dftracer_utils_coro dftracer_utils_runtime dftracer_utils_dataframe)
endif()
create_unified_library_config(
  NAME
  dftracer_utils_arrow
  VERSION
  ${PROJECT_VERSION}
  DESCRIPTION
  "DFTracer utils arrow library (Arrow conversion and IPC of dataframes)"
  URL
  "https://github.com/llnl-asr/dftracer-utils"
  BUILD_SHARED
  ${DFTRACER_UTILS_BUILD_SHARED}
  BUILD_STATIC
  ${DFTRACER_UTILS_BUILD_STATIC}
  PKG_CONFIG_REQUIRES
  "${DFTU_ARROW_REQUIRES}"
  PKG_CONFIG_LIBS_PRIVATE
  "${DFTU_PC_PRIVATE_arrow}"
  FIND_DEPENDENCIES
  ${DFTU_ARROW_DEPENDENCIES})

# The one library is its own export. Aliases and targets exist since
# create_library.
if(DFTRACER_UTILS_SINGLE_LIBRARY)
  foreach(variant shared static)
    if(TARGET dftracer_utils_${variant})
      install(
        TARGETS dftracer_utils_${variant}
        EXPORT dftracer_utilsTargets
        LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
        ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
        RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
        INCLUDES
        DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
    endif()
  endforeach()
else()
  # Create interface libraries that link both runtime and domains
  if(DFTRACER_UTILS_BUILD_SHARED)
    add_library(dftracer_utils_shared INTERFACE)
    target_link_libraries(
      dftracer_utils_shared
      INTERFACE dftracer_utils_runtime::shared dftracer_utils_comm::shared
                dftracer_utils_store::shared
                dftracer_utils_fileio::shared dftracer_utils_trace::shared dftracer_utils_plugins::shared dftracer_utils_domains::shared
                dftracer_utils_dataframe::shared)

    # Create aliases
    add_library(dftracer_utils::shared ALIAS dftracer_utils_shared)
    add_library(dftracer_utils ALIAS dftracer_utils_shared)
    add_library(dftracer::utils ALIAS dftracer_utils_shared)
    add_library(dftracer_utils::dftracer_utils ALIAS dftracer_utils_shared)

    # Export the interface library
    install(TARGETS dftracer_utils_shared EXPORT dftracer_utilsTargets)
  endif()

  if(DFTRACER_UTILS_BUILD_STATIC)
    add_library(dftracer_utils_static INTERFACE)
    target_link_libraries(
      dftracer_utils_static
      INTERFACE dftracer_utils_runtime::static dftracer_utils_comm::static
                dftracer_utils_store::static
                dftracer_utils_fileio::static dftracer_utils_trace::static dftracer_utils_plugins::static dftracer_utils_domains::static
                dftracer_utils_dataframe::static)

    # Create aliases
    add_library(dftracer_utils::static ALIAS dftracer_utils_static)

    # If shared is not built, create default aliases
    if(NOT DFTRACER_UTILS_BUILD_SHARED)
      add_library(dftracer_utils ALIAS dftracer_utils_static)
      add_library(dftracer::utils ALIAS dftracer_utils_static)
      add_library(dftracer_utils::dftracer_utils ALIAS dftracer_utils_static)
    endif()

    # Export the interface library
    install(TARGETS dftracer_utils_static EXPORT dftracer_utilsTargets)
  endif()
endif()

# Create unified package config for dftracer_utils
if(DFTRACER_UTILS_BUILD_SHARED)
  set(DFTRACER_UTILS_PREFERRED_TYPE "shared")
elseif(DFTRACER_UTILS_BUILD_STATIC)
  set(DFTRACER_UTILS_PREFERRED_TYPE "static")
endif()

if(DFTRACER_UTILS_PREFERRED_TYPE)
  # Create the unified CMake Config file programmatically
  set(UNIFIED_CONFIG_CONTENT "")
  string(APPEND UNIFIED_CONFIG_CONTENT "@PACKAGE_INIT@\n\n")
  string(APPEND UNIFIED_CONFIG_CONTENT "include(CMakeFindDependencyMacro)\n\n")
  if(NOT DFTRACER_UTILS_SINGLE_LIBRARY)
    string(APPEND UNIFIED_CONFIG_CONTENT "# Find memory, dstd, common, coro, runtime, comm, store, fileio, trace, plugins, domains and dataframe libraries\n")
    string(APPEND UNIFIED_CONFIG_CONTENT "find_dependency(dftracer_utils_memory)\n")
    string(APPEND UNIFIED_CONFIG_CONTENT "find_dependency(dftracer_utils_dstd)\n")
    string(APPEND UNIFIED_CONFIG_CONTENT "find_dependency(dftracer_utils_common)\n")
    string(APPEND UNIFIED_CONFIG_CONTENT "find_dependency(dftracer_utils_coro)\n")
    string(APPEND UNIFIED_CONFIG_CONTENT "find_dependency(dftracer_utils_runtime)\n")
    string(APPEND UNIFIED_CONFIG_CONTENT "find_dependency(dftracer_utils_comm)\n")
    string(APPEND UNIFIED_CONFIG_CONTENT "find_dependency(dftracer_utils_store)\n")
    string(APPEND UNIFIED_CONFIG_CONTENT "find_dependency(dftracer_utils_fileio)\n")
    string(APPEND UNIFIED_CONFIG_CONTENT "find_dependency(dftracer_utils_trace)\n")
    string(APPEND UNIFIED_CONFIG_CONTENT "find_dependency(dftracer_utils_plugins)\n")
    string(APPEND UNIFIED_CONFIG_CONTENT
           "find_dependency(dftracer_utils_domains)\n")
    string(APPEND UNIFIED_CONFIG_CONTENT
           "find_dependency(dftracer_utils_dataframe)\n\n")
  else()
    set(DFTU_SINGLE_PACKAGES simdjson)
    if(DFTRACER_UTILS_BUILD_STATIC)
      list(APPEND DFTU_SINGLE_PACKAGES pcre2 dftracer_utils_deps
           dftracer_utils_zlib libdeflate zstd
           ${DFTU_VECTORSCAN_PACKAGES})
    endif()
    foreach(pkg ${DFTU_SINGLE_PACKAGES})
      bundled_find_dependency(line ${pkg})
      string(APPEND UNIFIED_CONFIG_CONTENT "${line}")
    endforeach()
    string(APPEND UNIFIED_CONFIG_CONTENT "\n")
  endif()
  string(APPEND UNIFIED_CONFIG_CONTENT "# Include the unified targets file\n")
  string(
    APPEND UNIFIED_CONFIG_CONTENT
    "include(\"\${CMAKE_CURRENT_LIST_DIR}/dftracer_utilsTargets.cmake\")\n\n")

  # Add convenient aliases
  string(APPEND UNIFIED_CONFIG_CONTENT "# Create convenient aliases\n")
  if(DFTRACER_UTILS_BUILD_SHARED)
    string(APPEND UNIFIED_CONFIG_CONTENT
           "if(TARGET dftracer_utils::dftracer_utils_shared)\n")
    string(APPEND UNIFIED_CONFIG_CONTENT "  # dftracer_utils::shared\n")
    string(APPEND UNIFIED_CONFIG_CONTENT
           "  if(NOT TARGET dftracer_utils::shared)\n")
    string(
      APPEND
      UNIFIED_CONFIG_CONTENT
      "    add_library(dftracer_utils::shared ALIAS dftracer_utils::dftracer_utils_shared)\n"
    )
    string(APPEND UNIFIED_CONFIG_CONTENT "  endif()\n")
    string(APPEND UNIFIED_CONFIG_CONTENT
           "  # dftracer_utils_shared (without namespace)\n")
    string(APPEND UNIFIED_CONFIG_CONTENT
           "  if(NOT TARGET dftracer_utils_shared)\n")
    string(
      APPEND
      UNIFIED_CONFIG_CONTENT
      "    add_library(dftracer_utils_shared ALIAS dftracer_utils::dftracer_utils_shared)\n"
    )
    string(APPEND UNIFIED_CONFIG_CONTENT "  endif()\n")
    string(APPEND UNIFIED_CONFIG_CONTENT "endif()\n\n")
  endif()

  if(DFTRACER_UTILS_BUILD_STATIC)
    string(APPEND UNIFIED_CONFIG_CONTENT
           "if(TARGET dftracer_utils::dftracer_utils_static)\n")
    string(APPEND UNIFIED_CONFIG_CONTENT "  # dftracer_utils::static\n")
    string(APPEND UNIFIED_CONFIG_CONTENT
           "  if(NOT TARGET dftracer_utils::static)\n")
    string(
      APPEND
      UNIFIED_CONFIG_CONTENT
      "    add_library(dftracer_utils::static ALIAS dftracer_utils::dftracer_utils_static)\n"
    )
    string(APPEND UNIFIED_CONFIG_CONTENT "  endif()\n")
    string(APPEND UNIFIED_CONFIG_CONTENT
           "  # dftracer_utils_static (without namespace)\n")
    string(APPEND UNIFIED_CONFIG_CONTENT
           "  if(NOT TARGET dftracer_utils_static)\n")
    string(
      APPEND
      UNIFIED_CONFIG_CONTENT
      "    add_library(dftracer_utils_static ALIAS dftracer_utils::dftracer_utils_static)\n"
    )
    string(APPEND UNIFIED_CONFIG_CONTENT "  endif()\n")
    string(APPEND UNIFIED_CONFIG_CONTENT "endif()\n\n")
  endif()

  string(APPEND UNIFIED_CONFIG_CONTENT
         "check_required_components(dftracer_utils)\n")

  # Write the config template
  set(UNIFIED_CONFIG_TEMPLATE
      "${CMAKE_CURRENT_BINARY_DIR}/dftracer_utilsConfig.cmake.in")
  file(WRITE ${UNIFIED_CONFIG_TEMPLATE} ${UNIFIED_CONFIG_CONTENT})

  # Configure the config file
  include(CMakePackageConfigHelpers)
  set(UNIFIED_CONFIG_FILE
      "${CMAKE_CURRENT_BINARY_DIR}/dftracer_utilsConfig.cmake")
  configure_package_config_file(
    ${UNIFIED_CONFIG_TEMPLATE} ${UNIFIED_CONFIG_FILE}
    INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/dftracer_utils)

  # Create version file
  set(UNIFIED_VERSION_FILE
      "${CMAKE_CURRENT_BINARY_DIR}/dftracer_utilsConfigVersion.cmake")
  write_basic_package_version_file(
    ${UNIFIED_VERSION_FILE}
    VERSION ${PROJECT_VERSION}
    COMPATIBILITY SameMajorVersion)

  # Install config files
  install(FILES ${UNIFIED_CONFIG_FILE} ${UNIFIED_VERSION_FILE}
          DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/dftracer_utils)

  # Install export targets
  install(
    EXPORT dftracer_utilsTargets
    FILE dftracer_utilsTargets.cmake
    NAMESPACE dftracer_utils::
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/dftracer_utils)

  # Create a unified pkg-config file
  if(DFTRACER_UTILS_SINGLE_LIBRARY)
    set(DFTRACER_UTILS_PKG_CONFIG_REQUIRES "")
    set(DFTRACER_UTILS_PKG_CONFIG_LIBS_PRIVATE "-lpthread")
  else()
    set(DFTRACER_UTILS_PKG_CONFIG_REQUIRES
        "dftracer_utils_runtime dftracer_utils_comm dftracer_utils_store dftracer_utils_fileio dftracer_utils_trace dftracer_utils_plugins dftracer_utils_domains dftracer_utils_dataframe")
    set(DFTRACER_UTILS_PKG_CONFIG_LIBS_PRIVATE "")
  endif()
  create_pkgconfig_file(
    TARGET
    dftracer_utils
    NAME
    dftracer_utils
    VERSION
    ${PROJECT_VERSION}
    DESCRIPTION
    "DFTracer utils library (runtime + domains)"
    URL
    "https://github.com/llnl-asr/dftracer-utils"
    REQUIRES
    "${DFTRACER_UTILS_PKG_CONFIG_REQUIRES}"
    LIBS_PRIVATE
    "${DFTRACER_UTILS_PKG_CONFIG_LIBS_PRIVATE}")

  # ==========================================================================
  # Create variant-specific wrapper configs for dftracer_utils_static and
  # dftracer_utils_shared These allow discovery via
  # "find_package(dftracer_utils_static)" and
  # "find_package(dftracer_utils_shared)"
  # ==========================================================================

  # dftracer_utils_shared wrapper config
  if(DFTRACER_UTILS_BUILD_SHARED)
    set(VARIANT_CONFIG_CONTENT "")
    string(APPEND VARIANT_CONFIG_CONTENT "@PACKAGE_INIT@\n\n")
    string(APPEND VARIANT_CONFIG_CONTENT
           "# dftracer_utils_shared wrapper config\n")
    string(APPEND VARIANT_CONFIG_CONTENT
           "# This simply includes the main dftracer_utils config\n\n")
    string(
      APPEND
      VARIANT_CONFIG_CONTENT
      "include(\${CMAKE_CURRENT_LIST_DIR}/../dftracer_utils/dftracer_utilsConfig.cmake)\n\n"
    )
    string(APPEND VARIANT_CONFIG_CONTENT "# Ensure the target is available\n")
    string(APPEND VARIANT_CONFIG_CONTENT
           "if(NOT TARGET dftracer_utils_shared)\n")
    string(
      APPEND
      VARIANT_CONFIG_CONTENT
      "  message(FATAL_ERROR \"dftracer_utils_shared target not found. Shared library may not have been built.\")\n"
    )
    string(APPEND VARIANT_CONFIG_CONTENT "endif()\n\n")
    string(APPEND VARIANT_CONFIG_CONTENT
           "check_required_components(dftracer_utils_shared)\n")

    set(VARIANT_CONFIG_TEMPLATE
        "${CMAKE_CURRENT_BINARY_DIR}/dftracer_utils_sharedConfig.cmake.in")
    file(WRITE ${VARIANT_CONFIG_TEMPLATE} ${VARIANT_CONFIG_CONTENT})

    set(VARIANT_CONFIG_FILE
        "${CMAKE_CURRENT_BINARY_DIR}/dftracer_utils_sharedConfig.cmake")
    configure_package_config_file(
      ${VARIANT_CONFIG_TEMPLATE} ${VARIANT_CONFIG_FILE}
      INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/dftracer_utils_shared)

    set(VARIANT_VERSION_FILE
        "${CMAKE_CURRENT_BINARY_DIR}/dftracer_utils_sharedConfigVersion.cmake")
    write_basic_package_version_file(
      ${VARIANT_VERSION_FILE}
      VERSION ${PROJECT_VERSION}
      COMPATIBILITY SameMajorVersion)

    install(FILES ${VARIANT_CONFIG_FILE} ${VARIANT_VERSION_FILE}
            DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/dftracer_utils_shared)
  endif()

  # dftracer_utils_static wrapper config
  if(DFTRACER_UTILS_BUILD_STATIC)
    set(VARIANT_CONFIG_CONTENT "")
    string(APPEND VARIANT_CONFIG_CONTENT "@PACKAGE_INIT@\n\n")
    string(APPEND VARIANT_CONFIG_CONTENT
           "# dftracer_utils_static wrapper config\n")
    string(APPEND VARIANT_CONFIG_CONTENT
           "# This simply includes the main dftracer_utils config\n\n")
    string(
      APPEND
      VARIANT_CONFIG_CONTENT
      "include(\${CMAKE_CURRENT_LIST_DIR}/../dftracer_utils/dftracer_utilsConfig.cmake)\n\n"
    )
    string(APPEND VARIANT_CONFIG_CONTENT "# Ensure the target is available\n")
    string(APPEND VARIANT_CONFIG_CONTENT
           "if(NOT TARGET dftracer_utils_static)\n")
    string(
      APPEND
      VARIANT_CONFIG_CONTENT
      "  message(FATAL_ERROR \"dftracer_utils_static target not found. Static library may not have been built.\")\n"
    )
    string(APPEND VARIANT_CONFIG_CONTENT "endif()\n\n")
    string(APPEND VARIANT_CONFIG_CONTENT
           "check_required_components(dftracer_utils_static)\n")

    set(VARIANT_CONFIG_TEMPLATE
        "${CMAKE_CURRENT_BINARY_DIR}/dftracer_utils_staticConfig.cmake.in")
    file(WRITE ${VARIANT_CONFIG_TEMPLATE} ${VARIANT_CONFIG_CONTENT})

    set(VARIANT_CONFIG_FILE
        "${CMAKE_CURRENT_BINARY_DIR}/dftracer_utils_staticConfig.cmake")
    configure_package_config_file(
      ${VARIANT_CONFIG_TEMPLATE} ${VARIANT_CONFIG_FILE}
      INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/dftracer_utils_static)

    set(VARIANT_VERSION_FILE
        "${CMAKE_CURRENT_BINARY_DIR}/dftracer_utils_staticConfigVersion.cmake")
    write_basic_package_version_file(
      ${VARIANT_VERSION_FILE}
      VERSION ${PROJECT_VERSION}
      COMPATIBILITY SameMajorVersion)

    install(FILES ${VARIANT_CONFIG_FILE} ${VARIANT_VERSION_FILE}
            DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/dftracer_utils_static)
  endif()
endif()

# Install headers: <includedir>/dftracer/utils/<subpath>, so a consumer includes
# <dftracer/utils/...>. A wheel sets the includedir to dftracer/include (beside
# dftracer/lib and dftracer/bin), so the same rule serves both.
install(
  DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}/../include/dftracer/utils/
  DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/dftracer/utils
  FILES_MATCHING
  PATTERN "*.h")

install(
  DIRECTORY ${CMAKE_BINARY_DIR}/include/dftracer/utils/
  DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/dftracer/utils
  FILES_MATCHING
  PATTERN "*.h"
  PATTERN "*.hpp")

# ##############################################################################
# Executables
# ##############################################################################

if(DFTRACER_UTILS_BUILD_BINARIES)
  set(DFTRACER_UTILS_BINARIES
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/cli/dftracer_event_count.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/cli/dftracer_validate.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/cli/dftracer_pgzip.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/cli/dftracer_split.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/cli/dftracer_info.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/cli/dftracer_replay.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/cli/dftracer_index.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/cli/dftracer_gen_fake_trace.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/cli/dftracer_stats.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/cli/dftracer_view.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/cli/dftracer_run.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/cli/dftracer_server.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/cli/dftracer_comparator.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/cli/dftracer_gen_dlio_config.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/cli/dftracer_genesis_gen_dist.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/cli/dftracer_plugin.cpp)

  # `dftracer_plugin new` writes its scaffolds from real files under
  # cli/plugin_templates/, embedded into the binary here so the tool never
  # looks for a share directory at run time. The header is regenerated whenever
  # a template file changes.
  set(DFTRACER_UTILS_PLUGIN_TEMPLATE_DIR
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/cli/plugin_templates)
  file(GLOB_RECURSE DFTRACER_UTILS_PLUGIN_TEMPLATE_FILES CONFIGURE_DEPENDS
       "${DFTRACER_UTILS_PLUGIN_TEMPLATE_DIR}/*")
  set(DFTRACER_UTILS_PLUGIN_TEMPLATES_HEADER
      ${CMAKE_BINARY_DIR}/include/dftracer/utils/cli/plugin_templates.h)
  add_custom_command(
    OUTPUT ${DFTRACER_UTILS_PLUGIN_TEMPLATES_HEADER}
    COMMAND
      ${CMAKE_COMMAND} -DTEMPLATE_DIR=${DFTRACER_UTILS_PLUGIN_TEMPLATE_DIR}
      -DOUT=${DFTRACER_UTILS_PLUGIN_TEMPLATES_HEADER} -P
      ${CMAKE_CURRENT_SOURCE_DIR}/../cmake/scripts/gen_plugin_templates.cmake
    DEPENDS ${DFTRACER_UTILS_PLUGIN_TEMPLATE_FILES}
            ${CMAKE_CURRENT_SOURCE_DIR}/../cmake/scripts/gen_plugin_templates.cmake
    COMMENT "Embedding the plugin templates"
    VERBATIM)
  add_custom_target(dftracer_plugin_templates
                    DEPENDS ${DFTRACER_UTILS_PLUGIN_TEMPLATES_HEADER})

  add_library(
    dftracer_utils_cli STATIC
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/cli/cli_args.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/cli/comm_args.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/cli/plugin_info.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/cli/plugin_golden.cpp)
  target_link_libraries(dftracer_utils_cli PUBLIC dftracer_utils)
  target_include_directories(
    dftracer_utils_cli PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/../include
                              ${CMAKE_CURRENT_SOURCE_DIR})
  target_set_warnings(dftracer_utils_cli)
  target_compile_options(dftracer_utils_cli
                         PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>)
  set_target_properties(dftracer_utils_cli PROPERTIES POSITION_INDEPENDENT_CODE
                                                      ON)

  foreach(bin ${DFTRACER_UTILS_BINARIES})
    string(REPLACE ".cpp" "" bin_exec ${bin})
    string(REPLACE "${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/cli/" ""
                   bin_exec ${bin_exec})

    add_executable(${bin_exec} ${bin})
    set_target_properties(
      ${bin_exec} PROPERTIES OUTPUT_NAME "${bin_exec}" RUNTIME_OUTPUT_DIRECTORY
                                                       ${CMAKE_BINARY_DIR}/bin)
    target_add_rpath(${bin_exec})

    # The scaffolds it writes are compiled into it.
    if(bin_exec STREQUAL "dftracer_plugin")
      add_dependencies(${bin_exec} dftracer_plugin_templates)
    endif()

    # Link to unified library (which includes both runtime and domains)
    target_link_libraries(${bin_exec} PRIVATE dftracer_utils dftracer_utils_cli)
    if(TARGET dftracer_utils_global_new)
      target_link_libraries(${bin_exec} PRIVATE dftracer_utils_global_new)
    endif()

    target_include_directories(
      ${bin_exec} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include
                          ${CMAKE_CURRENT_SOURCE_DIR})


    target_set_warnings(${bin_exec})
    target_compile_options(${bin_exec}
                           PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>)

    # Apply coverage flags if enabled
    if(DFTRACER_UTILS_COVERAGE AND CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
      target_compile_options(${bin_exec} PRIVATE --coverage -fprofile-arcs
                                                 -ftest-coverage)
      target_link_libraries(${bin_exec} PRIVATE --coverage)
    endif()

    # Install executable
    install(TARGETS ${bin_exec} RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR})

    # Create Python wrapper for venv/bin that calls the binary in site-packages
    if(SKBUILD)
      create_python_wrapper(${bin_exec})
    endif()
  endforeach()

  # ----------------------------------------------------------------------------
  # Embed the single-file web UI into dftracer_server.
  #
  # The C++ build never requires Node. web/dist/ is git-ignored, so unless it
  # was built locally the embed step falls back to a placeholder page (the
  # /api/v1 REST API works either way). The full standalone UI comes from a
  # prior `npm run build`, the `web-ui` target, or
  # DFTRACER_UTILS_BUILD_WEB_UI=ON (needs npm). The VS Code extension bundles
  # its own copy for portability.
  # ----------------------------------------------------------------------------
  if(TARGET dftracer_server)
    set(DFTRACER_UTILS_WEB_DIR ${CMAKE_CURRENT_SOURCE_DIR}/../web)
    set(DFTRACER_UTILS_WEB_DIST ${DFTRACER_UTILS_WEB_DIR}/dist/index.html)
    set(DFTRACER_UTILS_WEB_GENERATED
        ${CMAKE_BINARY_DIR}/generated/dftracer_web_assets.cpp)
    set(DFTRACER_UTILS_API_DIST ${DFTRACER_UTILS_WEB_DIR}/dist/api.html)
    set(DFTRACER_UTILS_API_GENERATED
        ${CMAKE_BINARY_DIR}/generated/dftracer_api_assets.cpp)
    set(DFTRACER_UTILS_EMBED_SCRIPT
        ${CMAKE_CURRENT_SOURCE_DIR}/../cmake/scripts/embed_asset.cmake)

    find_program(NPM_EXECUTABLE npm)
    option(DFTRACER_UTILS_BUILD_WEB_UI
           "Rebuild the web UI with npm during the build (needs Node/npm)" OFF)

    if(NPM_EXECUTABLE)
      add_custom_target(
        web-ui
        COMMAND ${NPM_EXECUTABLE} install
        COMMAND ${NPM_EXECUTABLE} run build
        WORKING_DIRECTORY ${DFTRACER_UTILS_WEB_DIR}
        COMMENT "Building DFTracer web UI (web/dist/index.html)"
        VERBATIM)
    endif()

    set(_embed_deps ${DFTRACER_UTILS_EMBED_SCRIPT})
    if(DFTRACER_UTILS_BUILD_WEB_UI AND NPM_EXECUTABLE)
      add_custom_command(
        OUTPUT ${DFTRACER_UTILS_WEB_DIST}
        COMMAND ${NPM_EXECUTABLE} install
        COMMAND ${NPM_EXECUTABLE} run build
        WORKING_DIRECTORY ${DFTRACER_UTILS_WEB_DIR}
        COMMENT "Building DFTracer web UI (web/dist/index.html)"
        VERBATIM)
      list(APPEND _embed_deps ${DFTRACER_UTILS_WEB_DIST})
    elseif(EXISTS ${DFTRACER_UTILS_WEB_DIST})
      list(APPEND _embed_deps ${DFTRACER_UTILS_WEB_DIST})
    else()
      # Reconfigure once web/dist appears, so a later `npm run build` replaces
      # the placeholder without a manual cmake rerun.
      set_property(
        DIRECTORY
        APPEND
        PROPERTY CMAKE_CONFIGURE_DEPENDS ${DFTRACER_UTILS_WEB_DIR})
    endif()

    add_custom_command(
      OUTPUT ${DFTRACER_UTILS_WEB_GENERATED}
      COMMAND ${CMAKE_COMMAND} -DINPUT=${DFTRACER_UTILS_WEB_DIST}
              -DOUTPUT=${DFTRACER_UTILS_WEB_GENERATED} -P ${DFTRACER_UTILS_EMBED_SCRIPT}
      DEPENDS ${_embed_deps}
      COMMENT "Embedding web UI into dftracer_server"
      VERBATIM)

    set(_api_embed_deps ${DFTRACER_UTILS_EMBED_SCRIPT})
    if(EXISTS ${DFTRACER_UTILS_API_DIST})
      list(APPEND _api_embed_deps ${DFTRACER_UTILS_API_DIST})
    endif()
    add_custom_command(
      OUTPUT ${DFTRACER_UTILS_API_GENERATED}
      COMMAND
        ${CMAKE_COMMAND} -DINPUT=${DFTRACER_UTILS_API_DIST}
        -DOUTPUT=${DFTRACER_UTILS_API_GENERATED} -DFUNC=viz_api_page_html
        -DVAR=VIZ_API_PAGE_HTML -P ${DFTRACER_UTILS_EMBED_SCRIPT}
      DEPENDS ${_api_embed_deps}
      COMMENT "Embedding API explorer page into dftracer_server"
      VERBATIM)

    target_sources(
      dftracer_server
      PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/domains/server/viz/ui.cpp
              ${DFTRACER_UTILS_WEB_GENERATED} ${DFTRACER_UTILS_API_GENERATED})
  endif()
endif()

# ##############################################################################
# API Examples (optional)
# ##############################################################################

option(DFTRACER_UTILS_BUILD_EXAMPLES "Build API examples"
       ${DFTRACER_UTILS_TESTS})

if(DFTRACER_UTILS_BUILD_EXAMPLES)
  set(DFTRACER_UTILS_EXAMPLES
      ${CMAKE_CURRENT_SOURCE_DIR}/../examples/view_containment_example.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../examples/comm/comm_basics.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../examples/comm/comm_fault.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../examples/comm/comm_rank_report.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../examples/aggregation/aggregation_busy_cell.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../examples/aggregation/aggregation_busy_time.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../examples/aggregation/aggregation_counter_trace.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../examples/aggregation/aggregation_custom_fold.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../examples/aggregation/aggregation_field_exprs.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../examples/aggregation/aggregation_group_by.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../examples/aggregation/aggregation_numeric_args.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../examples/aggregation/aggregation_time_bucket.cpp)

  foreach(example ${DFTRACER_UTILS_EXAMPLES})
    get_filename_component(example_name ${example} NAME_WE)

    add_executable(${example_name} ${example})
    set_target_properties(${example_name} PROPERTIES OUTPUT_NAME
                                                     "${example_name}")
    target_add_rpath(${example_name})
    target_link_libraries(${example_name} PRIVATE dftracer_utils)

    target_include_directories(${example_name}
                               PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)


    target_set_warnings(${example_name})

    # Apply coverage flags if enabled
    if(DFTRACER_UTILS_COVERAGE AND CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
      target_compile_options(${example_name} PRIVATE --coverage -fprofile-arcs
                                                     -ftest-coverage)
      target_link_libraries(${example_name} PRIVATE --coverage)
    endif()
  endforeach()

  add_subdirectory(${CMAKE_CURRENT_SOURCE_DIR}/../examples/plugins
                   ${CMAKE_BINARY_DIR}/examples/plugins)
endif()

# Standalone benchmarks (manual; excluded from ctest/CI by default).
option(DFTRACER_UTILS_BUILD_BENCHMARKS "Build standalone benchmarks" OFF)

if(DFTRACER_UTILS_BUILD_BENCHMARKS)
  set(DFTRACER_UTILS_BENCHMARKS
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/member_cache_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/dataframe_parallel_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/view_api_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/view_batch_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/gzip_line_writer_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/gzip_crc_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/index_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/fold_read_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/duql_eval_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/duql_mask_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/prefilter_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/window_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/group_transform_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/frame_index_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/tz_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/memory_attribution_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/counter_contention_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/heap_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/coro_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/channel_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/fs_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/io_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/pool_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/string_intern_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/hash_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/fmt_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/log_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/quantile_store_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/pressure_read_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/slice_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/spill_harness.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/ring_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/store_bench.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/yaml_read_bench.cpp)

  foreach(bench ${DFTRACER_UTILS_BENCHMARKS})
    get_filename_component(bench_name ${bench} NAME_WE)
    add_executable(${bench_name} ${bench})
    if(DFTRACER_UTILS_HAVE_IO_URING)
      target_compile_definitions(${bench_name} PRIVATE DFTRACER_UTILS_HAVE_IO_URING)
    endif()
    target_add_rpath(${bench_name})
    target_link_libraries(${bench_name} PRIVATE dftracer_utils)
    target_include_directories(
      ${bench_name} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include
                            ${CMAKE_CURRENT_SOURCE_DIR}
                            ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks
                            ${CMAKE_CURRENT_SOURCE_DIR}/../tests)
    target_set_warnings(${bench_name})
  endforeach()

  target_link_libraries(gzip_crc_bench PRIVATE dftracer::zlib)
  target_link_libraries(slice_bench PRIVATE ${DFTRACER_UTILS_ARROW_TARGET})

  # `--smoke` runs one tiny case. ctest sees these only when
  # DFTRACER_UTILS_TESTS is ON, which the `bench` preset sets.
  if(DFTRACER_UTILS_TESTS)
    enable_testing()
    foreach(bench
            view_api_bench
            view_batch_bench
            index_bench
            fold_read_bench
            duql_eval_bench
            group_transform_bench
            frame_index_bench
            tz_bench)
      add_test(NAME ${bench}_smoke COMMAND ${bench} --smoke)
      set_tests_properties(${bench}_smoke PROPERTIES LABELS bench_smoke)
    endforeach()

    add_test(NAME bench_smoke/memory_attribution
             COMMAND memory_attribution_bench --smoke)
    set_tests_properties(bench_smoke/memory_attribution PROPERTIES LABELS
                                                                   bench_smoke)

    add_test(NAME bench_smoke/counter_contention
             COMMAND counter_contention_bench --smoke)
    set_tests_properties(bench_smoke/counter_contention PROPERTIES LABELS
                                                                   bench_smoke)

    add_test(NAME bench_smoke/heap COMMAND heap_bench --smoke)
    set_tests_properties(bench_smoke/heap PROPERTIES LABELS bench_smoke)

    add_test(NAME bench_smoke/coro COMMAND coro_bench --smoke)
    add_test(NAME bench_smoke/channel COMMAND channel_bench --smoke)
    add_test(NAME bench_smoke/fs COMMAND fs_bench --smoke)
    add_test(NAME bench_smoke/pool COMMAND pool_bench --smoke)
    add_test(NAME bench_smoke/io COMMAND io_bench --smoke)
    set_tests_properties(
      bench_smoke/coro bench_smoke/channel bench_smoke/fs bench_smoke/pool
      bench_smoke/io PROPERTIES LABELS bench_smoke)

    add_test(NAME bench_smoke/fmt COMMAND fmt_bench --smoke)
    set_tests_properties(bench_smoke/fmt PROPERTIES LABELS bench_smoke)

    add_test(NAME bench_smoke/log COMMAND log_bench --smoke)
    set_tests_properties(bench_smoke/log PROPERTIES LABELS bench_smoke)

    add_test(NAME bench_smoke/string_intern COMMAND string_intern_bench --smoke)
    set_tests_properties(bench_smoke/string_intern PROPERTIES LABELS bench_smoke)

    add_test(NAME bench_smoke/slice COMMAND slice_bench --smoke)
    set_tests_properties(bench_smoke/slice PROPERTIES LABELS bench_smoke)

    add_test(NAME bench_smoke/spill_harness COMMAND spill_harness --smoke)
    set_tests_properties(bench_smoke/spill_harness PROPERTIES LABELS
                                                              bench_smoke)

    add_test(NAME bench_smoke/pressure_read COMMAND pressure_read_bench --smoke)
    set_tests_properties(bench_smoke/pressure_read PROPERTIES LABELS
                                                              bench_smoke)

    add_test(NAME bench_smoke/store COMMAND store_bench --smoke)
    set_tests_properties(bench_smoke/store PROPERTIES LABELS bench_smoke)

    add_test(NAME bench_smoke/yaml_read COMMAND yaml_read_bench --smoke)
    set_tests_properties(bench_smoke/yaml_read PROPERTIES LABELS bench_smoke)

    add_executable(memory_probe_test
                   ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks/memory_probe_test.cpp)
    target_include_directories(memory_probe_test
                               PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../benchmarks)
    target_set_warnings(memory_probe_test)
    add_test(NAME bench_smoke/memory_probe COMMAND memory_probe_test)
    set_tests_properties(bench_smoke/memory_probe PROPERTIES LABELS
                                                            bench_smoke)

    # Each smoke run also runs the memory exit check, so a benchmark that ends
    # with a live pool, a store still open or a runtime not stopped fails the
    # process that ran it.
    set_tests_properties(
      view_api_bench_smoke view_batch_bench_smoke index_bench_smoke
      fold_read_bench_smoke duql_eval_bench_smoke group_transform_bench_smoke
      frame_index_bench_smoke tz_bench_smoke
      bench_smoke/memory_attribution bench_smoke/counter_contention
      bench_smoke/heap bench_smoke/coro bench_smoke/channel bench_smoke/fs
      bench_smoke/pool bench_smoke/io bench_smoke/fmt bench_smoke/log
      bench_smoke/string_intern bench_smoke/slice bench_smoke/spill_harness
      bench_smoke/pressure_read bench_smoke/store bench_smoke/yaml_read
      bench_smoke/memory_probe
      PROPERTIES ENVIRONMENT "DFTRACER_UTILS_MEMORY_EXIT_CHECK=1")
  endif()
endif()

# ##############################################################################
# Python binding
# ##############################################################################

if(CMAKE_VERSION VERSION_LESS 3.18)
  set(DEV_MODULE Development)
else()
  set(DEV_MODULE Development.Module)
endif()

find_package(
  Python 3.10
  COMPONENTS Interpreter ${DEV_MODULE}
  OPTIONAL_COMPONENTS Development.SABIModule)

if(DFTRACER_UTILS_BUILD_PYTHON)
  if(NOT Python_FOUND)
    message(
      FATAL_ERROR "Python was not found, but DFTRACER_UTILS_BUILD_PYTHON is ON")
  endif()

  if(NOT DFTRACER_UTILS_BUILD_SHARED)
    message(
      FATAL_ERROR
        "Python bindings require shared library build (DFTRACER_UTILS_BUILD_SHARED must be ON)"
    )
  endif()

  dftracer_utils_ok("Building Python bindings")

  # Python C API binding sources
  python_add_library(
    dftracer_utils_ext
    MODULE
    WITH_SOABI
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/module.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/core/errors.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/core/errors.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/core/call.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/core/api.def
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/core/api_methods.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/index/indexer.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/index/indexer.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/index/index.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/index/index.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/trace/distribution.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/trace/distribution.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/series.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/series.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/series_detail.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/series/arith.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/series/accessor.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/series/api.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/series/window.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/series/stats.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/series/reduce.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/series/string.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/series/arrow.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/series/arrow_stream.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/series/convert.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/series/typed.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/dataframe.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/dataframe.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/lazyframe.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/lazyframe.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/columnar_eval.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/columnar_eval.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/udf_python.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/udf_python.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/core/scalar_helpers.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/agg_helpers.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/index/batch_indexer.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/index/batch_indexer.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/trace/trace_viewer.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/trace/trace_viewer.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/trace/table_codec.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/trace/table_codec.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/trace/trace_writer.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/trace/trace_writer.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/plugins/plugin_host.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/op_runner.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/ops.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/frame/ops.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/plugins/plugin_host.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/runtime/runtime.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/runtime/runtime.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/formats/bind.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/formats/bind.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/formats/emit.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/formats/format.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/formats/mutable_value.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/formats/mutable_value.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/formats/records.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/formats/records.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/formats/text_source.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/formats/text_source.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/formats/value.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/formats/value.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/formats/writer.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/formats/writer.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/store/store.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/store/store.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/runtime/task_handle.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/runtime/task_handle.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/core/arrow_batch_capsule.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/core/arrow_batch_capsule.h
       ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/core/arrow_helpers.cpp
       ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/core/arrow_helpers.h
       ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/core/arrow_stream_capsule.cpp
       ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/core/arrow_stream_capsule.h
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/trace/streaming_iterator.cpp
      ${CMAKE_CURRENT_SOURCE_DIR}/dftracer/utils/python/trace/streaming_iterator.h)

  # Link to unified library to test if this fixes the bus error
  target_link_libraries(dftracer_utils_ext PRIVATE dftracer_utils::shared)
  target_set_warnings(dftracer_utils_ext)

  target_link_libraries(dftracer_utils_ext PRIVATE dftracer_utils_arrow::shared)

  if(DFTRACER_UTILS_COVERAGE AND CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(dftracer_utils_ext PRIVATE --coverage)
    target_link_options(dftracer_utils_ext PRIVATE --coverage)
  endif()

  set_target_properties(
    dftracer_utils_ext PROPERTIES LIBRARY_OUTPUT_DIRECTORY
                                  "${CMAKE_BINARY_DIR}/dftracer/utils")

  # The package layout: a wheel or an editable install, never a plain `cmake
  # --install`, whose prefix nothing on sys.path reads.
  if(SKBUILD)
    install(TARGETS dftracer_utils_ext LIBRARY DESTINATION "dftracer/utils")

    # Editable installs place the .so in site-packages but serve .py files from
    # the source tree via .pth redirect. Install the .pyi stub next to the .so
    # so sphinx-autodoc-typehints and IDEs can find it. (Production wheels
    # already include these via wheel.packages.)
    install(
      FILES "${CMAKE_SOURCE_DIR}/python/dftracer/utils/dftracer_utils_ext.pyi"
            "${CMAKE_SOURCE_DIR}/python/dftracer/utils/py.typed"
      DESTINATION "dftracer/utils")
  endif()

endif()
