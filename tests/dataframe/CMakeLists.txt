# SPDX-License-Identifier: MIT
# ##############################################################################
# DataFrame Library Tests
# ##############################################################################

set(DATAFRAME_TEST_SOURCES test_mask.cpp test_series.cpp test_series_math_bitwise.cpp test_methods.cpp
                           test_types_compute.cpp test_large_types_compute.cpp
                           test_types_matrix.cpp test_types_tail.cpp
                           test_types_lazy.cpp
                           test_types_windowed.cpp test_types_reshape.cpp
                           test_field.cpp test_op_registry.cpp test_op_parity.cpp test_op_peak_memory.cpp
                           test_lazyframe.cpp test_join.cpp test_concat.cpp test_lazy_frame_ops.cpp
                           test_lazyframe_abi.cpp test_drop_rename_by_name.cpp test_lazy_ops.cpp test_lazy_plan.cpp test_lazy_finished_steps.cpp test_source_hooks.cpp test_run_first.cpp test_spill.cpp test_native_frame.cpp test_native_frame_alignment.cpp test_frame_buffers.cpp test_join_spill.cpp test_agg_state.cpp
                           test_agg_extended_ops.cpp test_sketch_quantile.cpp
                           test_expr_string.cpp test_expr_string_ops.cpp test_expr_duql.cpp test_filter_duql.cpp
                           test_expr_infer_type.cpp test_column_op_types.cpp
                           test_type_parameter_propagation.cpp
                           test_lazyframe_output_schema.cpp
                           test_node_registry.cpp
                           test_morsel_ordering.cpp
                           test_order.cpp test_sort_nulls.cpp test_value_ids_parallel.cpp test_frame_window.cpp test_output_morsels.cpp
                           test_frame_gap_fill.cpp test_frame_asof.cpp test_lazy_asof_interval.cpp
                           test_frame_ops.cpp test_frame_index.cpp test_series_index.cpp test_label_lookup.cpp test_reindex.cpp test_reduce_types.cpp
                           test_count_nulls.cpp test_set_union.cpp test_cast_pairs.cpp
                           test_filter_columns.cpp test_rank_pct.cpp test_rank_nan.cpp test_cut_flags.cpp test_fillna_bool_string.cpp test_cast_followups.cpp test_nan_missing.cpp
                           test_where_null.cpp test_constant_column.cpp
                           test_variance_stable.cpp
                           test_covariance_stable.cpp
                           test_join_null_keys.cpp test_join_contract.cpp
                           test_concat_large_string.cpp test_concat_nested.cpp test_nested_chunk_join.cpp
                           test_nested_take_where.cpp test_nested_view.cpp
                           test_groupby_scale.cpp test_group_kept.cpp test_cap_gaps.cpp
                           test_group_by_memory.cpp test_dictionary_few_rows.cpp
                           test_group_hot_key.cpp test_duplicated_memory.cpp
                           test_group_transform_unknown_types.cpp test_group_transform_index.cpp
                           test_float16_transforms.cpp
                           test_float_keys.cpp
                           test_string_simd.cpp test_string_match.cpp test_expr_string_methods.cpp
                           test_concat_text.cpp test_concat_edge_types.cpp test_struct_concat_by_name.cpp
                           test_concat_nested_plans.cpp
                           test_rest_column.cpp
                           test_string_view.cpp
                           test_c_api_buffers.cpp
                           test_groupby_string_encodings.cpp
                           test_kernels_keep_layouts.cpp
                           test_parallel_region.cpp
                           test_shared_series_threads.cpp
                           test_collect_concat.cpp
                           test_slice_views.cpp
                           test_chunked_columns.cpp
                           test_collect_spill.cpp
                           test_spill_external.cpp
                           test_sort_room.cpp
                           test_eval_inputs_in_place.cpp
                           test_distinct_on_ids.cpp
                           test_hash_arena.cpp
                           test_governor.cpp
                           test_ddsketch.cpp test_distinct_sketch.cpp
                           test_field_stat.cpp test_log2_histogram.cpp
                           test_validate.cpp test_reader_probe.cpp
                           test_plugin_frame.cpp test_udf_adapter.cpp
                           test_timestamp_histogram.cpp test_tz.cpp
                           test_tz_kernels.cpp)
# They read counters that exist only when DFTRACER_UTILS_TEST_PROBES is ON.
if(DFTRACER_UTILS_TEST_PROBES)
  list(APPEND DATAFRAME_TEST_SOURCES test_group_windows.cpp test_group_op.cpp
                                     test_group_dynamic.cpp
                                     test_spill_full_disk.cpp)
endif()

foreach(test_file ${DATAFRAME_TEST_SOURCES})
  string(REPLACE ".cpp" "" bin_exec ${test_file})
  string(REPLACE "/" "_" target_name "dataframe_${bin_exec}")

  add_executable(${target_name} ${test_file})
  target_include_directories(${target_name} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/..)
  target_link_libraries(${target_name} PRIVATE doctest::doctest dftracer_utils testing_utilities)
  # Some tests include internal SIMD kernel headers (e.g. kernels/sort.h ->
  # hwy/contrib/sort/vqsort.h). The dataframe library links Highway PRIVATE, so
  # its include dir is not propagated to consumers; bring it in for the tests
  # that include those headers directly. Add only the include path: the Highway
  # libraries are already provided through the dataframe library's link, so
  # relinking them here put libhwy.a on the command twice.
  if(TARGET hwy)
    target_include_directories(${target_name} SYSTEM PRIVATE
                               $<TARGET_PROPERTY:hwy,INTERFACE_INCLUDE_DIRECTORIES>)
  endif()
  if(TARGET hwy_contrib)
    target_include_directories(${target_name} SYSTEM PRIVATE
                               $<TARGET_PROPERTY:hwy_contrib,INTERFACE_INCLUDE_DIRECTORIES>)
  endif()
  target_set_warnings(${target_name})
  target_enable_coroutine(${target_name})

  set_target_properties(${target_name} PROPERTIES OUTPUT_NAME ${bin_exec})

  if(DFTRACER_UTILS_COVERAGE AND CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(${target_name} PRIVATE --coverage -fprofile-arcs
                                                   -ftest-coverage)
    target_link_libraries(${target_name} PRIVATE --coverage)
  endif()

  set(test_working_directory
      "${CMAKE_CURRENT_BINARY_DIR}/workdirs/${target_name}")
  file(MAKE_DIRECTORY "${test_working_directory}")

  # These run in parts, below.
  set(cap_sweeps test_group_kept test_cap_gaps test_group_dynamic test_group_op)
  # The slowest cases of test_join_spill run beside the others, since they are
  # too slow under a sanitizer for one time limit. They need the test probes.
  set(slow_cases)
  if(bin_exec STREQUAL "test_join_spill" AND DFTRACER_UTILS_TEST_PROBES)
    set(slow_cases "a nest block by block under*" "a nest of mostly null text*"
                   "a spilled join equals the nested loop*"
                   "one key that most rows of both sides*"
                   "a spilled join in order under*")
  elseif(bin_exec STREQUAL "test_group_windows")
    set(slow_cases "views folded by window equal a flat copy*"
                   "a cap that refuses the flat copy still*")
  endif()
  # The cases that check how much memory is live run serially, since the thread
  # that polls it gets too little CPU under a parallel run. Temp files are
  # compressed on a network file system, so they hold with those too.
  set(peak_cases)
  if(bin_exec STREQUAL "test_spill")
    set(peak_cases "partitions keep no buffer*" "an open compressed file*")
  elseif(bin_exec STREQUAL "test_join_spill")
    set(peak_cases "a nest over very many keys*" "a nest sizes the rows*"
                   "a nest holds a list*" "a spilled join in order shares*"
                   "a join counts the build index*" "a nest of undeclared*"
                   "a skewed anti join*")
  elseif(bin_exec STREQUAL "test_frame_window")
    set(peak_cases "window - one large partition*" "window - a stream dropped*"
                   "window - a wide value that*" "window - hundreds of results*")
  elseif(bin_exec STREQUAL "test_governor")
    set(peak_cases "the rows a refused unique spools*" "one budget covers*")
  elseif(bin_exec STREQUAL "test_lazy_finished_steps")
    set(peak_cases "unique and head_by drop their keys*")
  endif()
  # Too slow under a sanitizer for one time limit.
  set(split_spill OFF)
  if(bin_exec STREQUAL "test_spill"
     AND (DFTRACER_UTILS_ENABLE_TSAN OR DFTRACER_UTILS_ENABLE_ASAN
          OR DFTRACER_UTILS_ENABLE_UBSAN))
    set(split_spill ON)
  endif()
  if(NOT bin_exec IN_LIST cap_sweeps)
    set(not_here ${slow_cases} ${peak_cases})
    list(JOIN not_here "," not_here)
    if(not_here)
      set(not_here "--test-case-exclude=${not_here}")
    endif()
    if(split_spill)
      add_test_parts(dataframe/${bin_exec} ${target_name} "14;15;17"
                     FILTER "${not_here}")
    else()
      add_test(NAME dataframe/${bin_exec} COMMAND ${target_name} ${not_here})
      set_tests_properties(dataframe/${bin_exec} PROPERTIES
                           WORKING_DIRECTORY "${test_working_directory}")
    endif()
  endif()
  if(peak_cases)
    list(JOIN peak_cases "," peak_filter)
    set(compressed_filter "${peak_filter}")
    if(bin_exec STREQUAL "test_spill")
      set(compressed_filter "*")
    endif()
    set(peak_compression off)
    set(compressed_compression on)
    foreach(mode IN ITEMS peak compressed)
      set(mode_name dataframe/${bin_exec}_${mode})
      set(compression "DFTRACER_UTILS_SPILL_COMPRESS=${${mode}_compression}")
      if(split_spill AND mode STREQUAL "compressed")
        add_test_parts(${mode_name} ${target_name} "16;17;19"
                       PROPERTIES RUN_SERIAL TRUE ENVIRONMENT "${compression}")
        continue()
      endif()
      add_test(NAME ${mode_name} COMMAND ${target_name}
                                         "--test-case=${${mode}_filter}")
      set(mode_dir "${test_working_directory}/${mode}")
      file(MAKE_DIRECTORY "${mode_dir}")
      set_tests_properties(${mode_name} PROPERTIES WORKING_DIRECTORY "${mode_dir}"
                           RUN_SERIAL TRUE ENVIRONMENT "${compression}")
    endforeach()
  endif()
  set(part 0)
  foreach(slow_case IN LISTS slow_cases)
    set(part_name dataframe/${bin_exec}_part${part})
    add_test(NAME ${part_name} COMMAND ${target_name} "--test-case=${slow_case}")
    set(part_dir "${test_working_directory}/part${part}")
    file(MAKE_DIRECTORY "${part_dir}")
    set_tests_properties(${part_name} PROPERTIES WORKING_DIRECTORY "${part_dir}")
    math(EXPR part "${part} + 1")
  endforeach()
  if(bin_exec STREQUAL "test_tz" OR bin_exec STREQUAL "test_tz_kernels")
    target_compile_definitions(
      ${target_name} PRIVATE
      DFTRACER_UTILS_TZ_DATA_DIR="${CMAKE_CURRENT_SOURCE_DIR}/data/tz")
  endif()
  # 1.2M rows folded per case on every thread count, which is slower still
  # under coverage.
  if(bin_exec STREQUAL "test_groupby_scale")
    set(scale_timeout 900)
    if(DFTRACER_UTILS_COVERAGE OR DFTRACER_UTILS_ENABLE_TSAN
       OR DFTRACER_UTILS_ENABLE_ASAN)
      set(scale_timeout 1800)
    endif()
    set_tests_properties(dataframe/${bin_exec} PROPERTIES TIMEOUT ${scale_timeout})
  endif()
  # Runs every op in a child process at several budgets.
  # It is CPU-bound and reads peak memory, so it runs serially.
  # Under the full suite it can time out.
  if(bin_exec STREQUAL "test_op_peak_memory")
    set(peak_timeout 300)
    if(DFTRACER_UTILS_COVERAGE OR DFTRACER_UTILS_ENABLE_TSAN
       OR DFTRACER_UTILS_ENABLE_ASAN)
      set(peak_timeout 900)
    endif()
    set_tests_properties(dataframe/${bin_exec} PROPERTIES TIMEOUT ${peak_timeout}
                                                          RUN_SERIAL TRUE)
  endif()
  # They sweep hard caps over ops of hundreds of MiB, too slow under a sanitizer
  # for one time limit. Parts run cases in file order, and the last takes all the
  # cases past it. A part_split case runs by subcase, and its last part takes the
  # subcases the others do not name.
  if(bin_exec IN_LIST cap_sweeps)
    if(bin_exec STREQUAL "test_group_kept")
      set(part_firsts 1 11 11 11 12 14 17 17 17 17 18 18 18 18 18 19 19 19 19
                      20 21 21 21 21 22 26 27 28 30 35 37 37 37 37 37 37 37 37
                      38 40 40 40 40 40 40 40 41)
      set(part_lasts 10 11 11 11 13 16 17 17 17 17 18 18 18 18 18 19 19 19 19
                     20 21 21 21 21 25 26 27 29 34 36 37 37 37 37 37 37 37 37
                     39 40 40 40 40 40 40 40 100000)
      set(part_split 11 17 18 19 21 37 40)
      set(keys_a "spread and unique keys")
      set(keys_b "short range and spread integer keys")
      set(rooms_a "rooms from the first step")
      set(rooms_b "rooms from the second step")
      set(rooms_c "rooms from the third step")
      set(rooms_d "rooms from the fourth step")
      set(window_a "a tumbling window")
      set(window_b "sliding windows")
      set(lower_a "the length of each value")
      set(lower_b "the last value")
      set(ops_a "wrap of tabs")
      set(ops_b "json of control bytes")
      set(ops_c "split and an empty replace")
      set(part_subcases
          "--subcase=${keys_a}"
          "--subcase=${keys_b}"
          "--subcase-exclude=${keys_a},${keys_b}"
          "--subcase=${rooms_a}"
          "--subcase=${rooms_b}"
          "--subcase=${rooms_c}"
          "--subcase-exclude=${rooms_a},${rooms_b},${rooms_c}"
          "--subcase=${window_a}"
          "--subcase=${window_b},${rooms_a}"
          "--subcase=${window_b},${rooms_b}"
          "--subcase=${window_b},${rooms_c}"
          "--subcase-exclude=${window_a},${rooms_a},${rooms_b},${rooms_c}"
          "--subcase=${rooms_a}"
          "--subcase=${rooms_b}"
          "--subcase=${rooms_c}"
          "--subcase-exclude=${rooms_a},${rooms_b},${rooms_c}"
          "--subcase=${rooms_a}"
          "--subcase=${rooms_b}"
          "--subcase=${rooms_c}"
          "--subcase-exclude=${rooms_a},${rooms_b},${rooms_c}"
          "--subcase=${lower_a},${rooms_a}"
          "--subcase=${lower_a},${rooms_b}"
          "--subcase=${lower_a},${rooms_c}"
          "--subcase=${lower_a},${rooms_d}"
          "--subcase=${lower_b},${rooms_a}"
          "--subcase=${lower_b},${rooms_b}"
          "--subcase=${lower_b},${rooms_c}"
          "--subcase-exclude=${lower_a},${rooms_a},${rooms_b},${rooms_c}"
          "--subcase=${ops_a},${rooms_a}"
          "--subcase=${ops_a},${rooms_b}"
          "--subcase=${ops_a},${rooms_c}"
          "--subcase=${ops_a},${rooms_d}"
          "--subcase=${ops_b}"
          "--subcase=${ops_c}"
          "--subcase-exclude=${ops_a},${ops_b},${ops_c}")
    elseif(bin_exec STREQUAL "test_group_op")
      set(part_firsts 1 10 11 12 13 15 16 19 21 23 39)
      set(part_lasts 9 10 11 12 14 15 18 20 22 38 100000)
      set(part_split)
    elseif(bin_exec STREQUAL "test_group_dynamic")
      set(part_firsts 1 1 2 6 12 12 13)
      set(part_lasts 1 1 5 11 12 12 100000)
      set(part_split 1 12)
      set(rows_a "rows with no nulls")
      set(times_a "null times")
      set(part_subcases "--subcase=${rows_a}" "--subcase-exclude=${rows_a}"
                        "--subcase=${times_a}" "--subcase-exclude=${times_a}")
    else()
      set(part_firsts 1 5 6 7 15 17 17 18)
      set(part_lasts 4 5 6 14 16 17 17 100000)
      set(part_split 17)
      set(rooms_a "rooms from 32 MiB")
      set(part_subcases "--subcase=${rooms_a}" "--subcase-exclude=${rooms_a}")
    endif()
    set(part 0)
    foreach(part_first part_last IN ZIP_LISTS part_firsts part_lasts)
      set(part_args --order-by=file --first=${part_first} --last=${part_last})
      if(bin_exec STREQUAL "test_cap_gaps" AND DFTRACER_UTILS_ENABLE_TSAN)
        list(APPEND part_args --duration=true)
      endif()
      if(part_first IN_LIST part_split)
        list(POP_FRONT part_subcases part_subcase)
        list(APPEND part_args "${part_subcase}")
      endif()
      set(part_name dataframe/${bin_exec}_part${part})
      add_test(NAME ${part_name} COMMAND ${target_name} ${part_args})
      set(part_dir "${test_working_directory}/part${part}")
      file(MAKE_DIRECTORY "${part_dir}")
      set_tests_properties(${part_name} PROPERTIES WORKING_DIRECTORY
                                                   "${part_dir}")
      # Each part sweeps caps of up to a few GiB, so the parts take turns.
      # Those of test_group_op hold a few hundred MiB and read only the heap of
      # their own process, so they need no turn.
      if(NOT bin_exec STREQUAL "test_group_op"
         AND NOT bin_exec STREQUAL "test_group_dynamic")
        set_tests_properties(${part_name} PROPERTIES RESOURCE_LOCK group_kept)
      elseif(bin_exec STREQUAL "test_group_dynamic" AND part EQUAL 2)
        # Cases 2 to 5 read peak memory, as test_group_by_memory below.
        set_tests_properties(${part_name} PROPERTIES RUN_SERIAL TRUE)
      endif()
      if(DFTRACER_UTILS_COVERAGE OR DFTRACER_UTILS_ENABLE_TSAN
         OR DFTRACER_UTILS_ENABLE_ASAN OR DFTRACER_UTILS_ENABLE_UBSAN)
        set_tests_properties(${part_name} PROPERTIES TIMEOUT 1800)
      endif()
      math(EXPR part "${part} + 1")
    endforeach()
  endif()
  # A thread polls live bytes for the peak; under a parallel run it gets too
  # little CPU and misses the peak or reads it too high, so it runs serially.
  if(bin_exec STREQUAL "test_group_by_memory" OR bin_exec STREQUAL "test_dictionary_few_rows"
     OR bin_exec STREQUAL "test_duplicated_memory" OR bin_exec STREQUAL "test_sort_room")
    set_tests_properties(dataframe/${bin_exec} PROPERTIES RUN_SERIAL TRUE)
  endif()
endforeach()

# ##############################################################################
# DFTU_SCALAR_* C macros (guarded #ifndef __cplusplus in c_api.h; needs a C TU)
# ##############################################################################

add_executable(dataframe_test_scalar_macros_c test_scalar_macros_c.c)
target_include_directories(dataframe_test_scalar_macros_c PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/..)
target_link_libraries(dataframe_test_scalar_macros_c PRIVATE dftracer_utils)
target_set_warnings(dataframe_test_scalar_macros_c)
set_target_properties(dataframe_test_scalar_macros_c PROPERTIES OUTPUT_NAME test_scalar_macros_c)
add_test(NAME dataframe/test_scalar_macros_c COMMAND dataframe_test_scalar_macros_c)
