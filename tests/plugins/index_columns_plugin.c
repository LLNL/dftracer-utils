// SPDX-License-Identifier: MIT
/* Test-only plugin registering two index extensions that read typed columns
 * through step_column and no record line:
 *   "index_columns.range": the min and max of the int column "args.v" per
 *     chunk and per file (the extension that index_minmax.range is for lines);
 *   "index_columns.bloom": a bit set of the host's canonical hashes of the
 *     string column "args.s", from hash_series, tagged with the hash version.
 *   "index_columns.name": the same bit set of the column "name".
 *   "index_columns.arg_name": the same bit set of the column "args.name".
 *   "index_columns.never": a flag, per chunk, that the column "dur.sketch" was
 *     passed (a path a record schema marks never_index);
 *   "index_columns.star": takes every path, and keeps a flag per chunk for the
 *     columns "ts", "dur.sketch", "args.tag" and "fhash".
 *   "index_columns.bare": takes the column "args.tag", keeps the same flags
 *     and judges only a leaf on the bare "tag".
 *   "index_columns.lines": takes the column "args.rank" and also the record
 *     lines, and keeps a flag per chunk for the text "mark". It judges any leaf
 *     on "te", "ph" or "rank", one on "code" that has the int64 type, and one
 * on "name" that asks for that text and has the string type.
 *   "index_columns.star_lines": the same with every column.
 *   "index_columns.lines_only": the same with no column.
 * A leaf prunes only when the host says the column has the type each one
 * stored (leaf->type), so the tests also show that the type is filled.
 */

#define DFTRACER_UTILS_TEST_RANGE_VALUE int64_t
#include <plugins/c_api_range_index.h>

enum { BITS = 4096, BLOOM_BYTES = 1 + BITS / 8 };

typedef struct {
    dftu_test_ranges range;
    uint8_t bloom[BLOOM_BYTES];
} builder;

static const dftu_svc_index* g_index;
static const char* const RANGE_COLUMNS[] = {"args.v", NULL};
static const char* const BLOOM_COLUMNS[] = {"args.s", NULL};
static const char* const NAME_COLUMNS[] = {"name", NULL};
static const char* const ARG_NAME_COLUMNS[] = {"args.name", NULL};
static const char* const NEVER_COLUMNS[] = {"dur.sketch", NULL};
static const char* const STAR_COLUMNS[] = {"*", NULL};
static dftu_index_extension g_never;
static const char* const TAG_COLUMNS[] = {"args.tag", NULL};
static dftu_index_extension g_star;
static dftu_index_extension g_bare;
static dftu_index_extension g_range;
static dftu_index_extension g_bloom;
static dftu_index_extension g_name;
static dftu_index_extension g_arg_name;
static const char* const RANK_COLUMNS[] = {"args.rank", NULL};
static dftu_index_extension g_lines;
static dftu_index_extension g_star_lines;
static dftu_index_extension g_lines_only;

static dftu_status make_builder(dftu_ctx* ctx, void* self, void** out) {
    (void)self;
    const dftu_status st = dftu_test_calloc(ctx, sizeof(builder), out);
    if (st < 0) return st;
    ((builder*)*out)->bloom[0] = (uint8_t)g_index->hash_version;
    return DFTU_OK;
}

static dftu_status range_column(dftu_ctx* ctx, void* b, const char* name,
                                uint32_t name_len, const dftu_series* col) {
    builder* bl = (builder*)b;
    const int64_t* data;
    int64_t n = dftu_series_length(col);
    (void)name;
    (void)name_len;
    if (dftu_series_type(col) != DFTU_TYPE_INT64)
        return dftu_fail(ctx, DFTU_E_INVALID, "index_columns: not an int64");
    data = (const int64_t*)dftu_series_data(col);
    for (int64_t i = 0; i < n; ++i) {
        if (dftu_series_is_null(col, i)) continue;
        dftu_test_range_add(&bl->range, data[i]);
    }
    return DFTU_OK;
}

static dftu_status bloom_column(dftu_ctx* ctx, void* b, const char* name,
                                uint32_t name_len, const dftu_series* col) {
    builder* bl = (builder*)b;
    uint64_t n = (uint64_t)dftu_series_length(col);
    uint64_t* hashes = (uint64_t*)malloc(n * sizeof(uint64_t) + 1);
    (void)name;
    (void)name_len;
    if (!hashes) return dftu_fail(ctx, DFTU_E_NO_MEMORY, "out of memory");
    if (g_index->hash_series(col, hashes, n) < 0) {
        free(hashes);
        return dftu_fail(ctx, DFTU_E_INVALID, "index_columns: hash_series");
    }
    for (uint64_t i = 0; i < n; ++i) {
        uint64_t bit = hashes[i] % BITS;
        if (dftu_series_is_null(col, (int64_t)i)) continue;
        bl->bloom[1 + bit / 8] |= (uint8_t)(1u << (bit % 8));
    }
    free(hashes);
    return DFTU_OK;
}

static dftu_status finish_bloom(dftu_ctx* ctx, void* b, uint64_t granule,
                                const dftu_index_out* out) {
    builder* bl = (builder*)b;
    (void)ctx;
    (void)granule;
    out->append(out->self, bl->bloom, BLOOM_BYTES);
    memset(bl->bloom + 1, 0, BLOOM_BYTES - 1);
    return DFTU_OK;
}

/* Flags builders: bloom[1] is "ts" seen, bloom[2] is "dur.sketch" seen,
   bloom[3] is "args.tag" or "fhash" seen. */
static dftu_status flag_column(dftu_ctx* ctx, void* b, const char* name,
                               uint32_t name_len, const dftu_series* col) {
    builder* bl = (builder*)b;
    (void)ctx;
    (void)name_len;
    (void)col;
    if (strcmp(name, "ts") == 0) bl->bloom[1] = 1;
    if (strcmp(name, "dur.sketch") == 0) bl->bloom[2] = 1;
    if (strcmp(name, "args.tag") == 0 || strcmp(name, "fhash") == 0)
        bl->bloom[3] = 1;
    return DFTU_OK;
}

static dftu_status finish_flags(dftu_ctx* ctx, void* b, uint64_t granule,
                                const dftu_index_out* out) {
    builder* bl = (builder*)b;
    (void)ctx;
    (void)granule;
    out->append(out->self, bl->bloom + 1, 3);
    memset(bl->bloom + 1, 0, 3);
    return DFTU_OK;
}

static dftu_status compile_flag(dftu_ctx* ctx, void* self,
                                const dftu_index_leaf* leaf, void** out) {
    int is_ts = strcmp(leaf->path, "ts") == 0;
    int is_tag = strcmp(leaf->path, "args.tag") == 0 ||
                 strcmp(leaf->path, "args.fhash") == 0;
    dftu_status st;
    (void)self;
    *out = NULL;
    if (!is_ts && !is_tag && strcmp(leaf->path, "dur.sketch") != 0)
        return DFTU_OK;
    st = dftu_test_calloc(ctx, sizeof(dftu_test_probe), out);
    if (st < 0) return st;
    ((dftu_test_probe*)*out)->op = is_ts ? 0 : is_tag ? 3 : 1;
    return DFTU_OK;
}

/* Op 0, 1 and 3 keep a chunk that was passed "ts", "dur.sketch" or "args.tag";
   op 2 keeps a chunk that was not passed "dur.sketch", so that extension prunes
   a chunk only on evidence it should not have. */
static int judge_flag(void* h, const uint8_t* p, uint64_t n) {
    const dftu_test_probe* c = (const dftu_test_probe*)h;
    if (n != 3) return 1;
    if (c->op == 2) return p[1] == 0;
    if (c->op == 3) return p[2] != 0;
    return p[c->op] != 0;
}

static dftu_status compile_never(dftu_ctx* ctx, void* self,
                                 const dftu_index_leaf* leaf, void** out) {
    dftu_status st;
    if (strcmp(leaf->path, "args.fhash") == 0) {
        *out = NULL; /* it takes no such column */
        return DFTU_OK;
    }
    st = compile_flag(ctx, self, leaf, out);
    if (st >= 0 && *out && strcmp(leaf->path, "ts") == 0)
        ((dftu_test_probe*)*out)->op = 2;
    return st;
}

static dftu_status compile_bare(dftu_ctx* ctx, void* self,
                                const dftu_index_leaf* leaf, void** out) {
    dftu_status st;
    (void)self;
    *out = NULL;
    if (strcmp(leaf->path, "tag") != 0) return DFTU_OK;
    st = dftu_test_calloc(ctx, sizeof(dftu_test_probe), out);
    if (st >= 0) ((dftu_test_probe*)*out)->op = 3;
    return st;
}

static dftu_status compile_range(dftu_ctx* ctx, void* self,
                                 const dftu_index_leaf* leaf, void** out) {
    (void)self;
    *out = NULL;
    if (!dftu_test_leaf_on(leaf, "args.v") || leaf->type != DFTU_TYPE_INT64 ||
        leaf->value->kind != DFTU_VAL_I64)
        return DFTU_OK;
    return dftu_test_range_probe(ctx, leaf, leaf->value->as.i64, out);
}

static dftu_status compile_bloom_of(dftu_ctx* ctx, const char* column,
                                    const dftu_index_leaf* leaf, void** out) {
    dftu_status st;
    *out = NULL;
    if (!dftu_test_leaf_on(leaf, column) || leaf->type != DFTU_TYPE_STRING ||
        leaf->op != DFTU_INDEX_EQ || leaf->value->kind != DFTU_VAL_STR)
        return DFTU_OK;
    st = dftu_test_calloc(ctx, sizeof(dftu_test_probe), out);
    if (st < 0) return st;
    ((dftu_test_probe*)*out)->hash = g_index->hash_value(leaf->value);
    return DFTU_OK;
}

static dftu_status compile_bloom(dftu_ctx* ctx, void* self,
                                 const dftu_index_leaf* leaf, void** out) {
    (void)self;
    return compile_bloom_of(ctx, "args.s", leaf, out);
}

static dftu_status compile_name(dftu_ctx* ctx, void* self,
                                const dftu_index_leaf* leaf, void** out) {
    (void)self;
    return compile_bloom_of(ctx, "name", leaf, out);
}

static dftu_status compile_arg_name(dftu_ctx* ctx, void* self,
                                    const dftu_index_leaf* leaf, void** out) {
    /* The host gives no type for an arg with the name of a fixed field. */
    dftu_index_leaf typed = *leaf;
    (void)self;
    typed.type = DFTU_TYPE_STRING;
    return compile_bloom_of(ctx, "args.name", &typed, out);
}

static int judge_bloom(void* h, const uint8_t* p, uint64_t n) {
    const dftu_test_probe* c = (const dftu_test_probe*)h;
    uint64_t bit = c->hash % BITS;
    if (n != BLOOM_BYTES || p[0] != g_index->hash_version) return 1;
    return (p[1 + bit / 8] >> (bit % 8)) & 1;
}

static dftu_status ignore_column(dftu_ctx* ctx, void* b, const char* name,
                                 uint32_t name_len, const dftu_series* col) {
    (void)ctx;
    (void)b;
    (void)name;
    (void)name_len;
    (void)col;
    return DFTU_OK;
}

static dftu_status flag_lines(dftu_ctx* ctx, void* b, const dftu_bytes* lines,
                              uint64_t n) {
    static const char MARK[] = "mark";
    builder* bl = (builder*)b;
    (void)ctx;
    for (uint64_t i = 0; i < n; ++i) {
        const char* p = (const char*)lines[i].data;
        const char* end = p + lines[i].len;
        for (; p + sizeof(MARK) - 1 <= end; ++p)
            if (memcmp(p, MARK, sizeof(MARK) - 1) == 0) bl->bloom[1] = 1;
    }
    return DFTU_OK;
}

static dftu_status compile_lines(dftu_ctx* ctx, void* self,
                                 const dftu_index_leaf* leaf, void** out) {
    (void)self;
    *out = NULL;
    if (strcmp(leaf->path, "te") != 0 && strcmp(leaf->path, "ph") != 0 &&
        strcmp(leaf->path, "rank") != 0 &&
        (strcmp(leaf->path, "code") != 0 || leaf->type != DFTU_TYPE_INT64) &&
        (strcmp(leaf->path, "name") != 0 || leaf->type != DFTU_TYPE_STRING ||
         leaf->value->kind != DFTU_VAL_STR ||
         strcmp(leaf->value->as.str, "mark") != 0))
        return DFTU_OK;
    return dftu_test_calloc(ctx, sizeof(dftu_test_probe), out);
}

static dftu_plugin g_plugin;

DFTU_PLUGIN_INFO("index_columns", "1.0")

DFTU_PLUGIN_EXPORT dftu_status dftracer_plugin(dftu_ctx* ctx,
                                               dftu_plugin_host* h,
                                               const dftu_value* config,
                                               dftu_plugin** out) {
    dftu_status st;
    (void)config;
    g_index = dftu_test_index_service(h);
    if (!g_index)
        return dftu_fail(ctx, DFTU_E_UNSUPPORTED, "no index service at load");

    g_never = dftu_test_index_extension(1, make_builder, finish_flags,
                                        compile_never, judge_flag);
    g_never.columns = NEVER_COLUMNS;
    g_never.step_column = flag_column;
    st = g_index->register_extension(ctx, h->h, "index_columns.never", &g_never,
                                     NULL);
    if (st < 0) return st;

    g_star = g_never;
    g_star.compile = compile_flag;
    g_star.columns = STAR_COLUMNS;
    st = g_index->register_extension(ctx, h->h, "index_columns.star", &g_star,
                                     NULL);
    if (st < 0) return st;

    g_bare = g_never;
    g_bare.compile = compile_bare;
    g_bare.columns = TAG_COLUMNS;
    st = g_index->register_extension(ctx, h->h, "index_columns.bare", &g_bare,
                                     NULL);
    if (st < 0) return st;

    g_range =
        dftu_test_index_extension(1, make_builder, dftu_test_range_granule,
                                  compile_range, dftu_test_range_may_match);
    g_range.finish_file = dftu_test_range_file;
    g_range.file_may_match = dftu_test_range_may_match;
    g_range.columns = RANGE_COLUMNS;
    g_range.step_column = range_column;
    st = g_index->register_extension(ctx, h->h, "index_columns.range", &g_range,
                                     NULL);
    if (st < 0) return st;

    g_bloom = dftu_test_index_extension(1, make_builder, finish_bloom,
                                        compile_bloom, judge_bloom);
    g_bloom.columns = BLOOM_COLUMNS;
    g_bloom.step_column = bloom_column;
    st = g_index->register_extension(ctx, h->h, "index_columns.bloom", &g_bloom,
                                     NULL);
    if (st < 0) return st;

    g_name = g_bloom;
    g_name.compile = compile_name;
    g_name.columns = NAME_COLUMNS;
    st = g_index->register_extension(ctx, h->h, "index_columns.name", &g_name,
                                     NULL);
    if (st < 0) return st;

    g_arg_name = g_bloom;
    g_arg_name.compile = compile_arg_name;
    g_arg_name.columns = ARG_NAME_COLUMNS;
    st = g_index->register_extension(ctx, h->h, "index_columns.arg_name",
                                     &g_arg_name, NULL);
    if (st < 0) return st;

    g_lines = dftu_test_index_extension(1, make_builder, finish_flags,
                                        compile_lines, judge_flag);
    g_lines.columns = RANK_COLUMNS;
    g_lines.step_column = ignore_column;
    g_lines.step = flag_lines;
    st = g_index->register_extension(ctx, h->h, "index_columns.lines", &g_lines,
                                     NULL);
    if (st < 0) return st;

    g_star_lines = g_lines;
    g_star_lines.columns = STAR_COLUMNS;
    st = g_index->register_extension(ctx, h->h, "index_columns.star_lines",
                                     &g_star_lines, NULL);
    if (st < 0) return st;

    g_lines_only = g_lines;
    g_lines_only.columns = NULL;
    g_lines_only.step_column = NULL;
    st = g_index->register_extension(ctx, h->h, "index_columns.lines_only",
                                     &g_lines_only, NULL);
    if (st < 0) return st;

    return dftu_test_fold_plugin(
        &g_plugin, dftu_test_byte_slice, dftu_test_ignore_batch,
        dftu_test_ignore_merge, dftu_test_ignore_finalize, dftu_test_free, out);
}
