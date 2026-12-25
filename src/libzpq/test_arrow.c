/* Run against python/check_arrow.py's all_types.parquet, plain and under ASan/LSan. */
#include "zpq.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Optimized builds can define NDEBUG. The calls under test must always run. */
#define CHECK(cond) do { \
    if (!(cond)) { \
        fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); \
        return EXIT_FAILURE; \
    } \
} while (0)

int main(int argc, char **argv) {
    CHECK(argc == 2);
    for (int cycle = 0; cycle < 100; cycle++) {
        for (int mode = 0; mode < 3; mode++) {
            zpq_ctx *ctx = NULL;
            char *error = NULL;
            CHECK(zpq_open("{\"max_memory\":\"1GB\"}", &ctx, &error) == ZPQ_OK);
            char request[4096];
            int len = snprintf(request, sizeof request,
                "{\"inputs\":[\"%s\"],\"columns\":[\"id\"],\"max_memory\":\"64MB\"%s}",
                argv[1], mode == 2 ? ",\"max_result_bytes\":524288" : "");
            CHECK(len > 0 && (size_t)len < sizeof request);
            struct ArrowArrayStream stream = {0};
            CHECK(zpq_run_arrow(ctx, request, (size_t)len, &stream, &error) == ZPQ_OK);
            CHECK(error == NULL && stream.release);
            if (mode == 0) {
                stream.release(&stream);
                CHECK(stream.release == NULL);
                zpq_close(ctx);
                continue;
            }
            struct ArrowSchema schema = {0}, another = {0};
            CHECK(stream.get_schema(&stream, &schema) == 0);
            CHECK(stream.get_schema(&stream, &another) == 0);
            CHECK(strcmp(schema.format, "+s") == 0 && schema.n_children == 1);
            CHECK(strcmp(schema.children[0]->format, "l") == 0);
            another.release(&another);
            struct ArrowArray first = {0};
            CHECK(stream.get_next(&stream, &first) == 0 && first.release);
            CHECK(first.length == 65536);
            if (mode == 2) {
                struct ArrowArray next = {0};
                CHECK(stream.get_next(&stream, &next) != 0 && next.release == NULL);
                const char *message = stream.get_last_error(&stream);
                CHECK(message && strstr(message, "ResultTooLarge"));
                CHECK(stream.get_next(&stream, &next) != 0 && next.release == NULL);
            }
            /* Move consumer-owned structures, release stream/context, then read/release their children. */
            struct ArrowArray moved = first;
            first.release = NULL;
            stream.release(&stream);
            zpq_close(ctx);
            const int64_t *values = moved.children[0]->buffers[1];
            CHECK(values[0] == 0 && values[65535] == 65535);
            CHECK(strcmp(schema.children[0]->name, "id") == 0);
            schema.release(&schema);
            moved.release(&moved);
            CHECK(schema.release == NULL && moved.release == NULL);
        }
    }
    puts("Arrow C lifetimes: 300 passed, 0 failed (early release, partial read, mid-stream error)");
    return 0;
}
