/* Run against python/check_arrow.py's all_types.parquet, plain and under ASan/LSan. */
#include "zpq.h"
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

/* Optimized builds can define NDEBUG. The calls under test must always run. */
#define CHECK(cond) do { \
    if (!(cond)) { \
        fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); \
        return EXIT_FAILURE; \
    } \
} while (0)

/* A stream of the file's ids: three batches, so its producer waits for a reader. `more` adds fields to the request. */
static int ids(zpq_ctx *ctx, const char *file, const char *more, struct ArrowArrayStream *stream) {
    char request[4096];
    int len = snprintf(request, sizeof request, "{\"inputs\":[\"%s\"],\"columns\":[\"id\"]%s}", file, more);
    return zpq_run_arrow(ctx, request, (size_t)len, stream, NULL);
}

/* Whether reading on is an error that says `why`. */
static int fails(struct ArrowArrayStream *stream, const char *why) {
    struct ArrowArray batch = {0};
    int code = stream->get_next(stream, &batch);
    const char *message = stream->get_last_error(stream);
    return code != 0 && batch.release == NULL && message && strstr(message, why);
}

static const char closed[] = "{\"error\":\"closed\",\"reason\":\"Closed\",";

/* Closing ends the streams that are open, whatever they wait for. The host keeps them, and what it has read. Shutting
 * down first ends the one that waits for memory. */
static int close_before_release(const char *file, int shut_down) {
    zpq_ctx *ctx = NULL;
    CHECK(zpq_open("{\"max_memory\":\"256MB\"}", &ctx, NULL) == ZPQ_OK);
    struct ArrowArrayStream read = {0}, unread = {0}, waiting = {0};
    struct ArrowArray first = {0};
    CHECK(ids(ctx, file, "", &read) == ZPQ_OK && ids(ctx, file, "", &unread) == ZPQ_OK);
    CHECK(ids(ctx, file, ",\"max_memory\":\"200MB\"", &waiting) == ZPQ_OK);
    CHECK(read.get_next(&read, &first) == 0 && first.length == 65536);
    if (shut_down) {
        zpq_shutdown(ctx);
        CHECK(fails(&waiting, closed));
    }
    zpq_close(ctx);
    CHECK(fails(&read, closed) && fails(&unread, closed) && fails(&waiting, closed));
    CHECK(fails(&read, closed));
    read.release(&read);
    unread.release(&unread);
    waiting.release(&waiting);
    CHECK(((const int64_t *)first.children[0]->buffers[1])[65535] == 65535);
    first.release(&first);
    return EXIT_SUCCESS;
}

/* A stream that waits for memory can be released, and the next one gets its turn. */
static int release_before_close(const char *file) {
    zpq_ctx *ctx = NULL;
    CHECK(zpq_open("{\"max_memory\":\"256MB\"}", &ctx, NULL) == ZPQ_OK);
    struct ArrowArrayStream holds = {0}, waiting = {0}, next = {0};
    struct ArrowArray batch = {0};
    CHECK(ids(ctx, file, ",\"max_memory\":\"200MB\"", &holds) == ZPQ_OK);
    CHECK(holds.get_next(&holds, &batch) == 0 && batch.release);
    batch.release(&batch);
    CHECK(ids(ctx, file, ",\"max_memory\":\"200MB\"", &waiting) == ZPQ_OK && ids(ctx, file, "", &next) == ZPQ_OK);
    waiting.release(&waiting);
    for (int64_t rows = 0; rows < 150000; batch.release(&batch)) {
        CHECK(next.get_next(&next, &batch) == 0 && batch.release);
        rows += batch.length;
    }
    CHECK(next.get_next(&next, &batch) == 0 && batch.release == NULL);
    next.release(&next);
    holds.release(&holds);
    zpq_close(ctx);
    return EXIT_SUCCESS;
}

/* The first stream gets half of the memory and the second a quarter, though the first request takes longer to read. */
static int in_order(const char *file) {
    zpq_ctx *ctx = NULL;
    CHECK(zpq_open("{\"max_memory\":\"256MB\"}", &ctx, NULL) == ZPQ_OK);
    struct ArrowArrayStream first = {0}, second = {0}, third = {0};
    struct ArrowArray batch = {0};
    const size_t size = 16 << 20;
    char *slow = malloc(size);
    CHECK(slow);
    int len = snprintf(slow, size, "{\"inputs\":[\"%s\"],\"columns\":[\"id\"],\"note\":\"", file);
    memset(slow + len, 'x', size - (size_t)len - 2);
    memcpy(slow + size - 2, "\"}", 2);
    int started = zpq_run_arrow(ctx, slow, size, &first, NULL);
    free(slow);
    CHECK(started == ZPQ_OK && ids(ctx, file, "", &second) == ZPQ_OK);
    CHECK(second.get_next(&second, &batch) == 0 && batch.release);
    batch.release(&batch);
    first.release(&first);
    /* So three quarters are free. */
    CHECK(ids(ctx, file, ",\"max_memory\":\"192MB\"", &third) == ZPQ_OK);
    CHECK(third.get_next(&third, &batch) == 0 && batch.release);
    batch.release(&batch);
    third.release(&third);
    second.release(&second);
    zpq_close(ctx);
    return EXIT_SUCCESS;
}

/* What an error says: the limit that was passed, who holds the memory, and an operation that has no rows to stream. */
static int errors(const char *file) {
    zpq_ctx *ctx = NULL;
    CHECK(zpq_open("{\"max_memory\":\"256MB\"}", &ctx, NULL) == ZPQ_OK);
    struct ArrowArrayStream stream = {0}, other = {0};
    struct ArrowArray batch = {0};
    CHECK(ids(ctx, file, ",\"max_result_bytes\":1000", &stream) == ZPQ_OK);
    CHECK(fails(&stream, "\"max_result_bytes\":1000,"));
    stream.release(&stream);
    CHECK(ids(ctx, file, ",\"max_memory\":\"200MB\"", &stream) == ZPQ_OK);
    CHECK(stream.get_next(&stream, &batch) == 0 && batch.release);
    batch.release(&batch);
    CHECK(ids(ctx, file, ",\"max_memory\":\"100MB\",\"budget_wait_ms\":2000", &other) == ZPQ_OK);
    CHECK(fails(&other, "\"reason\":\"StreamsHoldMemory\",\"held\":209715200,\"streams\":1,\"ceiling\":268435456,"));
    other.release(&other);
    stream.release(&stream);
    const char *request = "{\"operation\":\"capabilities\"}";
    CHECK(zpq_run_arrow(ctx, request, strlen(request), &stream, NULL) == ZPQ_OK);
    CHECK(fails(&stream, "\"reason\":\"ArrowOperationConflict\",\"field\":\"operation\""));
    stream.release(&stream);
    zpq_close(ctx);
    return EXIT_SUCCESS;
}

static void too_long(int sig) {
    (void)sig;
    static const char text[] = "FAIL: Arrow C streams: no end within the time limit\n";
    if (write(2, text, sizeof text - 1) < 0) _exit(2);
    _exit(1);
}

int main(int argc, char **argv) {
    CHECK(argc == 2);
    signal(SIGALRM, too_long);
    for (int cycle = 0; cycle < 20; cycle++) {
        alarm(20);
        if (close_before_release(argv[1], cycle % 2) || release_before_close(argv[1]) || in_order(argv[1]))
            return EXIT_FAILURE;
    }
    if (errors(argv[1])) return EXIT_FAILURE;
    alarm(0);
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
    puts("Arrow C streams: closing, releasing and errors passed, and 300 lifetimes (early release, partial read, "
         "mid-stream error)");
    return 0;
}
