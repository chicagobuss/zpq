/* zpq: the parser arena's allocator under `-Dparser-guard`, which compiles arena.c with malloc, calloc and free
 * renamed to these. Each allocation is a mapping of its own; freeing it makes it unreadable and keeps its addresses
 * from being given out again for the next GUARD_HELD frees, so a slice kept past its parse faults where it is read.
 * Without this the same read depends on the C library: glibc leaves the bytes in place, musl unmaps them. */

#include <stdatomic.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/mman.h>

typedef struct { size_t size; } guard_head;
/* What precedes the caller's bytes: malloc's alignment. */
#define GUARD_HEAD 16
/* Bounded, since each may split a mapping and Linux allows a process 65530. */
#define GUARD_HELD 16384

static struct { void *p; size_t size; } held[GUARD_HELD];
static size_t held_at;
static atomic_flag held_lock = ATOMIC_FLAG_INIT;

/* A fresh mapping reads as zeros, so this is calloc too. */
void *zpq_guard_malloc(size_t n) {
    if (n > SIZE_MAX - GUARD_HEAD) return NULL;
    size_t const size = n + GUARD_HEAD;
    void *const p = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANON, -1, 0);
    if (p == MAP_FAILED) return NULL;
    ((guard_head *)p)->size = size;
    return (char *)p + GUARD_HEAD;
}

void *zpq_guard_calloc(size_t count, size_t each) {
    if (each && count > SIZE_MAX / each) return NULL;
    return zpq_guard_malloc(count * each);
}

void zpq_guard_free(void *q) {
    if (!q) return;
    void *p = (char *)q - GUARD_HEAD;
    size_t size = ((guard_head *)p)->size;
    /* Mapped over rather than mprotected: the pages go back to the system. Should that fail, the memory is let go. */
    if (mmap(p, size, PROT_NONE, MAP_PRIVATE | MAP_ANON | MAP_FIXED, -1, 0) == MAP_FAILED) {
        munmap(p, size);
        return;
    }
    while (atomic_flag_test_and_set_explicit(&held_lock, memory_order_acquire)) {}
    void *const oldest = held[held_at].p;
    size_t const oldest_size = held[held_at].size;
    held[held_at].p = p;
    held[held_at].size = size;
    held_at = (held_at + 1) % GUARD_HELD;
    atomic_flag_clear_explicit(&held_lock, memory_order_release);
    if (oldest) munmap(oldest, oldest_size);
}
