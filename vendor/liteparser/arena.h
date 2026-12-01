//
//  arena.h
//  liteparser
//
//  Created by Marco Bambini on 05/11/25.
//

#pragma once
#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct arena_t arena_t;

arena_t *arena_create(size_t block_size);       // e.g. 64 * 1024
void    arena_destroy(arena_t *arena);          // frees all blocks & the arena
void    arena_reset(arena_t *arena);            // keep first block, drop the rest
void    arena_debug(const arena_t *arena);      // print arena stats on stdout

void    arena_stats(const arena_t *arena, size_t *used, size_t *capacity, size_t *blocks);

// A soft limit on the bytes handed out from now on: allocation never fails because of it, but arena_exceeded() turns
// true once they pass `bytes`, and a parse that checks it between tokens stops with LP_ERR_MEMORY_LIMIT. A limit of 0
// (the default) is none.
void    arena_set_limit(arena_t *arena, size_t bytes);
int     arena_exceeded(const arena_t *arena);

void    *arena_alloc(arena_t *arena, size_t size);      // default align = alignof(max_align_t)
void    *arena_zeroalloc(arena_t *arena, size_t size);  // zeroed
char    *arena_strdup(arena_t *arena, const char* s);   // arena-owned copy

#ifdef __cplusplus
}
#endif
