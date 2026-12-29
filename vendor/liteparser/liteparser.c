/*
** liteparser.c — Main implementation: node builders, visitor, JSON serializer.
*/
//
// (c) 2026 Marco Bambini - SQLite AI
//

#include "liteparser.h"
#include "liteparser_internal.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <ctype.h>
#include <stdint.h>

/* ================================================================== */
/*  String buffer                                                      */
/* ================================================================== */

void lp_buf_printf(LpBuf *b, const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    va_list ap2;
    va_copy(ap2, ap);
    int n = vsnprintf(NULL, 0, fmt, ap2);
    va_end(ap2);
    if (n > 0) {
        lp_buf_ensure(b, (size_t)n);
        if (!b->failed) {
            vsnprintf(b->data + b->len, (size_t)n + 1, fmt, ap);
            b->len += (size_t)n;
        }
    }
    va_end(ap);
}

/* ================================================================== */
/*  Core utilities                                                     */
/* ================================================================== */

LpNode *lp_node_new(LpParseContext *ctx, LpNodeKind kind) {
    LpNode *n = (LpNode *)arena_zeroalloc(ctx->arena, sizeof(LpNode));
    if (n) n->kind = kind;
    /* pos is left zeroed — builders set it from relevant token */
    return n;
}

LpNodeList lp_list_new(void) {
    LpNodeList list;
    list.items = NULL;
    list.count = 0;
    list.capacity = 0;
    return list;
}

void lp_list_append(LpParseContext *ctx, LpNodeList *list, LpNode *item) {
    if (!list || !item) return;
    if (list->count >= list->capacity) {
        int new_cap = list->capacity < 4 ? 4 : list->capacity * 2;
        LpNode **new_items = (LpNode **)arena_alloc(ctx->arena, sizeof(LpNode *) * new_cap);
        if (!new_items) return;
        if (list->items && list->count > 0) {
            memcpy(new_items, list->items, sizeof(LpNode *) * list->count);
        }
        list->items = new_items;
        list->capacity = new_cap;
    }
    list->items[list->count++] = item;
}

/* Set node position from a token */
static inline void node_pos_tok(LpNode *n, LpToken *tok) {
    if (n && tok) n->pos = tok->pos;
}

/* Set node position from a child node */
static inline void node_pos_node(LpNode *n, LpNode *child) {
    if (n && child) n->pos = child->pos;
}

/* Grammar uses nm(X) dbnm(Y): X is first identifier, Y is after DOT.
   For "schema.name": X="schema", Y="name". When Y is present, swap. */
static void resolve_nm_dbnm(LpParseContext *ctx, LpToken *nm, LpToken *dbnm,
                             char **out_name, char **out_schema) {
    if (dbnm && dbnm->z && dbnm->n > 0) {
        *out_name = lp_token_dequote(ctx, dbnm);
        *out_schema = lp_token_dequote(ctx, nm);
    } else {
        *out_name = lp_token_dequote(ctx, nm);
        *out_schema = NULL;
    }
}

char *lp_token_str(LpParseContext *ctx, LpToken *tok) {
    if (!tok || !tok->z || tok->n == 0) return NULL;
    char *s = (char *)arena_alloc(ctx->arena, tok->n + 1);
    if (!s) return NULL;
    memcpy(s, tok->z, tok->n);
    s[tok->n] = '\0';
    return s;
}

char *lp_token_dequote(LpParseContext *ctx, LpToken *tok) {
    if (!tok || !tok->z || tok->n == 0) return NULL;
    char q = tok->z[0];
    if (q != '\'' && q != '"' && q != '`' && q != '[') {
        return lp_token_str(ctx, tok);
    }
    if (q == '[') {
        /* Strip brackets [name] */
        if (tok->n < 2) return lp_token_str(ctx, tok);
        unsigned int inner_len = tok->n - 2;
        char *s = (char *)arena_alloc(ctx->arena, inner_len + 1);
        if (!s) return NULL;
        memcpy(s, tok->z + 1, inner_len);
        s[inner_len] = '\0';
        return s;
    }
    /* For ' " ` — strip quotes and unescape doubled quotes */
    const char *src = tok->z + 1;
    unsigned int src_len = tok->n - 2; /* skip opening and closing quote */
    char *s = (char *)arena_alloc(ctx->arena, src_len + 1);
    if (!s) return NULL;
    unsigned int j = 0;
    for (unsigned int i = 0; i < src_len; i++) {
        s[j++] = src[i];
        if (src[i] == q && i + 1 < src_len && src[i + 1] == q) {
            i++; /* skip the doubled quote */
        }
    }
    s[j] = '\0';
    return s;
}

void lp_error(LpParseContext *ctx, LpErrorCode code, LpSrcPos end_pos,
              const char *fmt, ...) {
    ctx->n_errors++;
    va_list ap;
    va_start(ap, fmt);
    char buf[1024];
    vsnprintf(buf, sizeof(buf), fmt, ap);
    va_end(ap);
    size_t len = strlen(buf);
    char *msg = (char *)arena_alloc(ctx->arena, len + 1);
    if (msg) memcpy(msg, buf, len + 1);

    /* Store first error message (for non-tolerant callers) */
    if (!ctx->error_msg) ctx->error_msg = msg;
    if (ctx->error_code < 0) ctx->error_code = (int)code;

    /* In tolerant mode, also accumulate into the error list */
    if (ctx->tolerant && msg) {
        LpErrorList *el = &ctx->all_errors;
        if (el->count >= el->capacity) {
            int new_cap = el->capacity < 4 ? 4 : el->capacity * 2;
            LpError *new_items = (LpError *)arena_alloc(ctx->arena,
                                    sizeof(LpError) * new_cap);
            if (new_items) {
                if (el->items && el->count > 0)
                    memcpy(new_items, el->items, sizeof(LpError) * el->count);
                el->items = new_items;
                el->capacity = new_cap;
            }
        }
        if (el->count < el->capacity) {
            el->items[el->count].pos = ctx->cur_pos;
            el->items[el->count].end_pos = end_pos;
            el->items[el->count].code = code;
            el->items[el->count].message = msg;
            el->count++;
        }
    }
}

/* ================================================================== */
/*  Node builders — Transaction / Savepoint                            */
/* ================================================================== */

LpNode *lp_make_begin(LpParseContext *ctx, int trans_type) {
    LpNode *n = lp_node_new(ctx, LP_STMT_BEGIN);
    if (n) n->u.begin.trans_type = trans_type;
    return n;
}

LpNode *lp_make_commit(LpParseContext *ctx) {
    return lp_node_new(ctx, LP_STMT_COMMIT);
}

LpNode *lp_make_rollback(LpParseContext *ctx) {
    return lp_node_new(ctx, LP_STMT_ROLLBACK);
}

LpNode *lp_make_savepoint(LpParseContext *ctx, LpToken *name) {
    LpNode *n = lp_node_new(ctx, LP_STMT_SAVEPOINT);
    if (!n) return NULL;
    node_pos_tok(n, name);
    n->u.savepoint.name = lp_token_str(ctx, name);
    return n;
}

LpNode *lp_make_release(LpParseContext *ctx, LpToken *name) {
    LpNode *n = lp_node_new(ctx, LP_STMT_RELEASE);
    if (!n) return NULL;
    node_pos_tok(n, name);
    n->u.savepoint.name = lp_token_str(ctx, name);
    return n;
}

LpNode *lp_make_rollback_to(LpParseContext *ctx, LpToken *name) {
    LpNode *n = lp_node_new(ctx, LP_STMT_ROLLBACK_TO);
    if (!n) return NULL;
    node_pos_tok(n, name);
    n->u.savepoint.name = lp_token_str(ctx, name);
    return n;
}

/* ================================================================== */
/*  Node builders — SELECT                                             */
/* ================================================================== */

LpNode *lp_make_select(LpParseContext *ctx, int distinct,
                        LpNodeList *cols, LpNode *from,
                        LpNode *where, LpNodeList *group_by,
                        LpNode *having, LpNodeList *order_by,
                        LpNode *limit) {
    LpNode *n = lp_node_new(ctx, LP_STMT_SELECT);
    if (!n) return NULL;
    /* Position inherited from first result column */
    if (cols && cols->count > 0 && cols->items[0])
        node_pos_node(n, cols->items[0]);
    n->u.select.distinct = distinct;
    if (cols) n->u.select.result_columns = *cols;
    n->u.select.from = from;
    n->u.select.where = where;
    if (group_by) n->u.select.group_by = *group_by;
    n->u.select.having = having;
    if (order_by) n->u.select.order_by = *order_by;
    n->u.select.limit = limit;
    return n;
}

LpNode *lp_make_select_with_window(LpParseContext *ctx, int distinct,
                                    LpNodeList *cols, LpNode *from,
                                    LpNode *where, LpNodeList *group_by,
                                    LpNode *having, LpNodeList *window_defs,
                                    LpNodeList *order_by, LpNode *limit) {
    LpNode *n = lp_node_new(ctx, LP_STMT_SELECT);
    if (!n) return NULL;
    if (cols && cols->count > 0 && cols->items[0])
        node_pos_node(n, cols->items[0]);
    n->u.select.distinct = distinct;
    if (cols) n->u.select.result_columns = *cols;
    n->u.select.from = from;
    n->u.select.where = where;
    if (group_by) n->u.select.group_by = *group_by;
    n->u.select.having = having;
    if (window_defs) n->u.select.window_defs = *window_defs;
    if (order_by) n->u.select.order_by = *order_by;
    n->u.select.limit = limit;
    return n;
}

LpNode *lp_make_compound(LpParseContext *ctx, LpCompoundOp op,
                          LpNode *left, LpNode *right) {
    LpNode *n = lp_node_new(ctx, LP_COMPOUND_SELECT);
    if (!n) return NULL;
    node_pos_node(n, left);
    n->u.compound.op = op;
    n->u.compound.left = left;
    n->u.compound.right = right;
    return n;
}

LpNode *lp_attach_with(LpParseContext *ctx, LpNode *select, LpNode *with) {
    (void)ctx;
    if (!select || !with) return select;
    if (select->kind == LP_STMT_SELECT) {
        select->u.select.with = with;
    } else if (select->kind == LP_COMPOUND_SELECT) {
        LpNode *cur = select;
        while (cur->kind == LP_COMPOUND_SELECT && cur->u.compound.left) {
            if (cur->u.compound.left->kind == LP_STMT_SELECT) {
                cur->u.compound.left->u.select.with = with;
                break;
            }
            cur = cur->u.compound.left;
        }
    }
    return select;
}

/*
** `(select) ORDER BY ... LIMIT ...` as one of several. A SELECT with a WITH, an ORDER BY or a LIMIT of its own becomes
** SELECT * FROM (select): as an arm it could not be told from one where they belong to all.
*/
LpNode *lp_make_arm(LpParseContext *ctx, LpNode *select, LpNodeList *order_by, LpNode *limit) {
    LpNode *first = select, *last = select, *star, *from;
    LpNodeList items = lp_list_new();
    while (first && first->kind == LP_COMPOUND_SELECT) first = first->u.compound.left;
    while (last && last->kind == LP_COMPOUND_SELECT) last = last->u.compound.right;
    if (!first || !last) return NULL;
    if (!order_by && !limit
        && !(first->kind == LP_STMT_SELECT && first->u.select.with)
        && !(last->kind == LP_STMT_SELECT && (last->u.select.order_by.count > 0 || last->u.select.limit))) return select;
    star = lp_make_result_star(ctx);
    from = lp_make_from_subquery(ctx, select, NULL);
    if (!star || !from) return NULL;
    lp_list_append(ctx, &items, star);
    {
        LpNode *arm = lp_make_select(ctx, 0, &items, from, NULL, NULL, NULL, order_by, limit);
        if (arm) arm->u.select.is_arm = 1;
        return arm;
    }
}

/* ================================================================== */
/*  Node builders — Result columns                                     */
/* ================================================================== */

LpNode *lp_make_result_column(LpParseContext *ctx, LpNode *expr, LpToken *alias) {
    LpNode *n = lp_node_new(ctx, LP_RESULT_COLUMN);
    if (!n) return NULL;
    node_pos_node(n, expr);
    n->u.result_column.expr = expr;
    n->u.result_column.alias = alias ? lp_token_str(ctx, alias) : NULL;
    return n;
}

LpNode *lp_make_result_star(LpParseContext *ctx) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_STAR);
    if (n) n->u.star.table = NULL;
    return n;
}

/* What a `*` leaves out and changes. Either may be NULL, and so may `star`. */
void lp_star_except(LpNode *star, LpNodeList *names, LpNodeList *changes) {
    if (star && names) star->u.star.exclude = *names;
    if (star && changes) star->u.star.changes = *changes;
}

LpNode *lp_make_result_table_star(LpParseContext *ctx, LpToken *table) {
    LpNode *star = lp_node_new(ctx, LP_EXPR_STAR);
    if (!star) return NULL;
    node_pos_tok(star, table);
    star->u.star.table = lp_token_dequote(ctx, table);
    LpNode *rc = lp_node_new(ctx, LP_RESULT_COLUMN);
    if (!rc) return NULL;
    node_pos_tok(rc, table);
    rc->u.result_column.expr = star;
    rc->u.result_column.alias = NULL;
    return rc;
}

/* ================================================================== */
/*  Node builders — FROM / JOIN                                        */
/* ================================================================== */

LpNode *lp_make_from_table(LpParseContext *ctx, LpToken *name, LpToken *schema,
                            LpToken *alias) {
    LpNode *n = lp_node_new(ctx, LP_FROM_TABLE);
    if (!n) return NULL;
    node_pos_tok(n, name);
    resolve_nm_dbnm(ctx, name, schema, &n->u.from_table.name, &n->u.from_table.schema);
    /* The name is stored dequoted; keep whether it was a string so unparsing does not turn it into an identifier. */
    n->u.from_table.single_quoted =
        n->u.from_table.schema == NULL && name && name->z && name->n > 0 && name->z[0] == '\'';
    n->u.from_table.alias = alias ? lp_token_dequote(ctx, alias) : NULL;
    return n;
}

LpNode *lp_make_from_subquery(LpParseContext *ctx, LpNode *select, LpToken *alias) {
    LpNode *n = lp_node_new(ctx, LP_FROM_SUBQUERY);
    if (!n) return NULL;
    node_pos_node(n, select);
    n->u.from_subquery.select = select;
    n->u.from_subquery.alias = alias ? lp_token_str(ctx, alias) : NULL;
    return n;
}

void lp_from_subquery_set_columns(LpParseContext *ctx, LpNode *node, LpNodeList *cols) {
    (void)ctx;
    if (node && node->kind == LP_FROM_SUBQUERY && cols) {
        node->u.from_subquery.columns = *cols;
    }
}

LpNode *lp_make_join(LpParseContext *ctx, LpNode *left, LpNode *right,
                      int join_type, LpNode *on_expr, LpNodeList *using_cols) {
    LpNode *n = lp_node_new(ctx, LP_JOIN_CLAUSE);
    if (!n) return NULL;
    node_pos_node(n, left);
    n->u.join.left = left;
    n->u.join.right = right;
    n->u.join.join_type = join_type;
    n->u.join.on_expr = on_expr;
    if (using_cols) n->u.join.using_columns = *using_cols;
    return n;
}

/* ================================================================== */
/*  Node builders — ORDER BY / LIMIT                                   */
/* ================================================================== */

LpNode *lp_make_order_term(LpParseContext *ctx, LpNode *expr, int direction, int nulls) {
    LpNode *n = lp_node_new(ctx, LP_ORDER_TERM);
    if (!n) return NULL;
    node_pos_node(n, expr);
    n->u.order_term.expr = expr;
    n->u.order_term.direction = direction;
    n->u.order_term.nulls = nulls;
    return n;
}

LpNode *lp_make_limit(LpParseContext *ctx, LpNode *count, LpNode *offset) {
    LpNode *n = lp_node_new(ctx, LP_LIMIT);
    if (!n) return NULL;
    node_pos_node(n, count ? count : offset);
    n->u.limit.count = count;
    n->u.limit.offset = offset;
    return n;
}

/* ================================================================== */
/*  Node builders — Expressions                                        */
/* ================================================================== */

LpNode *lp_make_literal_int(LpParseContext *ctx, LpToken *tok) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_LITERAL_INT);
    if (!n) return NULL;
    node_pos_tok(n, tok);
    n->u.literal.value = lp_token_str(ctx, tok);
    return n;
}

LpNode *lp_make_literal_float(LpParseContext *ctx, LpToken *tok) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_LITERAL_FLOAT);
    if (!n) return NULL;
    node_pos_tok(n, tok);
    n->u.literal.value = lp_token_str(ctx, tok);
    return n;
}

LpNode *lp_make_literal_string(LpParseContext *ctx, LpToken *tok) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_LITERAL_STRING);
    if (!n) return NULL;
    node_pos_tok(n, tok);
    n->u.literal.value = lp_token_dequote(ctx, tok);
    return n;
}

LpNode *lp_make_literal_blob(LpParseContext *ctx, LpToken *tok) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_LITERAL_BLOB);
    if (!n) return NULL;
    node_pos_tok(n, tok);
    n->u.literal.value = lp_token_str(ctx, tok);
    return n;
}

LpNode *lp_make_literal_null(LpParseContext *ctx) {
    return lp_node_new(ctx, LP_EXPR_LITERAL_NULL);
}

LpNode *lp_make_literal_bool(LpParseContext *ctx, int value) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_LITERAL_BOOL);
    if (n) n->u.literal.value = value ? arena_strdup(ctx->arena, "TRUE") : arena_strdup(ctx->arena, "FALSE");
    return n;
}

/* Whether an identifier token is quoted ("x", `x`, [x] or 'x'). */
static unsigned int tok_quoted(LpToken *tok, unsigned int bit) {
    if (!tok || !tok->z || tok->n == 0) return 0;
    char q = tok->z[0];
    if (q == '[') return bit | (bit == LP_QUOTED_COLUMN ? LP_QUOTED_BRACKET : 0);
    return (q == '"' || q == '`' || q == '\'') ? bit : 0;
}

static int token_ci_eq(LpToken *tok, const char *s);

LpNode *lp_make_column_ref(LpParseContext *ctx, LpToken *name) {
    unsigned int quoted = tok_quoted(name, LP_QUOTED_COLUMN);
    if (!quoted && name && name->z) {
        if (token_ci_eq(name, "TRUE")) {
            LpNode *n = lp_make_literal_bool(ctx, 1);
            node_pos_tok(n, name);
            return n;
        }
        if (token_ci_eq(name, "FALSE")) {
            LpNode *n = lp_make_literal_bool(ctx, 0);
            node_pos_tok(n, name);
            return n;
        }
    }
    LpNode *n = lp_node_new(ctx, LP_EXPR_COLUMN_REF);
    if (!n) return NULL;
    node_pos_tok(n, name);
    n->u.column_ref.column = lp_token_dequote(ctx, name);
    n->u.column_ref.quoted = quoted;
    return n;
}

LpNode *lp_make_column_ref2(LpParseContext *ctx, LpToken *table, LpToken *column) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_COLUMN_REF);
    if (!n) return NULL;
    node_pos_tok(n, table);
    n->u.column_ref.table = lp_token_dequote(ctx, table);
    n->u.column_ref.column = lp_token_dequote(ctx, column);
    n->u.column_ref.quoted = tok_quoted(table, LP_QUOTED_TABLE) | tok_quoted(column, LP_QUOTED_COLUMN);
    return n;
}

LpNode *lp_make_column_ref3(LpParseContext *ctx, LpToken *schema,
                             LpToken *table, LpToken *column) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_COLUMN_REF);
    if (!n) return NULL;
    node_pos_tok(n, schema);
    n->u.column_ref.schema = lp_token_dequote(ctx, schema);
    n->u.column_ref.table = lp_token_dequote(ctx, table);
    n->u.column_ref.column = lp_token_dequote(ctx, column);
    n->u.column_ref.quoted = tok_quoted(schema, LP_QUOTED_SCHEMA) | tok_quoted(table, LP_QUOTED_TABLE) |
                             tok_quoted(column, LP_QUOTED_COLUMN);
    return n;
}

LpNode *lp_make_binary(LpParseContext *ctx, LpBinOp op, LpNode *left, LpNode *right) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_BINARY_OP);
    if (!n) return NULL;
    node_pos_node(n, left);
    n->u.binary.op = op;
    n->u.binary.left = left;
    n->u.binary.right = right;
    return n;
}

LpNode *lp_make_unary(LpParseContext *ctx, LpUnaryOp op, LpNode *operand) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_UNARY_OP);
    if (!n) return NULL;
    node_pos_node(n, operand);
    n->u.unary.op = op;
    n->u.unary.operand = operand;
    return n;
}

LpNode *lp_make_function(LpParseContext *ctx, LpToken *name,
                          LpNodeList *args, int distinct) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_FUNCTION);
    if (!n) return NULL;
    node_pos_tok(n, name);
    n->u.function.name = lp_token_str(ctx, name);
    if (args) n->u.function.args = *args;
    n->u.function.distinct = distinct;
    return n;
}

LpNode *lp_make_function_star(LpParseContext *ctx, LpToken *name) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_FUNCTION);
    if (!n) return NULL;
    node_pos_tok(n, name);
    n->u.function.name = lp_token_str(ctx, name);
    /* Add LP_EXPR_STAR as the single argument */
    LpNode *star = lp_node_new(ctx, LP_EXPR_STAR);
    if (star) lp_list_append(ctx, &n->u.function.args, star);
    return n;
}

LpNode *lp_make_cast(LpParseContext *ctx, LpNode *expr, LpToken *type_name) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_CAST);
    if (!n) return NULL;
    node_pos_node(n, expr);
    n->u.cast.expr = expr;
    n->u.cast.type_name = lp_token_str(ctx, type_name);
    return n;
}

LpNode *lp_make_try_cast(LpParseContext *ctx, LpNode *expr, LpToken *type_name) {
    LpNode *n = lp_make_cast(ctx, expr, type_name);
    if (n) n->u.cast.is_try = 1;
    return n;
}

LpNode *lp_make_typed_literal(LpParseContext *ctx, LpToken *type_kw, LpToken *str_tok) {
    LpNode *lit = lp_make_literal_string(ctx, str_tok);
    LpNode *n = lp_make_cast(ctx, lit, type_kw);
    if (!n) return NULL;
    node_pos_tok(n, type_kw);
    if (n->u.cast.type_name) {
        for (char *p = n->u.cast.type_name; *p; p++) {
            if (*p >= 'a' && *p <= 'z') *p = (char)(*p - ('a' - 'A'));
        }
    }
    return n;
}

LpNode *lp_make_interval(LpParseContext *ctx, LpToken *kw, LpNode *amount, LpToken *unit) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_INTERVAL);
    if (!n) return NULL;
    node_pos_tok(n, kw);
    n->u.interval.amount = amount;
    n->u.interval.unit = unit ? lp_token_str(ctx, unit) : NULL;
    return n;
}

LpNode *lp_make_named_call(LpParseContext *ctx, LpToken *at, const char *name, LpNode *a, LpNode *b, LpNode *c) {
    LpNodeList args = lp_list_new();
    lp_list_append(ctx, &args, a);
    lp_list_append(ctx, &args, b);
    if (c) lp_list_append(ctx, &args, c);
    LpToken called = *at;
    if (name) {
        called.z = name;
        called.n = (unsigned int)strlen(name);
    }
    LpNode *n = lp_make_function(ctx, &called, &args, 0);
    if (n && a) node_pos_node(n, a);
    /* strpos and date_part stand for a keyword form DuckDB names as written; substring's name is the same either way. */
    if (n && name) n->u.function.keyword_form = 1;
    return n;
}

LpNode *lp_make_intdiv(LpParseContext *ctx, LpToken *op, LpNode *left, LpNode *right) {
    LpNodeList args = lp_list_new();
    lp_list_append(ctx, &args, left);
    lp_list_append(ctx, &args, right);
    LpToken name = *op;
    name.z = "\"//\"";
    name.n = 4;
    LpNode *n = lp_make_function(ctx, &name, &args, 0);
    if (n && left) node_pos_node(n, left);
    return n;
}

LpNode *lp_make_qnumber(LpParseContext *ctx, LpToken *tok) {
    char *plain = (char *)arena_zeroalloc(ctx->arena, (size_t)tok->n + 1);
    if (!plain) return NULL;
    int hex = tok->n > 1 && tok->z[0] == '0' && (tok->z[1] == 'x' || tok->z[1] == 'X');
    int is_float = 0;
    unsigned int j = 0;
    for (unsigned int i = 0; i < tok->n; i++) {
        char c = tok->z[i];
        if (c == '_') {
            /* A separator sits between two digits, as DuckDB reads one; a hex number has none. */
            int ok = !hex && i > 0 && i + 1 < tok->n && isdigit((unsigned char)tok->z[i - 1]) &&
                     isdigit((unsigned char)tok->z[i + 1]);
            if (!ok) {
                lp_error(ctx, LP_ERR_SYNTAX, lp_token_end(tok), "%u:%u: misplaced digit separator: %.*s",
                         tok->pos.line, tok->pos.col, (int)tok->n, tok->z);
                return NULL;
            }
            continue;
        }
        if (!hex && (c == '.' || c == 'e' || c == 'E')) is_float = 1;
        plain[j++] = c;
    }
    LpToken number = *tok;
    number.z = plain;
    number.n = j;
    return is_float ? lp_make_literal_float(ctx, &number) : lp_make_literal_int(ctx, &number);
}

LpNode *lp_make_collate(LpParseContext *ctx, LpNode *expr, LpToken *collation) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_COLLATE);
    if (!n) return NULL;
    node_pos_node(n, expr);
    n->u.collate.expr = expr;
    n->u.collate.collation = lp_token_str(ctx, collation);
    return n;
}

LpNode *lp_make_between(LpParseContext *ctx, LpNode *expr,
                         LpNode *low, LpNode *high, int is_not) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_BETWEEN);
    if (!n) return NULL;
    node_pos_node(n, expr);
    n->u.between.expr = expr;
    n->u.between.low = low;
    n->u.between.high = high;
    n->u.between.is_not = is_not;
    return n;
}

LpNode *lp_make_in_list(LpParseContext *ctx, LpNode *expr,
                         LpNodeList *values, int is_not) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_IN);
    if (!n) return NULL;
    node_pos_node(n, expr);
    n->u.in.expr = expr;
    if (values) n->u.in.values = *values;
    n->u.in.is_not = is_not;
    return n;
}

LpNode *lp_make_in_select(LpParseContext *ctx, LpNode *expr,
                           LpNode *select, int is_not) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_IN);
    if (!n) return NULL;
    node_pos_node(n, expr);
    n->u.in.expr = expr;
    n->u.in.select = select;
    n->u.in.is_not = is_not;
    return n;
}

LpNode *lp_make_exists(LpParseContext *ctx, LpNode *select) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_EXISTS);
    if (!n) return NULL;
    node_pos_node(n, select);
    n->u.exists.select = select;
    return n;
}

LpNode *lp_make_subquery(LpParseContext *ctx, LpNode *select) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_SUBQUERY);
    if (!n) return NULL;
    node_pos_node(n, select);
    n->u.subquery.select = select;
    return n;
}

LpNode *lp_make_case(LpParseContext *ctx, LpNode *operand,
                      LpNodeList *when_list, LpNode *else_expr) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_CASE);
    if (!n) return NULL;
    node_pos_node(n, operand); /* NULL operand is ok — pos stays zero */
    n->u.case_.operand = operand;
    if (when_list) n->u.case_.when_exprs = *when_list;
    n->u.case_.else_expr = else_expr;
    return n;
}

LpNode *lp_make_raise(LpParseContext *ctx, LpRaiseType type, LpNode *message) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_RAISE);
    if (!n) return NULL;
    n->u.raise.type = type;
    n->u.raise.message = message;
    return n;
}

LpNode *lp_make_variable(LpParseContext *ctx, LpToken *tok) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_VARIABLE);
    if (!n) return NULL;
    node_pos_tok(n, tok);
    n->u.variable.name = lp_token_str(ctx, tok);
    return n;
}

LpNode *lp_make_star(LpParseContext *ctx) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_STAR);
    if (n) n->u.star.table = NULL;
    return n;
}

LpNode *lp_make_table_star(LpParseContext *ctx, LpToken *table) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_STAR);
    if (!n) return NULL;
    node_pos_tok(n, table);
    n->u.star.table = lp_token_dequote(ctx, table);
    return n;
}

static int token_ci_eq(LpToken *tok, const char *s) {
    size_t slen = strlen(s);
    if (tok->n != (unsigned int)slen) return 0;
    for (unsigned int i = 0; i < tok->n; i++) {
        if (toupper((unsigned char)tok->z[i]) != toupper((unsigned char)s[i])) return 0;
    }
    return 1;
}

LpNode *lp_make_like(LpParseContext *ctx, LpNode *expr, LpNode *pattern,
                      LpNode *escape, LpToken *op, int is_not) {
    LpBinOp binop = LP_OP_LIKE;
    if (token_ci_eq(op, "ILIKE")) binop = LP_OP_ILIKE;
    else if (token_ci_eq(op, "GLOB")) binop = LP_OP_GLOB;
    else if (token_ci_eq(op, "MATCH")) binop = LP_OP_MATCH;
    else if (token_ci_eq(op, "REGEXP")) binop = LP_OP_REGEXP;

    LpNode *n = lp_node_new(ctx, LP_EXPR_BINARY_OP);
    if (!n) return NULL;
    node_pos_node(n, expr);
    n->u.binary.op = binop;
    n->u.binary.left = expr;
    n->u.binary.right = pattern;
    n->u.binary.escape = escape;

    if (is_not) {
        LpNode *not_node = lp_node_new(ctx, LP_EXPR_UNARY_OP);
        if (!not_node) return n;
        not_node->u.unary.op = LP_UOP_NOT;
        not_node->u.unary.operand = n;
        return not_node;
    }
    return n;
}

LpNode *lp_make_isnull(LpParseContext *ctx, LpNode *expr, int is_notnull) {
    LpNode *null_lit = lp_node_new(ctx, LP_EXPR_LITERAL_NULL);
    if (!null_lit) return NULL;
    LpNode *n = lp_node_new(ctx, LP_EXPR_BINARY_OP);
    if (!n) return NULL;
    node_pos_node(n, expr);
    n->u.binary.op = is_notnull ? LP_OP_ISNOT : LP_OP_IS;
    n->u.binary.left = expr;
    n->u.binary.right = null_lit;
    return n;
}

LpNode *lp_make_is(LpParseContext *ctx, LpNode *left, LpNode *right, int is_not) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_BINARY_OP);
    if (!n) return NULL;
    node_pos_node(n, left);
    n->u.binary.op = is_not ? LP_OP_ISNOT : LP_OP_IS;
    n->u.binary.left = left;
    n->u.binary.right = right;
    return n;
}

LpNode *lp_make_vector(LpParseContext *ctx, LpNodeList *values) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_VECTOR);
    if (!n) return NULL;
    if (values) n->u.vector.values = *values;
    return n;
}

LpNode *lp_make_grouping_sets(LpParseContext *ctx, LpToken *words, LpNodeList *sets) {
    LpNode *n = lp_make_function(ctx, words, sets, 0);
    /* However it is spaced and spelled. */
    if (n) n->u.function.name = arena_strdup(ctx->arena, "GROUPING SETS");
    return n;
}

/* A name and nothing else, even if it is `true`. `table` may be NULL. */
LpNode *lp_make_name(LpParseContext *ctx, LpToken *table, LpToken *column) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_COLUMN_REF);
    if (!n) return NULL;
    node_pos_tok(n, table ? table : column);
    if (table) n->u.column_ref.table = lp_token_dequote(ctx, table);
    n->u.column_ref.column = lp_token_dequote(ctx, column);
    n->u.column_ref.quoted = LP_QUOTED_COLUMN | (table ? LP_QUOTED_TABLE : 0);
    return n;
}

/* ================================================================== */
/*  Node builders — INSERT                                             */
/* ================================================================== */

LpNode *lp_make_insert(LpParseContext *ctx, int or_conflict,
                        LpToken *table, LpToken *schema, LpToken *alias,
                        LpNodeList *columns, LpNode *source,
                        LpNode *upsert, LpNodeList *returning) {
    LpNode *n = lp_node_new(ctx, LP_STMT_INSERT);
    if (!n) return NULL;
    node_pos_tok(n, table);
    n->u.insert.or_conflict = or_conflict;
    /* Called from xfullname — name/schema already resolved */
    n->u.insert.table = lp_token_dequote(ctx, table);
    n->u.insert.schema = schema ? lp_token_dequote(ctx, schema) : NULL;
    n->u.insert.alias = alias ? lp_token_dequote(ctx, alias) : NULL;
    if (columns) n->u.insert.columns = *columns;
    n->u.insert.source = source;
    n->u.insert.upsert = upsert;
    if (returning) n->u.insert.returning = *returning;
    return n;
}

/* ================================================================== */
/*  Node builders — UPDATE                                             */
/* ================================================================== */

LpNode *lp_make_update(LpParseContext *ctx, int or_conflict,
                        LpToken *table, LpToken *schema, LpToken *alias,
                        LpNodeList *set_clauses, LpNode *from,
                        LpNode *where, LpNodeList *order_by, LpNode *limit,
                        LpNodeList *returning) {
    LpNode *n = lp_node_new(ctx, LP_STMT_UPDATE);
    if (!n) return NULL;
    node_pos_tok(n, table);
    n->u.update.or_conflict = or_conflict;
    /* Called from xfullname — name/schema already resolved */
    n->u.update.table = lp_token_dequote(ctx, table);
    n->u.update.schema = schema ? lp_token_dequote(ctx, schema) : NULL;
    n->u.update.alias = alias ? lp_token_dequote(ctx, alias) : NULL;
    if (set_clauses) n->u.update.set_clauses = *set_clauses;
    n->u.update.from = from;
    n->u.update.where = where;
    if (order_by) n->u.update.order_by = *order_by;
    n->u.update.limit = limit;
    if (returning) n->u.update.returning = *returning;
    return n;
}

/* ================================================================== */
/*  Node builders — DELETE                                             */
/* ================================================================== */

LpNode *lp_make_delete(LpParseContext *ctx,
                        LpToken *table, LpToken *schema, LpToken *alias,
                        LpNode *where, LpNodeList *order_by, LpNode *limit,
                        LpNodeList *returning) {
    LpNode *n = lp_node_new(ctx, LP_STMT_DELETE);
    if (!n) return NULL;
    node_pos_tok(n, table);
    /* Called from xfullname — name/schema already resolved */
    n->u.del.table = lp_token_dequote(ctx, table);
    n->u.del.schema = schema ? lp_token_dequote(ctx, schema) : NULL;
    n->u.del.alias = alias ? lp_token_dequote(ctx, alias) : NULL;
    n->u.del.where = where;
    if (order_by) n->u.del.order_by = *order_by;
    n->u.del.limit = limit;
    if (returning) n->u.del.returning = *returning;
    return n;
}

/* ================================================================== */
/*  Node builders — SET clause                                         */
/* ================================================================== */

LpNode *lp_make_set_clause(LpParseContext *ctx, LpToken *column, LpNode *expr) {
    LpNode *n = lp_node_new(ctx, LP_SET_CLAUSE);
    if (!n) return NULL;
    node_pos_tok(n, column);
    n->u.set_clause.column = lp_token_str(ctx, column);
    n->u.set_clause.expr = expr;
    return n;
}

LpNode *lp_make_set_clause_multi(LpParseContext *ctx, LpNodeList *columns, LpNode *expr) {
    LpNode *n = lp_node_new(ctx, LP_SET_CLAUSE);
    if (!n) return NULL;
    if (columns) n->u.set_clause.columns = *columns;
    n->u.set_clause.expr = expr;
    return n;
}

/* ================================================================== */
/*  Node builders — CREATE TABLE                                       */
/* ================================================================== */

void lp_begin_create_table(LpParseContext *ctx, LpToken *name, LpToken *schema,
                            int temp, int if_not_exists) {
    LpNode *n = lp_node_new(ctx, LP_STMT_CREATE_TABLE);
    if (!n) return;
    node_pos_tok(n, name);
    resolve_nm_dbnm(ctx, name, schema, &n->u.create_table.name, &n->u.create_table.schema);
    n->u.create_table.temp = temp;
    n->u.create_table.if_not_exists = if_not_exists;
    ctx->cur_table = n;
    ctx->cur_column = NULL;
}

void lp_end_create_table(LpParseContext *ctx, int options) {
    if (!ctx->cur_table) return;
    if (ctx->cur_table->kind == LP_STMT_CREATE_TABLE) {
        ctx->cur_table->u.create_table.options = options;
    }
    ctx->result = ctx->cur_table;
}

void lp_create_table_as(LpParseContext *ctx, LpNode *select) {
    if (!ctx->cur_table) return;
    ctx->cur_table->u.create_table.as_select = select;
}

/* ================================================================== */
/*  Node builders — Column definitions                                 */
/* ================================================================== */

void lp_add_column(LpParseContext *ctx, LpToken *name, LpToken *type_name) {
    LpNode *col = lp_node_new(ctx, LP_COLUMN_DEF);
    if (!col) return;
    node_pos_tok(col, name);
    col->u.column_def.name = lp_token_dequote(ctx, name);
    col->u.column_def.type_name = type_name ? lp_token_str(ctx, type_name) : NULL;
    if (ctx->cur_table && ctx->cur_table->kind == LP_STMT_CREATE_TABLE) {
        lp_list_append(ctx, &ctx->cur_table->u.create_table.columns, col);
    }
    ctx->cur_column = col;
}

static LpNode *make_column_constraint(LpParseContext *ctx, LpColConsType type) {
    LpNode *c = lp_node_new(ctx, LP_COLUMN_CONSTRAINT);
    if (!c) return NULL;
    c->u.column_constraint.type = type;
    c->u.column_constraint.name = ctx->cur_constraint_name;
    ctx->cur_constraint_name = NULL;
    return c;
}

void lp_add_column_constraint_pk(LpParseContext *ctx, int sort_order, int conflict, int autoinc) {
    if (!ctx->cur_column) return;
    LpNode *c = make_column_constraint(ctx, LP_CCONS_PRIMARY_KEY);
    if (!c) return;
    c->u.column_constraint.sort_order = sort_order;
    c->u.column_constraint.conflict_action = conflict;
    c->u.column_constraint.is_autoinc = autoinc;
    lp_list_append(ctx, &ctx->cur_column->u.column_def.constraints, c);
}

void lp_add_column_constraint_notnull(LpParseContext *ctx, int conflict) {
    if (!ctx->cur_column) return;
    LpNode *c = make_column_constraint(ctx, LP_CCONS_NOT_NULL);
    if (!c) return;
    c->u.column_constraint.conflict_action = conflict;
    lp_list_append(ctx, &ctx->cur_column->u.column_def.constraints, c);
}

void lp_add_column_constraint_unique(LpParseContext *ctx, int conflict) {
    if (!ctx->cur_column) return;
    LpNode *c = make_column_constraint(ctx, LP_CCONS_UNIQUE);
    if (!c) return;
    c->u.column_constraint.conflict_action = conflict;
    lp_list_append(ctx, &ctx->cur_column->u.column_def.constraints, c);
}

void lp_add_column_constraint_check(LpParseContext *ctx, LpNode *expr) {
    if (!ctx->cur_column) return;
    LpNode *c = make_column_constraint(ctx, LP_CCONS_CHECK);
    if (!c) return;
    c->u.column_constraint.expr = expr;
    lp_list_append(ctx, &ctx->cur_column->u.column_def.constraints, c);
}

void lp_add_column_constraint_default(LpParseContext *ctx, LpNode *expr) {
    if (!ctx->cur_column) return;
    LpNode *c = make_column_constraint(ctx, LP_CCONS_DEFAULT);
    if (!c) return;
    c->u.column_constraint.expr = expr;
    lp_list_append(ctx, &ctx->cur_column->u.column_def.constraints, c);
}

void lp_add_column_constraint_default_id(LpParseContext *ctx, LpToken *id) {
    if (!ctx->cur_column) return;
    LpNode *c = make_column_constraint(ctx, LP_CCONS_DEFAULT);
    if (!c) return;
    /* Wrap the id as a column ref expression */
    LpNode *expr = lp_make_column_ref(ctx, id);
    c->u.column_constraint.expr = expr;
    lp_list_append(ctx, &ctx->cur_column->u.column_def.constraints, c);
}

void lp_add_column_constraint_references(LpParseContext *ctx, LpNode *fk) {
    if (!ctx->cur_column) return;
    LpNode *c = make_column_constraint(ctx, LP_CCONS_REFERENCES);
    if (!c) return;
    c->u.column_constraint.fk = fk;
    lp_list_append(ctx, &ctx->cur_column->u.column_def.constraints, c);
}

void lp_add_column_constraint_collate(LpParseContext *ctx, LpToken *collation) {
    if (!ctx->cur_column) return;
    LpNode *c = make_column_constraint(ctx, LP_CCONS_COLLATE);
    if (!c) return;
    c->u.column_constraint.collation = lp_token_str(ctx, collation);
    lp_list_append(ctx, &ctx->cur_column->u.column_def.constraints, c);
}

void lp_add_column_constraint_generated(LpParseContext *ctx, LpNode *expr, int stored) {
    if (!ctx->cur_column) return;
    LpNode *c = make_column_constraint(ctx, LP_CCONS_GENERATED);
    if (!c) return;
    c->u.column_constraint.expr = expr;
    c->u.column_constraint.generated_type = stored;
    lp_list_append(ctx, &ctx->cur_column->u.column_def.constraints, c);
}

void lp_add_column_constraint_null(LpParseContext *ctx) {
    if (!ctx->cur_column) return;
    LpNode *c = make_column_constraint(ctx, LP_CCONS_NULL);
    if (!c) return;
    lp_list_append(ctx, &ctx->cur_column->u.column_def.constraints, c);
}

void lp_set_constraint_name(LpParseContext *ctx, LpToken *name) {
    ctx->cur_constraint_name = lp_token_str(ctx, name);
}

/* ================================================================== */
/*  Node builders — Table constraints                                  */
/* ================================================================== */

static LpNode *make_table_constraint(LpParseContext *ctx, LpTableConsType type) {
    LpNode *c = lp_node_new(ctx, LP_TABLE_CONSTRAINT);
    if (!c) return NULL;
    c->u.table_constraint.type = type;
    c->u.table_constraint.name = ctx->cur_constraint_name;
    ctx->cur_constraint_name = NULL;
    return c;
}

void lp_add_table_constraint_pk(LpParseContext *ctx, LpNodeList *columns,
                                 int conflict, int autoinc) {
    if (!ctx->cur_table) return;
    LpNode *c = make_table_constraint(ctx, LP_TCONS_PRIMARY_KEY);
    if (!c) return;
    if (columns) c->u.table_constraint.columns = *columns;
    c->u.table_constraint.conflict_action = conflict;
    c->u.table_constraint.is_autoinc = autoinc;
    lp_list_append(ctx, &ctx->cur_table->u.create_table.constraints, c);
}

void lp_add_table_constraint_unique(LpParseContext *ctx, LpNodeList *columns,
                                     int conflict) {
    if (!ctx->cur_table) return;
    LpNode *c = make_table_constraint(ctx, LP_TCONS_UNIQUE);
    if (!c) return;
    if (columns) c->u.table_constraint.columns = *columns;
    c->u.table_constraint.conflict_action = conflict;
    lp_list_append(ctx, &ctx->cur_table->u.create_table.constraints, c);
}

void lp_add_table_constraint_check(LpParseContext *ctx, LpNode *expr, int conflict) {
    if (!ctx->cur_table) return;
    LpNode *c = make_table_constraint(ctx, LP_TCONS_CHECK);
    if (!c) return;
    c->u.table_constraint.expr = expr;
    c->u.table_constraint.conflict_action = conflict;
    lp_list_append(ctx, &ctx->cur_table->u.create_table.constraints, c);
}

void lp_add_table_constraint_fk(LpParseContext *ctx, LpNodeList *from_cols,
                                 LpNode *fk, int defer) {
    if (!ctx->cur_table) return;
    LpNode *c = make_table_constraint(ctx, LP_TCONS_FOREIGN_KEY);
    if (!c) return;
    if (from_cols) c->u.table_constraint.columns = *from_cols;
    c->u.table_constraint.fk = fk;
    if (fk && fk->kind == LP_FOREIGN_KEY) {
        fk->u.foreign_key.deferrable = defer;
    }
    lp_list_append(ctx, &ctx->cur_table->u.create_table.constraints, c);
}

/* ================================================================== */
/*  Node builders — Foreign key                                        */
/* ================================================================== */

LpNode *lp_make_foreign_key(LpParseContext *ctx, LpToken *table,
                             LpNodeList *columns, int refargs) {
    LpNode *n = lp_node_new(ctx, LP_FOREIGN_KEY);
    if (!n) return NULL;
    node_pos_tok(n, table);
    n->u.foreign_key.table = lp_token_str(ctx, table);
    if (columns) n->u.foreign_key.columns = *columns;
    /* Decode refargs: bits 0-7 = on_delete, bits 8-15 = on_update */
    n->u.foreign_key.on_delete = (LpFKAction)(refargs & 0xff);
    n->u.foreign_key.on_update = (LpFKAction)((refargs >> 8) & 0xff);
    return n;
}

int lp_fk_refargs_combine(int prev, int action, int mask) {
    return (prev & ~mask) | action;
}

/* ================================================================== */
/*  Node builders — CREATE INDEX                                       */
/* ================================================================== */

LpNode *lp_make_create_index(LpParseContext *ctx, LpToken *name, LpToken *schema,
                              LpToken *table, LpNodeList *columns,
                              int unique, int if_not_exists, LpNode *where) {
    LpNode *n = lp_node_new(ctx, LP_STMT_CREATE_INDEX);
    if (!n) return NULL;
    node_pos_tok(n, name);
    resolve_nm_dbnm(ctx, name, schema, &n->u.create_index.name, &n->u.create_index.schema);
    n->u.create_index.table = lp_token_str(ctx, table);
    if (columns) n->u.create_index.columns = *columns;
    n->u.create_index.is_unique = unique;
    n->u.create_index.if_not_exists = if_not_exists;
    n->u.create_index.where = where;
    return n;
}

/* ================================================================== */
/*  Node builders — Index column                                       */
/* ================================================================== */

LpNode *lp_make_index_column(LpParseContext *ctx, LpNode *expr,
                              LpToken *collation, int sort_order) {
    LpNode *n = lp_node_new(ctx, LP_INDEX_COLUMN);
    if (!n) return NULL;
    node_pos_node(n, expr);
    n->u.index_column.expr = expr;
    n->u.index_column.collation = collation ? lp_token_str(ctx, collation) : NULL;
    n->u.index_column.sort_order = sort_order;
    return n;
}

/* ================================================================== */
/*  Node builders — CREATE VIEW                                        */
/* ================================================================== */

LpNode *lp_make_create_view(LpParseContext *ctx, LpToken *name, LpToken *schema,
                             LpNodeList *col_names, LpNode *select,
                             int temp, int if_not_exists) {
    LpNode *n = lp_node_new(ctx, LP_STMT_CREATE_VIEW);
    if (!n) return NULL;
    node_pos_tok(n, name);
    resolve_nm_dbnm(ctx, name, schema, &n->u.create_view.name, &n->u.create_view.schema);
    if (col_names) n->u.create_view.col_names = *col_names;
    n->u.create_view.select = select;
    n->u.create_view.temp = temp;
    n->u.create_view.if_not_exists = if_not_exists;
    return n;
}

/* ================================================================== */
/*  Node builders — DROP                                               */
/* ================================================================== */

LpNode *lp_make_drop(LpParseContext *ctx, LpDropType target,
                      LpToken *name, LpToken *schema, int if_exists) {
    LpNode *n = lp_node_new(ctx, LP_STMT_DROP);
    if (!n) return NULL;
    node_pos_tok(n, name);
    n->u.drop.target = target;
    /* Called from fullname — name/schema already resolved */
    n->u.drop.name = lp_token_dequote(ctx, name);
    n->u.drop.schema = schema ? lp_token_dequote(ctx, schema) : NULL;
    n->u.drop.if_exists = if_exists;
    return n;
}

/* ================================================================== */
/*  Node builders — CREATE TRIGGER                                     */
/* ================================================================== */

LpNode *lp_make_create_trigger(LpParseContext *ctx, LpToken *name, LpToken *schema,
                                int temp, int if_not_exists,
                                int time, int event, LpToken *table,
                                LpNodeList *update_cols, LpNode *when,
                                LpNodeList *body) {
    LpNode *n = lp_node_new(ctx, LP_STMT_CREATE_TRIGGER);
    if (!n) return NULL;
    node_pos_tok(n, name);
    resolve_nm_dbnm(ctx, name, schema, &n->u.create_trigger.name, &n->u.create_trigger.schema);
    n->u.create_trigger.temp = temp;
    n->u.create_trigger.if_not_exists = if_not_exists;
    n->u.create_trigger.time = (LpTriggerTime)time;
    n->u.create_trigger.event = (LpTriggerEvent)event;
    n->u.create_trigger.table_name = lp_token_str(ctx, table);
    if (update_cols) n->u.create_trigger.update_columns = *update_cols;
    n->u.create_trigger.when = when;
    if (body) n->u.create_trigger.body = *body;
    return n;
}

LpNode *lp_make_trigger_cmd(LpParseContext *ctx, LpNode *stmt) {
    LpNode *n = lp_node_new(ctx, LP_TRIGGER_CMD);
    if (!n) return NULL;
    node_pos_node(n, stmt);
    n->u.trigger_cmd.stmt = stmt;
    return n;
}

/* ================================================================== */
/*  Node builders — CREATE VIRTUAL TABLE                               */
/* ================================================================== */

LpNode *lp_make_create_vtable(LpParseContext *ctx, LpToken *name, LpToken *schema,
                               LpToken *module, int if_not_exists) {
    LpNode *n = lp_node_new(ctx, LP_STMT_CREATE_VTABLE);
    if (!n) return NULL;
    node_pos_tok(n, name);
    resolve_nm_dbnm(ctx, name, schema, &n->u.create_vtable.name, &n->u.create_vtable.schema);
    n->u.create_vtable.if_not_exists = if_not_exists;
    n->u.create_vtable.module = lp_token_str(ctx, module);
    return n;
}

void lp_vtable_add_arg(LpParseContext *ctx, LpNode *vtable, LpToken *arg) {
    if (!vtable || vtable->kind != LP_STMT_CREATE_VTABLE) return;
    char *arg_str = lp_token_str(ctx, arg);
    if (!arg_str) return;
    if (vtable->u.create_vtable.module_args) {
        /* Append with comma separator */
        size_t old_len = strlen(vtable->u.create_vtable.module_args);
        size_t arg_len = strlen(arg_str);
        char *new_args = (char *)arena_alloc(ctx->arena, old_len + arg_len + 3);
        if (!new_args) return;
        memcpy(new_args, vtable->u.create_vtable.module_args, old_len);
        new_args[old_len] = ',';
        new_args[old_len + 1] = ' ';
        memcpy(new_args + old_len + 2, arg_str, arg_len);
        new_args[old_len + arg_len + 2] = '\0';
        vtable->u.create_vtable.module_args = new_args;
    } else {
        vtable->u.create_vtable.module_args = arg_str;
    }
}

/* ================================================================== */
/*  Node builders — PRAGMA                                             */
/* ================================================================== */

LpNode *lp_make_pragma(LpParseContext *ctx, LpToken *name, LpToken *schema,
                        LpToken *value, int is_neg) {
    LpNode *n = lp_node_new(ctx, LP_STMT_PRAGMA);
    if (!n) return NULL;
    node_pos_tok(n, name);
    resolve_nm_dbnm(ctx, name, schema, &n->u.pragma.name, &n->u.pragma.schema);
    n->u.pragma.value = value ? lp_token_str(ctx, value) : NULL;
    n->u.pragma.is_neg = is_neg;
    return n;
}

/* ================================================================== */
/*  Node builders — VACUUM                                             */
/* ================================================================== */

LpNode *lp_make_vacuum(LpParseContext *ctx, LpToken *schema, LpNode *into) {
    LpNode *n = lp_node_new(ctx, LP_STMT_VACUUM);
    if (!n) return NULL;
    node_pos_tok(n, schema);
    n->u.vacuum.schema = schema ? lp_token_str(ctx, schema) : NULL;
    n->u.vacuum.into = into;
    return n;
}

/* ================================================================== */
/*  Node builders — REINDEX / ANALYZE                                  */
/* ================================================================== */

LpNode *lp_make_reindex(LpParseContext *ctx, LpToken *name, LpToken *schema) {
    LpNode *n = lp_node_new(ctx, LP_STMT_REINDEX);
    if (!n) return NULL;
    node_pos_tok(n, name);
    resolve_nm_dbnm(ctx, name, schema, &n->u.reindex.name, &n->u.reindex.schema);
    return n;
}

LpNode *lp_make_analyze(LpParseContext *ctx, LpToken *name, LpToken *schema) {
    LpNode *n = lp_node_new(ctx, LP_STMT_ANALYZE);
    if (!n) return NULL;
    node_pos_tok(n, name);
    resolve_nm_dbnm(ctx, name, schema, &n->u.reindex.name, &n->u.reindex.schema);
    return n;
}

/* ================================================================== */
/*  Node builders — ATTACH / DETACH                                    */
/* ================================================================== */

LpNode *lp_make_attach(LpParseContext *ctx, LpNode *filename, LpNode *dbname, LpNode *key) {
    LpNode *n = lp_node_new(ctx, LP_STMT_ATTACH);
    if (!n) return NULL;
    node_pos_node(n, filename);
    n->u.attach.filename = filename;
    n->u.attach.dbname = dbname;
    n->u.attach.key = key;
    return n;
}

LpNode *lp_make_detach(LpParseContext *ctx, LpNode *dbname) {
    LpNode *n = lp_node_new(ctx, LP_STMT_DETACH);
    if (!n) return NULL;
    node_pos_node(n, dbname);
    n->u.detach.dbname = dbname;
    return n;
}

/* ================================================================== */
/*  Node builders — ALTER TABLE                                        */
/* ================================================================== */

LpNode *lp_make_alter_rename(LpParseContext *ctx, LpToken *table, LpToken *schema,
                              LpToken *new_name) {
    LpNode *n = lp_node_new(ctx, LP_STMT_ALTER);
    if (!n) return NULL;
    node_pos_tok(n, table);
    n->u.alter.alter_type = LP_ALTER_RENAME_TABLE;
    /* fullname already resolves name/schema correctly */
    n->u.alter.table_name = lp_token_dequote(ctx, table);
    n->u.alter.schema = schema ? lp_token_dequote(ctx, schema) : NULL;
    n->u.alter.new_name = lp_token_dequote(ctx, new_name);
    return n;
}

LpNode *lp_make_alter_add_column(LpParseContext *ctx, LpToken *table, LpToken *schema) {
    LpNode *n = lp_node_new(ctx, LP_STMT_ALTER);
    if (!n) return NULL;
    node_pos_tok(n, table);
    n->u.alter.alter_type = LP_ALTER_ADD_COLUMN;
    n->u.alter.table_name = lp_token_dequote(ctx, table);
    n->u.alter.schema = schema ? lp_token_dequote(ctx, schema) : NULL;
    n->u.alter.column_def = ctx->cur_column;
    return n;
}

LpNode *lp_make_alter_drop_column(LpParseContext *ctx, LpToken *table, LpToken *schema,
                                   LpToken *column) {
    LpNode *n = lp_node_new(ctx, LP_STMT_ALTER);
    if (!n) return NULL;
    node_pos_tok(n, table);
    n->u.alter.alter_type = LP_ALTER_DROP_COLUMN;
    n->u.alter.table_name = lp_token_dequote(ctx, table);
    n->u.alter.schema = schema ? lp_token_dequote(ctx, schema) : NULL;
    n->u.alter.column_name = lp_token_dequote(ctx, column);
    return n;
}

LpNode *lp_make_alter_rename_column(LpParseContext *ctx, LpToken *table, LpToken *schema,
                                     LpToken *old_name, LpToken *new_name) {
    LpNode *n = lp_node_new(ctx, LP_STMT_ALTER);
    if (!n) return NULL;
    node_pos_tok(n, table);
    n->u.alter.alter_type = LP_ALTER_RENAME_COLUMN;
    n->u.alter.table_name = lp_token_dequote(ctx, table);
    n->u.alter.schema = schema ? lp_token_dequote(ctx, schema) : NULL;
    n->u.alter.column_name = lp_token_dequote(ctx, old_name);
    n->u.alter.new_name = lp_token_dequote(ctx, new_name);
    return n;
}

/* ================================================================== */
/*  Node builders — EXPLAIN                                            */
/* ================================================================== */

LpNode *lp_make_explain(LpParseContext *ctx, int is_query_plan, LpNode *stmt) {
    LpNode *n = lp_node_new(ctx, LP_STMT_EXPLAIN);
    if (!n) return NULL;
    node_pos_node(n, stmt);
    n->u.explain.is_query_plan = is_query_plan;
    n->u.explain.stmt = stmt;
    return n;
}

/* ================================================================== */
/*  Node builders — CTE (WITH)                                         */
/* ================================================================== */

LpNode *lp_make_cte(LpParseContext *ctx, LpToken *name, LpNodeList *columns,
                     LpNode *select, LpMaterialized mat) {
    LpNode *n = lp_node_new(ctx, LP_CTE);
    if (!n) return NULL;
    node_pos_tok(n, name);
    n->u.cte.name = lp_token_str(ctx, name);
    if (columns) n->u.cte.columns = *columns;
    n->u.cte.select = select;
    n->u.cte.materialized = mat;
    return n;
}

LpNode *lp_make_with(LpParseContext *ctx, int recursive, LpNodeList *ctes) {
    LpNode *n = lp_node_new(ctx, LP_WITH);
    if (!n) return NULL;
    n->u.with.recursive = recursive;
    if (ctes) n->u.with.ctes = *ctes;
    return n;
}

/* ================================================================== */
/*  Node builders — UPSERT                                             */
/* ================================================================== */

LpNode *lp_make_upsert(LpParseContext *ctx, LpNodeList *target,
                        LpNode *target_where, LpNodeList *set_clauses,
                        LpNode *where, LpNode *next) {
    LpNode *n = lp_node_new(ctx, LP_UPSERT);
    if (!n) return NULL;
    if (target) n->u.upsert.conflict_target = *target;
    n->u.upsert.conflict_where = target_where;
    if (set_clauses) n->u.upsert.set_clauses = *set_clauses;
    n->u.upsert.where = where;
    n->u.upsert.next = next;
    return n;
}

/* ================================================================== */
/*  Node builders — RETURNING                                          */
/* ================================================================== */

LpNode *lp_make_returning(LpParseContext *ctx, LpNodeList *columns) {
    LpNode *n = lp_node_new(ctx, LP_RETURNING);
    if (!n) return NULL;
    if (columns) n->u.returning.columns = *columns;
    return n;
}

/* ================================================================== */
/*  Node builders — Window functions                                   */
/* ================================================================== */

LpNode *lp_make_window_def(LpParseContext *ctx, LpToken *name,
                            LpNodeList *partition_by, LpNodeList *order_by,
                            LpNode *frame, LpToken *base_name) {
    LpNode *n = lp_node_new(ctx, LP_WINDOW_DEF);
    if (!n) return NULL;
    node_pos_tok(n, name);
    n->u.window_def.name = name ? lp_token_str(ctx, name) : NULL;
    n->u.window_def.base_name = base_name ? lp_token_str(ctx, base_name) : NULL;
    if (partition_by) n->u.window_def.partition_by = *partition_by;
    if (order_by) n->u.window_def.order_by = *order_by;
    n->u.window_def.frame = frame;
    return n;
}

LpNode *lp_make_window_frame(LpParseContext *ctx, LpFrameType type,
                              LpNode *start, LpNode *end, LpExcludeType exclude) {
    LpNode *n = lp_node_new(ctx, LP_WINDOW_FRAME);
    if (!n) return NULL;
    node_pos_node(n, start);
    n->u.window_frame.type = type;
    n->u.window_frame.start = start;
    n->u.window_frame.end = end;
    n->u.window_frame.exclude = exclude;
    return n;
}

LpNode *lp_make_frame_bound(LpParseContext *ctx, LpBoundType type, LpNode *expr) {
    LpNode *n = lp_node_new(ctx, LP_FRAME_BOUND);
    if (!n) return NULL;
    node_pos_node(n, expr); /* expr can be NULL for CURRENT ROW etc */
    n->u.frame_bound.type = type;
    n->u.frame_bound.expr = expr;
    return n;
}

LpNode *lp_make_window_ref(LpParseContext *ctx, LpToken *name) {
    LpNode *n = lp_node_new(ctx, LP_WINDOW_DEF);
    if (!n) return NULL;
    node_pos_tok(n, name);
    n->u.window_def.name = lp_token_str(ctx, name);
    return n;
}

void lp_attach_window(LpParseContext *ctx, LpNode *func_node, LpNode *window) {
    (void)ctx;
    if (!func_node || func_node->kind != LP_EXPR_FUNCTION) return;
    func_node->u.function.over = window;
}

void lp_attach_filter(LpParseContext *ctx, LpNode *func_node, LpNode *filter_expr) {
    (void)ctx;
    if (!func_node || func_node->kind != LP_EXPR_FUNCTION) return;
    func_node->u.function.filter = filter_expr;
}

/* ================================================================== */
/*  Node builders — VALUES                                             */
/* ================================================================== */

LpNode *lp_make_values(LpParseContext *ctx, LpNodeList *exprs) {
    LpNode *n = lp_node_new(ctx, LP_STMT_SELECT);
    if (!n) return NULL;
    /* Store values rows as result_columns */
    if (exprs) n->u.select.result_columns = *exprs;
    return n;
}

LpNode *lp_make_values_row(LpParseContext *ctx, LpNodeList *exprs) {
    LpNode *n = lp_node_new(ctx, LP_VALUES_ROW);
    if (!n) return NULL;
    if (exprs) n->u.values_row.values = *exprs;
    return n;
}

/* ================================================================== */
/*  FROM table helpers                                                 */
/* ================================================================== */

void lp_from_table_set_indexed(LpParseContext *ctx, LpNode *from, LpToken *idx) {
    (void)ctx;
    if (!from || from->kind != LP_FROM_TABLE) return;
    from->u.from_table.indexed_by = lp_token_str(ctx, idx);
}

void lp_from_table_set_not_indexed(LpParseContext *ctx, LpNode *from) {
    (void)ctx;
    if (!from || from->kind != LP_FROM_TABLE) return;
    from->u.from_table.not_indexed = 1;
}

void lp_from_table_set_args(LpParseContext *ctx, LpNode *from, LpNodeList *args) {
    (void)ctx;
    if (!from || from->kind != LP_FROM_TABLE) return;
    if (args) from->u.from_table.func_args = *args;
}

/* ================================================================== */
/*  Join type parsing                                                  */
/* ================================================================== */

int lp_parse_join_type(LpParseContext *ctx, LpToken *a, LpToken *b, LpToken *c) {
    (void)ctx;
    int jt = 0;
    LpToken *tokens[3] = {a, b, c};
    for (int i = 0; i < 3; i++) {
        if (!tokens[i] || tokens[i]->n == 0) continue;
        if (token_ci_eq(tokens[i], "INNER"))    jt |= LP_JOIN_INNER;
        else if (token_ci_eq(tokens[i], "CROSS"))    jt |= LP_JOIN_CROSS;
        else if (token_ci_eq(tokens[i], "NATURAL"))  jt |= LP_JOIN_NATURAL;
        else if (token_ci_eq(tokens[i], "LEFT"))     jt |= LP_JOIN_LEFT;
        else if (token_ci_eq(tokens[i], "RIGHT"))    jt |= LP_JOIN_RIGHT;
        else if (token_ci_eq(tokens[i], "FULL"))     jt |= LP_JOIN_FULL;
        else if (token_ci_eq(tokens[i], "OUTER"))    jt |= LP_JOIN_OUTER;
        else if (token_ci_eq(tokens[i], ","))        jt |= LP_JOIN_INNER;
    }
    /* If no explicit type set, default to INNER */
    if (jt == 0 || jt == LP_JOIN_NATURAL) {
        jt |= LP_JOIN_INNER;
    }
    return jt;
}

/* ================================================================== */
/*  ID node                                                            */
/* ================================================================== */

LpNode *lp_make_id_node(LpParseContext *ctx, LpToken *name) {
    LpNode *n = lp_node_new(ctx, LP_EXPR_COLUMN_REF);
    if (!n) return NULL;
    node_pos_tok(n, name);
    n->u.column_ref.column = lp_token_str(ctx, name);
    return n;
}

/* ================================================================== */
/*  Name functions                                                     */
/* ================================================================== */

const char *lp_node_kind_name(LpNodeKind kind) {
    switch (kind) {
        case LP_STMT_SELECT:         return "STMT_SELECT";
        case LP_STMT_INSERT:         return "STMT_INSERT";
        case LP_STMT_UPDATE:         return "STMT_UPDATE";
        case LP_STMT_DELETE:         return "STMT_DELETE";
        case LP_STMT_CREATE_TABLE:   return "STMT_CREATE_TABLE";
        case LP_STMT_CREATE_INDEX:   return "STMT_CREATE_INDEX";
        case LP_STMT_CREATE_VIEW:    return "STMT_CREATE_VIEW";
        case LP_STMT_CREATE_TRIGGER: return "STMT_CREATE_TRIGGER";
        case LP_STMT_CREATE_VTABLE:  return "STMT_CREATE_VTABLE";
        case LP_STMT_DROP:           return "STMT_DROP";
        case LP_STMT_BEGIN:          return "STMT_BEGIN";
        case LP_STMT_COMMIT:         return "STMT_COMMIT";
        case LP_STMT_ROLLBACK:       return "STMT_ROLLBACK";
        case LP_STMT_SAVEPOINT:      return "STMT_SAVEPOINT";
        case LP_STMT_RELEASE:        return "STMT_RELEASE";
        case LP_STMT_ROLLBACK_TO:    return "STMT_ROLLBACK_TO";
        case LP_STMT_PRAGMA:         return "STMT_PRAGMA";
        case LP_STMT_VACUUM:         return "STMT_VACUUM";
        case LP_STMT_REINDEX:        return "STMT_REINDEX";
        case LP_STMT_ANALYZE:        return "STMT_ANALYZE";
        case LP_STMT_ATTACH:         return "STMT_ATTACH";
        case LP_STMT_DETACH:         return "STMT_DETACH";
        case LP_STMT_ALTER:          return "STMT_ALTER";
        case LP_STMT_EXPLAIN:        return "STMT_EXPLAIN";
        case LP_EXPR_LITERAL_INT:    return "EXPR_LITERAL_INT";
        case LP_EXPR_LITERAL_FLOAT:  return "EXPR_LITERAL_FLOAT";
        case LP_EXPR_LITERAL_STRING: return "EXPR_LITERAL_STRING";
        case LP_EXPR_LITERAL_BLOB:   return "EXPR_LITERAL_BLOB";
        case LP_EXPR_LITERAL_NULL:   return "EXPR_LITERAL_NULL";
        case LP_EXPR_LITERAL_BOOL:   return "EXPR_LITERAL_BOOL";
        case LP_EXPR_FLAG_TOKEN:     return "EXPR_FLAG_TOKEN";
        case LP_EXPR_INTERVAL:       return "EXPR_INTERVAL";
        case LP_EXPR_COLUMN_REF:     return "EXPR_COLUMN_REF";
        case LP_EXPR_BINARY_OP:      return "EXPR_BINARY_OP";
        case LP_EXPR_UNARY_OP:       return "EXPR_UNARY_OP";
        case LP_EXPR_FUNCTION:       return "EXPR_FUNCTION";
        case LP_EXPR_CAST:           return "EXPR_CAST";
        case LP_EXPR_COLLATE:        return "EXPR_COLLATE";
        case LP_EXPR_BETWEEN:        return "EXPR_BETWEEN";
        case LP_EXPR_IN:             return "EXPR_IN";
        case LP_EXPR_EXISTS:         return "EXPR_EXISTS";
        case LP_EXPR_SUBQUERY:       return "EXPR_SUBQUERY";
        case LP_EXPR_CASE:           return "EXPR_CASE";
        case LP_EXPR_RAISE:          return "EXPR_RAISE";
        case LP_EXPR_VARIABLE:       return "EXPR_VARIABLE";
        case LP_EXPR_STAR:           return "EXPR_STAR";
        case LP_EXPR_VECTOR:         return "EXPR_VECTOR";
        case LP_COMPOUND_SELECT:     return "COMPOUND_SELECT";
        case LP_RESULT_COLUMN:       return "RESULT_COLUMN";
        case LP_FROM_TABLE:          return "FROM_TABLE";
        case LP_FROM_SUBQUERY:       return "FROM_SUBQUERY";
        case LP_JOIN_CLAUSE:         return "JOIN_CLAUSE";
        case LP_ORDER_TERM:          return "ORDER_TERM";
        case LP_LIMIT:               return "LIMIT";
        case LP_COLUMN_DEF:          return "COLUMN_DEF";
        case LP_COLUMN_CONSTRAINT:   return "COLUMN_CONSTRAINT";
        case LP_TABLE_CONSTRAINT:    return "TABLE_CONSTRAINT";
        case LP_FOREIGN_KEY:         return "FOREIGN_KEY";
        case LP_CTE:                 return "CTE";
        case LP_WITH:                return "WITH";
        case LP_UPSERT:              return "UPSERT";
        case LP_RETURNING:           return "RETURNING";
        case LP_WINDOW_DEF:          return "WINDOW_DEF";
        case LP_WINDOW_FRAME:        return "WINDOW_FRAME";
        case LP_FRAME_BOUND:         return "FRAME_BOUND";
        case LP_SET_CLAUSE:          return "SET_CLAUSE";
        case LP_INDEX_COLUMN:        return "INDEX_COLUMN";
        case LP_VALUES_ROW:          return "VALUES_ROW";
        case LP_TRIGGER_CMD:         return "TRIGGER_CMD";
        case LP_NODE_KIND_COUNT:     return "NODE_KIND_COUNT";
    }
    return "UNKNOWN";
}

const char *lp_binop_name(LpBinOp op) {
    switch (op) {
        case LP_OP_ADD:     return "+";
        case LP_OP_SUB:     return "-";
        case LP_OP_MUL:     return "*";
        case LP_OP_DIV:     return "/";
        case LP_OP_MOD:     return "%";
        case LP_OP_AND:     return "AND";
        case LP_OP_OR:      return "OR";
        case LP_OP_EQ:      return "=";
        case LP_OP_NE:      return "!=";
        case LP_OP_LT:      return "<";
        case LP_OP_LE:      return "<=";
        case LP_OP_GT:      return ">";
        case LP_OP_GE:      return ">=";
        case LP_OP_BITAND:  return "&";
        case LP_OP_BITOR:   return "|";
        case LP_OP_LSHIFT:  return "<<";
        case LP_OP_RSHIFT:  return ">>";
        case LP_OP_CONCAT:  return "||";
        case LP_OP_IS:      return "IS";
        case LP_OP_ISNOT:   return "IS NOT";
        case LP_OP_LIKE:    return "LIKE";
        case LP_OP_ILIKE:   return "ILIKE";
        case LP_OP_GLOB:    return "GLOB";
        case LP_OP_MATCH:   return "MATCH";
        case LP_OP_REGEXP:  return "REGEXP";
        case LP_OP_PTR:     return "->";
        case LP_OP_PTR2:    return "->>";
    }
    return "?";
}

const char *lp_unaryop_name(LpUnaryOp op) {
    switch (op) {
        case LP_UOP_MINUS:  return "-";
        case LP_UOP_PLUS:   return "+";
        case LP_UOP_NOT:    return "NOT";
        case LP_UOP_BITNOT: return "~";
    }
    return "?";
}

/* ================================================================== */
/*  Source span utility                                                 */
/* ================================================================== */

const char *lp_node_source(const LpNode *node, const char *sql, unsigned int *len) {
    if (!node || !sql) return NULL;
    const char *p = sql + node->pos.offset;
    if (len) *len = 0;
    /* Return pointer to the start of this node's token in the original SQL.
       The caller can use pos.offset to locate it. We don't track end offset,
       so len is set to 0 — the caller knows the token start. */
    return p;
}

/* ================================================================== */
/*  lp_version                                                         */
/* ================================================================== */

const char *lp_version(void) {
    return LITEPARSER_VERSION;
}

/* ================================================================== */
/*  lp_node_equal                                                      */
/* ================================================================== */

static int str_eq(const char *a, const char *b) {
    if (a == b) return 1;
    if (!a || !b) return 0;
    return strcmp(a, b) == 0;
}

typedef struct { const LpNode *a, *b; } EqualPair;
typedef struct { EqualPair *items; size_t count, capacity; int failed; } EqualStack;

static void equal_push(EqualStack *s, const LpNode *a, const LpNode *b) {
    if (s->failed) return;
    if (s->count == s->capacity) {
        size_t cap = s->capacity ? s->capacity * 2 : 64;
        if (cap < s->capacity || cap > SIZE_MAX / sizeof(*s->items)) { s->failed = 1; return; }
        EqualPair *items = realloc(s->items, cap * sizeof(*items));
        if (!items) { s->failed = 1; return; }
        s->items = items;
        s->capacity = cap;
    }
    s->items[s->count++] = (EqualPair){ a, b };
}

static int equal_node(EqualStack *s, const LpNode *a, const LpNode *b) {
    if (a == b) return 1;
    if (!a || !b || a->kind != b->kind) return 0;

    #define SE(x, y) if (!str_eq((x), (y))) return 0
    #define NE(x, y) equal_push(s, (x), (y))
    #define LE(x, y) do { \
        const LpNodeList *_a = &(x), *_b = &(y); \
        if (_a->count != _b->count) return 0; \
        for (int _i = 0; _i < _a->count; _i++) equal_push(s, _a->items[_i], _b->items[_i]); \
    } while (0)
    #define IE(x, y) if ((x) != (y)) return 0

    switch (a->kind) {
        case LP_STMT_SELECT:
            IE(a->u.select.distinct, b->u.select.distinct);
            LE(a->u.select.result_columns, b->u.select.result_columns);
            NE(a->u.select.from, b->u.select.from);
            NE(a->u.select.where, b->u.select.where);
            LE(a->u.select.group_by, b->u.select.group_by);
            IE(a->u.select.group_by_all, b->u.select.group_by_all);
            NE(a->u.select.having, b->u.select.having);
            NE(a->u.select.qualify, b->u.select.qualify);
            LE(a->u.select.distinct_on, b->u.select.distinct_on);
            LE(a->u.select.order_by, b->u.select.order_by);
            NE(a->u.select.limit, b->u.select.limit);
            LE(a->u.select.window_defs, b->u.select.window_defs);
            NE(a->u.select.with, b->u.select.with);
            break;

        case LP_COMPOUND_SELECT:
            IE(a->u.compound.op, b->u.compound.op);
            NE(a->u.compound.left, b->u.compound.left);
            NE(a->u.compound.right, b->u.compound.right);
            break;

        case LP_STMT_INSERT:
            SE(a->u.insert.table, b->u.insert.table);
            SE(a->u.insert.schema, b->u.insert.schema);
            SE(a->u.insert.alias, b->u.insert.alias);
            IE(a->u.insert.or_conflict, b->u.insert.or_conflict);
            LE(a->u.insert.columns, b->u.insert.columns);
            NE(a->u.insert.source, b->u.insert.source);
            NE(a->u.insert.upsert, b->u.insert.upsert);
            LE(a->u.insert.returning, b->u.insert.returning);
            break;

        case LP_STMT_UPDATE:
            SE(a->u.update.table, b->u.update.table);
            SE(a->u.update.schema, b->u.update.schema);
            SE(a->u.update.alias, b->u.update.alias);
            IE(a->u.update.or_conflict, b->u.update.or_conflict);
            LE(a->u.update.set_clauses, b->u.update.set_clauses);
            NE(a->u.update.from, b->u.update.from);
            NE(a->u.update.where, b->u.update.where);
            LE(a->u.update.order_by, b->u.update.order_by);
            NE(a->u.update.limit, b->u.update.limit);
            LE(a->u.update.returning, b->u.update.returning);
            break;

        case LP_STMT_DELETE:
            SE(a->u.del.table, b->u.del.table);
            SE(a->u.del.schema, b->u.del.schema);
            SE(a->u.del.alias, b->u.del.alias);
            NE(a->u.del.where, b->u.del.where);
            LE(a->u.del.order_by, b->u.del.order_by);
            NE(a->u.del.limit, b->u.del.limit);
            LE(a->u.del.returning, b->u.del.returning);
            break;

        case LP_STMT_CREATE_TABLE:
            SE(a->u.create_table.name, b->u.create_table.name);
            SE(a->u.create_table.schema, b->u.create_table.schema);
            IE(a->u.create_table.if_not_exists, b->u.create_table.if_not_exists);
            IE(a->u.create_table.temp, b->u.create_table.temp);
            IE(a->u.create_table.options, b->u.create_table.options);
            LE(a->u.create_table.columns, b->u.create_table.columns);
            LE(a->u.create_table.constraints, b->u.create_table.constraints);
            NE(a->u.create_table.as_select, b->u.create_table.as_select);
            break;

        case LP_STMT_CREATE_INDEX:
            SE(a->u.create_index.name, b->u.create_index.name);
            SE(a->u.create_index.schema, b->u.create_index.schema);
            SE(a->u.create_index.table, b->u.create_index.table);
            IE(a->u.create_index.if_not_exists, b->u.create_index.if_not_exists);
            IE(a->u.create_index.is_unique, b->u.create_index.is_unique);
            LE(a->u.create_index.columns, b->u.create_index.columns);
            NE(a->u.create_index.where, b->u.create_index.where);
            break;

        case LP_STMT_CREATE_VIEW:
            SE(a->u.create_view.name, b->u.create_view.name);
            SE(a->u.create_view.schema, b->u.create_view.schema);
            IE(a->u.create_view.if_not_exists, b->u.create_view.if_not_exists);
            IE(a->u.create_view.temp, b->u.create_view.temp);
            LE(a->u.create_view.col_names, b->u.create_view.col_names);
            NE(a->u.create_view.select, b->u.create_view.select);
            break;

        case LP_STMT_CREATE_TRIGGER:
            SE(a->u.create_trigger.name, b->u.create_trigger.name);
            SE(a->u.create_trigger.schema, b->u.create_trigger.schema);
            IE(a->u.create_trigger.if_not_exists, b->u.create_trigger.if_not_exists);
            IE(a->u.create_trigger.temp, b->u.create_trigger.temp);
            IE(a->u.create_trigger.time, b->u.create_trigger.time);
            IE(a->u.create_trigger.event, b->u.create_trigger.event);
            SE(a->u.create_trigger.table_name, b->u.create_trigger.table_name);
            LE(a->u.create_trigger.update_columns, b->u.create_trigger.update_columns);
            NE(a->u.create_trigger.when, b->u.create_trigger.when);
            LE(a->u.create_trigger.body, b->u.create_trigger.body);
            break;

        case LP_STMT_CREATE_VTABLE:
            SE(a->u.create_vtable.name, b->u.create_vtable.name);
            SE(a->u.create_vtable.schema, b->u.create_vtable.schema);
            IE(a->u.create_vtable.if_not_exists, b->u.create_vtable.if_not_exists);
            SE(a->u.create_vtable.module, b->u.create_vtable.module);
            SE(a->u.create_vtable.module_args, b->u.create_vtable.module_args);
            break;

        case LP_STMT_DROP:
            IE(a->u.drop.target, b->u.drop.target);
            SE(a->u.drop.name, b->u.drop.name);
            SE(a->u.drop.schema, b->u.drop.schema);
            IE(a->u.drop.if_exists, b->u.drop.if_exists);
            break;

        case LP_STMT_BEGIN:
            IE(a->u.begin.trans_type, b->u.begin.trans_type);
            break;

        case LP_STMT_COMMIT:
        case LP_STMT_ROLLBACK:
            break;

        case LP_STMT_SAVEPOINT:
        case LP_STMT_RELEASE:
        case LP_STMT_ROLLBACK_TO:
            SE(a->u.savepoint.name, b->u.savepoint.name);
            break;

        case LP_STMT_PRAGMA:
            SE(a->u.pragma.name, b->u.pragma.name);
            SE(a->u.pragma.schema, b->u.pragma.schema);
            SE(a->u.pragma.value, b->u.pragma.value);
            IE(a->u.pragma.is_neg, b->u.pragma.is_neg);
            break;

        case LP_STMT_VACUUM:
            SE(a->u.vacuum.schema, b->u.vacuum.schema);
            NE(a->u.vacuum.into, b->u.vacuum.into);
            break;

        case LP_STMT_REINDEX:
        case LP_STMT_ANALYZE:
            SE(a->u.reindex.name, b->u.reindex.name);
            SE(a->u.reindex.schema, b->u.reindex.schema);
            break;

        case LP_STMT_ATTACH:
            NE(a->u.attach.filename, b->u.attach.filename);
            NE(a->u.attach.dbname, b->u.attach.dbname);
            NE(a->u.attach.key, b->u.attach.key);
            break;

        case LP_STMT_DETACH:
            NE(a->u.detach.dbname, b->u.detach.dbname);
            break;

        case LP_STMT_ALTER:
            SE(a->u.alter.table_name, b->u.alter.table_name);
            SE(a->u.alter.schema, b->u.alter.schema);
            IE(a->u.alter.alter_type, b->u.alter.alter_type);
            SE(a->u.alter.column_name, b->u.alter.column_name);
            SE(a->u.alter.new_name, b->u.alter.new_name);
            NE(a->u.alter.column_def, b->u.alter.column_def);
            break;

        case LP_STMT_EXPLAIN:
            IE(a->u.explain.is_query_plan, b->u.explain.is_query_plan);
            NE(a->u.explain.stmt, b->u.explain.stmt);
            break;

        /* Expressions */
        case LP_EXPR_LITERAL_INT:
        case LP_EXPR_LITERAL_FLOAT:
        case LP_EXPR_LITERAL_STRING:
        case LP_EXPR_LITERAL_BLOB:
        case LP_EXPR_LITERAL_BOOL:
        case LP_EXPR_FLAG_TOKEN:
            SE(a->u.literal.value, b->u.literal.value);
            break;

        case LP_EXPR_LITERAL_NULL:
            break;

        case LP_EXPR_COLUMN_REF:
            SE(a->u.column_ref.schema, b->u.column_ref.schema);
            SE(a->u.column_ref.table, b->u.column_ref.table);
            SE(a->u.column_ref.column, b->u.column_ref.column);
            break;

        case LP_EXPR_BINARY_OP:
            IE(a->u.binary.op, b->u.binary.op);
            NE(a->u.binary.left, b->u.binary.left);
            NE(a->u.binary.right, b->u.binary.right);
            NE(a->u.binary.escape, b->u.binary.escape);
            break;

        case LP_EXPR_UNARY_OP:
            IE(a->u.unary.op, b->u.unary.op);
            NE(a->u.unary.operand, b->u.unary.operand);
            break;

        case LP_EXPR_FUNCTION:
            SE(a->u.function.name, b->u.function.name);
            LE(a->u.function.args, b->u.function.args);
            IE(a->u.function.distinct, b->u.function.distinct);
            IE(a->u.function.is_ctime_kw, b->u.function.is_ctime_kw);
            IE(a->u.function.keyword_form, b->u.function.keyword_form);
            LE(a->u.function.order_by, b->u.function.order_by);
            NE(a->u.function.filter, b->u.function.filter);
            NE(a->u.function.over, b->u.function.over);
            break;

        case LP_EXPR_CAST:
            NE(a->u.cast.expr, b->u.cast.expr);
            SE(a->u.cast.type_name, b->u.cast.type_name);
            if (a->u.cast.is_try != b->u.cast.is_try) return 0;
            break;

        case LP_EXPR_INTERVAL:
            NE(a->u.interval.amount, b->u.interval.amount);
            SE(a->u.interval.unit, b->u.interval.unit);
            break;

        case LP_EXPR_COLLATE:
            NE(a->u.collate.expr, b->u.collate.expr);
            SE(a->u.collate.collation, b->u.collate.collation);
            break;

        case LP_EXPR_BETWEEN:
            NE(a->u.between.expr, b->u.between.expr);
            NE(a->u.between.low, b->u.between.low);
            NE(a->u.between.high, b->u.between.high);
            IE(a->u.between.is_not, b->u.between.is_not);
            break;

        case LP_EXPR_IN:
            NE(a->u.in.expr, b->u.in.expr);
            LE(a->u.in.values, b->u.in.values);
            NE(a->u.in.select, b->u.in.select);
            IE(a->u.in.is_not, b->u.in.is_not);
            break;

        case LP_EXPR_EXISTS:
            NE(a->u.exists.select, b->u.exists.select);
            break;

        case LP_EXPR_SUBQUERY:
            NE(a->u.subquery.select, b->u.subquery.select);
            break;

        case LP_EXPR_CASE:
            NE(a->u.case_.operand, b->u.case_.operand);
            LE(a->u.case_.when_exprs, b->u.case_.when_exprs);
            NE(a->u.case_.else_expr, b->u.case_.else_expr);
            break;

        case LP_EXPR_RAISE:
            IE(a->u.raise.type, b->u.raise.type);
            NE(a->u.raise.message, b->u.raise.message);
            break;

        case LP_EXPR_VARIABLE:
            SE(a->u.variable.name, b->u.variable.name);
            break;

        case LP_EXPR_STAR:
            SE(a->u.star.table, b->u.star.table);
            LE(a->u.star.exclude, b->u.star.exclude);
            LE(a->u.star.changes, b->u.star.changes);
            break;

        case LP_EXPR_VECTOR:
            LE(a->u.vector.values, b->u.vector.values);
            break;

        /* Clauses / sub-structures */
        case LP_RESULT_COLUMN:
            NE(a->u.result_column.expr, b->u.result_column.expr);
            SE(a->u.result_column.alias, b->u.result_column.alias);
            break;

        case LP_FROM_TABLE:
            SE(a->u.from_table.name, b->u.from_table.name);
            SE(a->u.from_table.schema, b->u.from_table.schema);
            SE(a->u.from_table.alias, b->u.from_table.alias);
            SE(a->u.from_table.indexed_by, b->u.from_table.indexed_by);
            IE(a->u.from_table.not_indexed, b->u.from_table.not_indexed);
            IE(a->u.from_table.single_quoted, b->u.from_table.single_quoted);
            LE(a->u.from_table.func_args, b->u.from_table.func_args);
            break;

        case LP_FROM_SUBQUERY:
            NE(a->u.from_subquery.select, b->u.from_subquery.select);
            SE(a->u.from_subquery.alias, b->u.from_subquery.alias);
            IE(a->u.from_subquery.lateral, b->u.from_subquery.lateral);
            LE(a->u.from_subquery.columns, b->u.from_subquery.columns);
            break;

        case LP_JOIN_CLAUSE:
            NE(a->u.join.left, b->u.join.left);
            NE(a->u.join.right, b->u.join.right);
            IE(a->u.join.join_type, b->u.join.join_type);
            NE(a->u.join.on_expr, b->u.join.on_expr);
            LE(a->u.join.using_columns, b->u.join.using_columns);
            break;

        case LP_ORDER_TERM:
            NE(a->u.order_term.expr, b->u.order_term.expr);
            IE(a->u.order_term.direction, b->u.order_term.direction);
            IE(a->u.order_term.nulls, b->u.order_term.nulls);
            break;

        case LP_LIMIT:
            NE(a->u.limit.count, b->u.limit.count);
            NE(a->u.limit.offset, b->u.limit.offset);
            break;

        case LP_COLUMN_DEF:
            SE(a->u.column_def.name, b->u.column_def.name);
            SE(a->u.column_def.type_name, b->u.column_def.type_name);
            LE(a->u.column_def.constraints, b->u.column_def.constraints);
            break;

        case LP_COLUMN_CONSTRAINT:
            IE(a->u.column_constraint.type, b->u.column_constraint.type);
            SE(a->u.column_constraint.name, b->u.column_constraint.name);
            NE(a->u.column_constraint.expr, b->u.column_constraint.expr);
            NE(a->u.column_constraint.fk, b->u.column_constraint.fk);
            SE(a->u.column_constraint.collation, b->u.column_constraint.collation);
            IE(a->u.column_constraint.sort_order, b->u.column_constraint.sort_order);
            IE(a->u.column_constraint.conflict_action, b->u.column_constraint.conflict_action);
            IE(a->u.column_constraint.is_autoinc, b->u.column_constraint.is_autoinc);
            IE(a->u.column_constraint.generated_type, b->u.column_constraint.generated_type);
            break;

        case LP_TABLE_CONSTRAINT:
            IE(a->u.table_constraint.type, b->u.table_constraint.type);
            SE(a->u.table_constraint.name, b->u.table_constraint.name);
            LE(a->u.table_constraint.columns, b->u.table_constraint.columns);
            NE(a->u.table_constraint.expr, b->u.table_constraint.expr);
            NE(a->u.table_constraint.fk, b->u.table_constraint.fk);
            IE(a->u.table_constraint.conflict_action, b->u.table_constraint.conflict_action);
            IE(a->u.table_constraint.is_autoinc, b->u.table_constraint.is_autoinc);
            break;

        case LP_FOREIGN_KEY:
            SE(a->u.foreign_key.table, b->u.foreign_key.table);
            LE(a->u.foreign_key.columns, b->u.foreign_key.columns);
            IE(a->u.foreign_key.on_delete, b->u.foreign_key.on_delete);
            IE(a->u.foreign_key.on_update, b->u.foreign_key.on_update);
            IE(a->u.foreign_key.deferrable, b->u.foreign_key.deferrable);
            break;

        case LP_CTE:
            SE(a->u.cte.name, b->u.cte.name);
            LE(a->u.cte.columns, b->u.cte.columns);
            NE(a->u.cte.select, b->u.cte.select);
            IE(a->u.cte.materialized, b->u.cte.materialized);
            break;

        case LP_WITH:
            IE(a->u.with.recursive, b->u.with.recursive);
            LE(a->u.with.ctes, b->u.with.ctes);
            break;

        case LP_UPSERT:
            LE(a->u.upsert.conflict_target, b->u.upsert.conflict_target);
            NE(a->u.upsert.conflict_where, b->u.upsert.conflict_where);
            LE(a->u.upsert.set_clauses, b->u.upsert.set_clauses);
            NE(a->u.upsert.where, b->u.upsert.where);
            NE(a->u.upsert.next, b->u.upsert.next);
            break;

        case LP_RETURNING:
            LE(a->u.returning.columns, b->u.returning.columns);
            break;

        case LP_WINDOW_DEF:
            SE(a->u.window_def.name, b->u.window_def.name);
            SE(a->u.window_def.base_name, b->u.window_def.base_name);
            LE(a->u.window_def.partition_by, b->u.window_def.partition_by);
            LE(a->u.window_def.order_by, b->u.window_def.order_by);
            NE(a->u.window_def.frame, b->u.window_def.frame);
            break;

        case LP_WINDOW_FRAME:
            IE(a->u.window_frame.type, b->u.window_frame.type);
            NE(a->u.window_frame.start, b->u.window_frame.start);
            NE(a->u.window_frame.end, b->u.window_frame.end);
            IE(a->u.window_frame.exclude, b->u.window_frame.exclude);
            break;

        case LP_FRAME_BOUND:
            IE(a->u.frame_bound.type, b->u.frame_bound.type);
            NE(a->u.frame_bound.expr, b->u.frame_bound.expr);
            break;

        case LP_SET_CLAUSE:
            SE(a->u.set_clause.column, b->u.set_clause.column);
            LE(a->u.set_clause.columns, b->u.set_clause.columns);
            NE(a->u.set_clause.expr, b->u.set_clause.expr);
            break;

        case LP_INDEX_COLUMN:
            NE(a->u.index_column.expr, b->u.index_column.expr);
            SE(a->u.index_column.collation, b->u.index_column.collation);
            IE(a->u.index_column.sort_order, b->u.index_column.sort_order);
            break;

        case LP_VALUES_ROW:
            LE(a->u.values_row.values, b->u.values_row.values);
            break;

        case LP_TRIGGER_CMD:
            NE(a->u.trigger_cmd.stmt, b->u.trigger_cmd.stmt);
            break;

        case LP_NODE_KIND_COUNT:
            break;
    }

    #undef SE
    #undef NE
    #undef LE
    #undef IE

    return 1;
}

int lp_node_equal(const LpNode *a, const LpNode *b) {
    EqualStack s = {0};
    int equal = 1;
    equal_push(&s, a, b);
    while (s.count && !s.failed) {
        EqualPair p = s.items[--s.count];
        if (!equal_node(&s, p.a, p.b)) { equal = 0; break; }
    }
    free(s.items);
    return s.failed ? -1 : equal;
}

/* ================================================================== */
/*  lp_fix_parents                                                     */
/* ================================================================== */

/*
** The walk keeps its own stack of pending nodes, on the heap. A tree is as deep
** as the query writes it: a left-deep chain (`1 + 1 + ...`, `a OR b OR ...`)
** reduces without growing the parser's stack, so a recursion once per level
** would take the thread's stack with it.
*/
typedef struct {
    LpNode **items;
    int count;
    int capacity;
    int failed;
} FixStack;

static void fix_push(FixStack *s, LpNode *parent, LpNode *child) {
    child->parent = parent;
    if (s->count == s->capacity) {
        int cap = s->capacity < 64 ? 64 : s->capacity * 2;
        LpNode **items = (LpNode **)realloc(s->items, sizeof(LpNode *) * (size_t)cap);
        if (!items) { s->failed = 1; return; }
        s->items = items;
        s->capacity = cap;
    }
    s->items[s->count++] = child;
}

static void fix_list(FixStack *s, LpNode *parent, LpNodeList *list) {
    if (!list || !list->items) return;
    for (int i = 0; i < list->count; i++) {
        if (list->items[i]) fix_push(s, parent, list->items[i]);
    }
}

#define FIX_NODE(p, n) do { if (n) fix_push(s, (p), (n)); } while(0)
#define FIX_LIST(p, l) fix_list(s, (p), &(l))

/* Sets the parent of each child of `node` and queues it. */
static void fix_node(FixStack *s, LpNode *node) {
    switch (node->kind) {
        case LP_STMT_SELECT:
            FIX_LIST(node, node->u.select.result_columns);
            FIX_NODE(node, node->u.select.from);
            FIX_NODE(node, node->u.select.where);
            FIX_LIST(node, node->u.select.group_by);
            FIX_NODE(node, node->u.select.having);
            FIX_LIST(node, node->u.select.window_defs);
            FIX_NODE(node, node->u.select.qualify);
            FIX_LIST(node, node->u.select.distinct_on);
            FIX_LIST(node, node->u.select.order_by);
            FIX_NODE(node, node->u.select.limit);
            FIX_NODE(node, node->u.select.with);
            break;

        case LP_COMPOUND_SELECT:
            FIX_NODE(node, node->u.compound.left);
            FIX_NODE(node, node->u.compound.right);
            break;

        case LP_STMT_INSERT:
            FIX_LIST(node, node->u.insert.columns);
            FIX_NODE(node, node->u.insert.source);
            FIX_NODE(node, node->u.insert.upsert);
            FIX_LIST(node, node->u.insert.returning);
            break;

        case LP_STMT_UPDATE:
            FIX_LIST(node, node->u.update.set_clauses);
            FIX_NODE(node, node->u.update.from);
            FIX_NODE(node, node->u.update.where);
            FIX_LIST(node, node->u.update.order_by);
            FIX_NODE(node, node->u.update.limit);
            FIX_LIST(node, node->u.update.returning);
            break;

        case LP_STMT_DELETE:
            FIX_NODE(node, node->u.del.where);
            FIX_LIST(node, node->u.del.order_by);
            FIX_NODE(node, node->u.del.limit);
            FIX_LIST(node, node->u.del.returning);
            break;

        case LP_STMT_CREATE_TABLE:
            FIX_LIST(node, node->u.create_table.columns);
            FIX_LIST(node, node->u.create_table.constraints);
            FIX_NODE(node, node->u.create_table.as_select);
            break;

        case LP_STMT_CREATE_INDEX:
            FIX_LIST(node, node->u.create_index.columns);
            FIX_NODE(node, node->u.create_index.where);
            break;

        case LP_STMT_CREATE_VIEW:
            FIX_LIST(node, node->u.create_view.col_names);
            FIX_NODE(node, node->u.create_view.select);
            break;

        case LP_STMT_CREATE_TRIGGER:
            FIX_LIST(node, node->u.create_trigger.update_columns);
            FIX_NODE(node, node->u.create_trigger.when);
            FIX_LIST(node, node->u.create_trigger.body);
            break;

        case LP_STMT_CREATE_VTABLE:
        case LP_STMT_DROP:
        case LP_STMT_BEGIN:
        case LP_STMT_COMMIT:
        case LP_STMT_ROLLBACK:
        case LP_STMT_SAVEPOINT:
        case LP_STMT_RELEASE:
        case LP_STMT_ROLLBACK_TO:
        case LP_STMT_PRAGMA:
            break;

        case LP_STMT_VACUUM:
            FIX_NODE(node, node->u.vacuum.into);
            break;

        case LP_STMT_REINDEX:
        case LP_STMT_ANALYZE:
            break;

        case LP_STMT_ATTACH:
            FIX_NODE(node, node->u.attach.filename);
            FIX_NODE(node, node->u.attach.dbname);
            FIX_NODE(node, node->u.attach.key);
            break;

        case LP_STMT_DETACH:
            FIX_NODE(node, node->u.detach.dbname);
            break;

        case LP_STMT_ALTER:
            FIX_NODE(node, node->u.alter.column_def);
            break;

        case LP_STMT_EXPLAIN:
            FIX_NODE(node, node->u.explain.stmt);
            break;

        case LP_EXPR_LITERAL_INT:
        case LP_EXPR_LITERAL_FLOAT:
        case LP_EXPR_LITERAL_STRING:
        case LP_EXPR_LITERAL_BLOB:
        case LP_EXPR_LITERAL_NULL:
        case LP_EXPR_LITERAL_BOOL:
        case LP_EXPR_FLAG_TOKEN:
        case LP_EXPR_COLUMN_REF:
            break;

        case LP_EXPR_BINARY_OP:
            FIX_NODE(node, node->u.binary.left);
            FIX_NODE(node, node->u.binary.right);
            FIX_NODE(node, node->u.binary.escape);
            break;

        case LP_EXPR_UNARY_OP:
            FIX_NODE(node, node->u.unary.operand);
            break;

        case LP_EXPR_FUNCTION:
            FIX_LIST(node, node->u.function.args);
            FIX_LIST(node, node->u.function.order_by);
            FIX_NODE(node, node->u.function.filter);
            FIX_NODE(node, node->u.function.over);
            break;

        case LP_EXPR_CAST:
            FIX_NODE(node, node->u.cast.expr);
            break;

        case LP_EXPR_INTERVAL:
            FIX_NODE(node, node->u.interval.amount);
            break;

        case LP_EXPR_COLLATE:
            FIX_NODE(node, node->u.collate.expr);
            break;

        case LP_EXPR_BETWEEN:
            FIX_NODE(node, node->u.between.expr);
            FIX_NODE(node, node->u.between.low);
            FIX_NODE(node, node->u.between.high);
            break;

        case LP_EXPR_IN:
            FIX_NODE(node, node->u.in.expr);
            FIX_LIST(node, node->u.in.values);
            FIX_NODE(node, node->u.in.select);
            break;

        case LP_EXPR_EXISTS:
            FIX_NODE(node, node->u.exists.select);
            break;

        case LP_EXPR_SUBQUERY:
            FIX_NODE(node, node->u.subquery.select);
            break;

        case LP_EXPR_CASE:
            FIX_NODE(node, node->u.case_.operand);
            FIX_LIST(node, node->u.case_.when_exprs);
            FIX_NODE(node, node->u.case_.else_expr);
            break;

        case LP_EXPR_RAISE:
            FIX_NODE(node, node->u.raise.message);
            break;

        case LP_EXPR_VARIABLE:
            break;

        case LP_EXPR_STAR:
            FIX_LIST(node, node->u.star.exclude);
            FIX_LIST(node, node->u.star.changes);
            break;

        case LP_EXPR_VECTOR:
            FIX_LIST(node, node->u.vector.values);
            break;

        case LP_RESULT_COLUMN:
            FIX_NODE(node, node->u.result_column.expr);
            break;

        case LP_FROM_TABLE:
            FIX_LIST(node, node->u.from_table.func_args);
            break;

        case LP_FROM_SUBQUERY:
            FIX_NODE(node, node->u.from_subquery.select);
            FIX_LIST(node, node->u.from_subquery.columns);
            break;

        case LP_JOIN_CLAUSE:
            FIX_NODE(node, node->u.join.left);
            FIX_NODE(node, node->u.join.right);
            FIX_NODE(node, node->u.join.on_expr);
            FIX_LIST(node, node->u.join.using_columns);
            break;

        case LP_ORDER_TERM:
            FIX_NODE(node, node->u.order_term.expr);
            break;

        case LP_LIMIT:
            FIX_NODE(node, node->u.limit.count);
            FIX_NODE(node, node->u.limit.offset);
            break;

        case LP_COLUMN_DEF:
            FIX_LIST(node, node->u.column_def.constraints);
            break;

        case LP_COLUMN_CONSTRAINT:
            FIX_NODE(node, node->u.column_constraint.expr);
            FIX_NODE(node, node->u.column_constraint.fk);
            break;

        case LP_TABLE_CONSTRAINT:
            FIX_LIST(node, node->u.table_constraint.columns);
            FIX_NODE(node, node->u.table_constraint.expr);
            FIX_NODE(node, node->u.table_constraint.fk);
            break;

        case LP_FOREIGN_KEY:
            FIX_LIST(node, node->u.foreign_key.columns);
            break;

        case LP_CTE:
            FIX_LIST(node, node->u.cte.columns);
            FIX_NODE(node, node->u.cte.select);
            break;

        case LP_WITH:
            FIX_LIST(node, node->u.with.ctes);
            break;

        case LP_UPSERT:
            FIX_LIST(node, node->u.upsert.conflict_target);
            FIX_NODE(node, node->u.upsert.conflict_where);
            FIX_LIST(node, node->u.upsert.set_clauses);
            FIX_NODE(node, node->u.upsert.where);
            FIX_NODE(node, node->u.upsert.next);
            break;

        case LP_RETURNING:
            FIX_LIST(node, node->u.returning.columns);
            break;

        case LP_WINDOW_DEF:
            FIX_LIST(node, node->u.window_def.partition_by);
            FIX_LIST(node, node->u.window_def.order_by);
            FIX_NODE(node, node->u.window_def.frame);
            break;

        case LP_WINDOW_FRAME:
            FIX_NODE(node, node->u.window_frame.start);
            FIX_NODE(node, node->u.window_frame.end);
            break;

        case LP_FRAME_BOUND:
            FIX_NODE(node, node->u.frame_bound.expr);
            break;

        case LP_SET_CLAUSE:
            FIX_LIST(node, node->u.set_clause.columns);
            FIX_NODE(node, node->u.set_clause.expr);
            break;

        case LP_INDEX_COLUMN:
            FIX_NODE(node, node->u.index_column.expr);
            break;

        case LP_VALUES_ROW:
            FIX_LIST(node, node->u.values_row.values);
            break;

        case LP_TRIGGER_CMD:
            FIX_NODE(node, node->u.trigger_cmd.stmt);
            break;

        case LP_NODE_KIND_COUNT:
            break;
    }
}

#undef FIX_NODE
#undef FIX_LIST

int lp_fix_parents(LpNode *root) {
    if (!root) return 0;
    FixStack s = { NULL, 0, 0, 0 };
    fix_push(&s, NULL, root);
    while (s.count > 0 && !s.failed) fix_node(&s, s.items[--s.count]);
    free(s.items);
    return s.failed ? -1 : 0;
}

/* ================================================================== */
/*  AST Mutation API                                                   */
/* ================================================================== */

LpNode *lp_node_alloc(arena_t *arena, LpNodeKind kind) {
    LpNode *n = (LpNode *)arena_zeroalloc(arena, sizeof(LpNode));
    if (n) n->kind = kind;
    return n;
}

char *lp_strdup(arena_t *arena, const char *s) {
    if (!s) return NULL;
    return arena_strdup(arena, s);
}

/* Internal: grow a list to hold at least one more item */
static void list_grow(arena_t *arena, LpNodeList *list) {
    int new_cap = list->capacity < 4 ? 4 : list->capacity * 2;
    LpNode **new_items = (LpNode **)arena_alloc(arena, sizeof(LpNode *) * new_cap);
    if (!new_items) return;
    if (list->items && list->count > 0) {
        memcpy(new_items, list->items, sizeof(LpNode *) * list->count);
    }
    list->items = new_items;
    list->capacity = new_cap;
}

void lp_list_push(arena_t *arena, LpNodeList *list, LpNode *item) {
    if (!list || !item) return;
    if (list->count >= list->capacity) list_grow(arena, list);
    list->items[list->count++] = item;
}

void lp_list_insert(arena_t *arena, LpNodeList *list, int index, LpNode *item) {
    if (!list || !item) return;
    if (index < 0) index = 0;
    if (index > list->count) index = list->count;
    if (list->count >= list->capacity) list_grow(arena, list);
    /* Shift items right */
    for (int i = list->count; i > index; i--) {
        list->items[i] = list->items[i - 1];
    }
    list->items[index] = item;
    list->count++;
}

LpNode *lp_list_replace(LpNodeList *list, int index, LpNode *new_item) {
    if (!list || index < 0 || index >= list->count) return NULL;
    LpNode *old = list->items[index];
    list->items[index] = new_item;
    return old;
}

LpNode *lp_list_remove(LpNodeList *list, int index) {
    if (!list || index < 0 || index >= list->count) return NULL;
    LpNode *old = list->items[index];
    /* Shift items left */
    for (int i = index; i < list->count - 1; i++) {
        list->items[i] = list->items[i + 1];
    }
    list->count--;
    return old;
}

typedef struct { const LpNode *src; LpNode *dst; } ClonePair;
typedef struct { ClonePair *items; size_t count, capacity; int failed; arena_t *arena; } CloneStack;

static LpNode *clone_add(CloneStack *s, const LpNode *src) {
    if (!src || s->failed) return NULL;
    LpNode *dst = arena_zeroalloc(s->arena, sizeof(*dst));
    if (!dst) { s->failed = 1; return NULL; }
    if (s->count == s->capacity) {
        size_t cap = s->capacity ? s->capacity * 2 : 64;
        if (cap < s->capacity || cap > SIZE_MAX / sizeof(*s->items)) { s->failed = 1; return NULL; }
        ClonePair *items = realloc(s->items, cap * sizeof(*items));
        if (!items) { s->failed = 1; return NULL; }
        s->items = items;
        s->capacity = cap;
    }
    s->items[s->count++] = (ClonePair){ src, dst };
    return dst;
}

static char *clone_string(CloneStack *s, const char *str) {
    if (!str) return NULL;
    char *copy = arena_strdup(s->arena, str);
    if (!copy) s->failed = 1;
    return copy;
}

static LpNodeList clone_list(CloneStack *s, const LpNodeList *src) {
    LpNodeList dst = {0};
    if (src->count <= 0 || s->failed) return dst;
    dst.items = arena_alloc(s->arena, sizeof(*dst.items) * (size_t)src->count);
    if (!dst.items) { s->failed = 1; return dst; }
    dst.count = dst.capacity = src->count;
    for (int i = 0; i < src->count; i++) dst.items[i] = clone_add(s, src->items[i]);
    return dst;
}

static void clone_node(CloneStack *s, const LpNode *node, LpNode *n) {
    n->kind = node->kind;
    n->pos = node->pos;
    #define CS(str) clone_string(s, (str))
    #define CN(p) clone_add(s, (p))
    #define CL(l) clone_list(s, &(l))

    switch (node->kind) {
        case LP_STMT_SELECT:
            n->u.select.distinct = node->u.select.distinct;
            n->u.select.result_columns = CL(node->u.select.result_columns);
            n->u.select.from = CN(node->u.select.from);
            n->u.select.where = CN(node->u.select.where);
            n->u.select.group_by = CL(node->u.select.group_by);
            n->u.select.group_by_all = node->u.select.group_by_all;
            n->u.select.having = CN(node->u.select.having);
            n->u.select.qualify = CN(node->u.select.qualify);
            n->u.select.distinct_on = CL(node->u.select.distinct_on);
            n->u.select.order_by = CL(node->u.select.order_by);
            n->u.select.limit = CN(node->u.select.limit);
            n->u.select.window_defs = CL(node->u.select.window_defs);
            n->u.select.with = CN(node->u.select.with);
            break;

        case LP_COMPOUND_SELECT:
            n->u.compound.op = node->u.compound.op;
            n->u.compound.left = CN(node->u.compound.left);
            n->u.compound.right = CN(node->u.compound.right);
            break;

        case LP_STMT_INSERT:
            n->u.insert.table = CS(node->u.insert.table);
            n->u.insert.schema = CS(node->u.insert.schema);
            n->u.insert.alias = CS(node->u.insert.alias);
            n->u.insert.or_conflict = node->u.insert.or_conflict;
            n->u.insert.columns = CL(node->u.insert.columns);
            n->u.insert.source = CN(node->u.insert.source);
            n->u.insert.upsert = CN(node->u.insert.upsert);
            n->u.insert.returning = CL(node->u.insert.returning);
            break;

        case LP_STMT_UPDATE:
            n->u.update.table = CS(node->u.update.table);
            n->u.update.schema = CS(node->u.update.schema);
            n->u.update.alias = CS(node->u.update.alias);
            n->u.update.or_conflict = node->u.update.or_conflict;
            n->u.update.set_clauses = CL(node->u.update.set_clauses);
            n->u.update.from = CN(node->u.update.from);
            n->u.update.where = CN(node->u.update.where);
            n->u.update.order_by = CL(node->u.update.order_by);
            n->u.update.limit = CN(node->u.update.limit);
            n->u.update.returning = CL(node->u.update.returning);
            break;

        case LP_STMT_DELETE:
            n->u.del.table = CS(node->u.del.table);
            n->u.del.schema = CS(node->u.del.schema);
            n->u.del.alias = CS(node->u.del.alias);
            n->u.del.where = CN(node->u.del.where);
            n->u.del.order_by = CL(node->u.del.order_by);
            n->u.del.limit = CN(node->u.del.limit);
            n->u.del.returning = CL(node->u.del.returning);
            break;

        case LP_STMT_CREATE_TABLE:
            n->u.create_table.name = CS(node->u.create_table.name);
            n->u.create_table.schema = CS(node->u.create_table.schema);
            n->u.create_table.if_not_exists = node->u.create_table.if_not_exists;
            n->u.create_table.temp = node->u.create_table.temp;
            n->u.create_table.options = node->u.create_table.options;
            n->u.create_table.columns = CL(node->u.create_table.columns);
            n->u.create_table.constraints = CL(node->u.create_table.constraints);
            n->u.create_table.as_select = CN(node->u.create_table.as_select);
            break;

        case LP_STMT_CREATE_INDEX:
            n->u.create_index.name = CS(node->u.create_index.name);
            n->u.create_index.schema = CS(node->u.create_index.schema);
            n->u.create_index.table = CS(node->u.create_index.table);
            n->u.create_index.if_not_exists = node->u.create_index.if_not_exists;
            n->u.create_index.is_unique = node->u.create_index.is_unique;
            n->u.create_index.columns = CL(node->u.create_index.columns);
            n->u.create_index.where = CN(node->u.create_index.where);
            break;

        case LP_STMT_CREATE_VIEW:
            n->u.create_view.name = CS(node->u.create_view.name);
            n->u.create_view.schema = CS(node->u.create_view.schema);
            n->u.create_view.if_not_exists = node->u.create_view.if_not_exists;
            n->u.create_view.temp = node->u.create_view.temp;
            n->u.create_view.col_names = CL(node->u.create_view.col_names);
            n->u.create_view.select = CN(node->u.create_view.select);
            break;

        case LP_STMT_CREATE_TRIGGER:
            n->u.create_trigger.name = CS(node->u.create_trigger.name);
            n->u.create_trigger.schema = CS(node->u.create_trigger.schema);
            n->u.create_trigger.if_not_exists = node->u.create_trigger.if_not_exists;
            n->u.create_trigger.temp = node->u.create_trigger.temp;
            n->u.create_trigger.time = node->u.create_trigger.time;
            n->u.create_trigger.event = node->u.create_trigger.event;
            n->u.create_trigger.table_name = CS(node->u.create_trigger.table_name);
            n->u.create_trigger.update_columns = CL(node->u.create_trigger.update_columns);
            n->u.create_trigger.when = CN(node->u.create_trigger.when);
            n->u.create_trigger.body = CL(node->u.create_trigger.body);
            break;

        case LP_STMT_CREATE_VTABLE:
            n->u.create_vtable.name = CS(node->u.create_vtable.name);
            n->u.create_vtable.schema = CS(node->u.create_vtable.schema);
            n->u.create_vtable.if_not_exists = node->u.create_vtable.if_not_exists;
            n->u.create_vtable.module = CS(node->u.create_vtable.module);
            n->u.create_vtable.module_args = CS(node->u.create_vtable.module_args);
            break;

        case LP_STMT_DROP:
            n->u.drop.target = node->u.drop.target;
            n->u.drop.name = CS(node->u.drop.name);
            n->u.drop.schema = CS(node->u.drop.schema);
            n->u.drop.if_exists = node->u.drop.if_exists;
            break;

        case LP_STMT_BEGIN:
            n->u.begin.trans_type = node->u.begin.trans_type;
            break;

        case LP_STMT_COMMIT:
            break;

        case LP_STMT_ROLLBACK:
            break;

        case LP_STMT_SAVEPOINT:
        case LP_STMT_RELEASE:
        case LP_STMT_ROLLBACK_TO:
            n->u.savepoint.name = CS(node->u.savepoint.name);
            break;

        case LP_STMT_PRAGMA:
            n->u.pragma.name = CS(node->u.pragma.name);
            n->u.pragma.schema = CS(node->u.pragma.schema);
            n->u.pragma.value = CS(node->u.pragma.value);
            n->u.pragma.is_neg = node->u.pragma.is_neg;
            break;

        case LP_STMT_VACUUM:
            n->u.vacuum.schema = CS(node->u.vacuum.schema);
            n->u.vacuum.into = CN(node->u.vacuum.into);
            break;

        case LP_STMT_REINDEX:
        case LP_STMT_ANALYZE:
            n->u.reindex.name = CS(node->u.reindex.name);
            n->u.reindex.schema = CS(node->u.reindex.schema);
            break;

        case LP_STMT_ATTACH:
            n->u.attach.filename = CN(node->u.attach.filename);
            n->u.attach.dbname = CN(node->u.attach.dbname);
            n->u.attach.key = CN(node->u.attach.key);
            break;

        case LP_STMT_DETACH:
            n->u.detach.dbname = CN(node->u.detach.dbname);
            break;

        case LP_STMT_ALTER:
            n->u.alter.table_name = CS(node->u.alter.table_name);
            n->u.alter.schema = CS(node->u.alter.schema);
            n->u.alter.alter_type = node->u.alter.alter_type;
            n->u.alter.column_name = CS(node->u.alter.column_name);
            n->u.alter.new_name = CS(node->u.alter.new_name);
            n->u.alter.column_def = CN(node->u.alter.column_def);
            break;

        case LP_STMT_EXPLAIN:
            n->u.explain.is_query_plan = node->u.explain.is_query_plan;
            n->u.explain.stmt = CN(node->u.explain.stmt);
            break;

        /* Expressions */
        case LP_EXPR_LITERAL_INT:
        case LP_EXPR_LITERAL_FLOAT:
        case LP_EXPR_LITERAL_STRING:
        case LP_EXPR_LITERAL_BLOB:
        case LP_EXPR_LITERAL_BOOL:
        case LP_EXPR_FLAG_TOKEN:
            n->u.literal.value = CS(node->u.literal.value);
            break;

        case LP_EXPR_LITERAL_NULL:
            break;

        case LP_EXPR_COLUMN_REF:
            n->u.column_ref.schema = CS(node->u.column_ref.schema);
            n->u.column_ref.table = CS(node->u.column_ref.table);
            n->u.column_ref.column = CS(node->u.column_ref.column);
            n->u.column_ref.quoted = node->u.column_ref.quoted;
            break;

        case LP_EXPR_BINARY_OP:
            n->u.binary.op = node->u.binary.op;
            n->u.binary.left = CN(node->u.binary.left);
            n->u.binary.right = CN(node->u.binary.right);
            n->u.binary.escape = CN(node->u.binary.escape);
            break;

        case LP_EXPR_UNARY_OP:
            n->u.unary.op = node->u.unary.op;
            n->u.unary.operand = CN(node->u.unary.operand);
            break;

        case LP_EXPR_FUNCTION:
            n->u.function.name = CS(node->u.function.name);
            n->u.function.args = CL(node->u.function.args);
            n->u.function.distinct = node->u.function.distinct;
            n->u.function.is_ctime_kw = node->u.function.is_ctime_kw;
            n->u.function.keyword_form = node->u.function.keyword_form;
            n->u.function.order_by = CL(node->u.function.order_by);
            n->u.function.filter = CN(node->u.function.filter);
            n->u.function.over = CN(node->u.function.over);
            break;

        case LP_EXPR_CAST:
            n->u.cast.expr = CN(node->u.cast.expr);
            n->u.cast.type_name = CS(node->u.cast.type_name);
            n->u.cast.is_try = node->u.cast.is_try;
            break;

        case LP_EXPR_INTERVAL:
            n->u.interval.amount = CN(node->u.interval.amount);
            n->u.interval.unit = CS(node->u.interval.unit);
            break;

        case LP_EXPR_COLLATE:
            n->u.collate.expr = CN(node->u.collate.expr);
            n->u.collate.collation = CS(node->u.collate.collation);
            break;

        case LP_EXPR_BETWEEN:
            n->u.between.expr = CN(node->u.between.expr);
            n->u.between.low = CN(node->u.between.low);
            n->u.between.high = CN(node->u.between.high);
            n->u.between.is_not = node->u.between.is_not;
            break;

        case LP_EXPR_IN:
            n->u.in.expr = CN(node->u.in.expr);
            n->u.in.values = CL(node->u.in.values);
            n->u.in.select = CN(node->u.in.select);
            n->u.in.is_not = node->u.in.is_not;
            break;

        case LP_EXPR_EXISTS:
            n->u.exists.select = CN(node->u.exists.select);
            break;

        case LP_EXPR_SUBQUERY:
            n->u.subquery.select = CN(node->u.subquery.select);
            break;

        case LP_EXPR_CASE:
            n->u.case_.operand = CN(node->u.case_.operand);
            n->u.case_.when_exprs = CL(node->u.case_.when_exprs);
            n->u.case_.else_expr = CN(node->u.case_.else_expr);
            break;

        case LP_EXPR_RAISE:
            n->u.raise.type = node->u.raise.type;
            n->u.raise.message = CN(node->u.raise.message);
            break;

        case LP_EXPR_VARIABLE:
            n->u.variable.name = CS(node->u.variable.name);
            break;

        case LP_EXPR_STAR:
            n->u.star.table = CS(node->u.star.table);
            n->u.star.exclude = CL(node->u.star.exclude);
            n->u.star.changes = CL(node->u.star.changes);
            break;

        case LP_EXPR_VECTOR:
            n->u.vector.values = CL(node->u.vector.values);
            break;

        /* Clauses / sub-structures */
        case LP_RESULT_COLUMN:
            n->u.result_column.expr = CN(node->u.result_column.expr);
            n->u.result_column.alias = CS(node->u.result_column.alias);
            break;

        case LP_FROM_TABLE:
            n->u.from_table.name = CS(node->u.from_table.name);
            n->u.from_table.schema = CS(node->u.from_table.schema);
            n->u.from_table.alias = CS(node->u.from_table.alias);
            n->u.from_table.indexed_by = CS(node->u.from_table.indexed_by);
            n->u.from_table.not_indexed = node->u.from_table.not_indexed;
            n->u.from_table.single_quoted = node->u.from_table.single_quoted;
            n->u.from_table.func_args = CL(node->u.from_table.func_args);
            break;

        case LP_FROM_SUBQUERY:
            n->u.from_subquery.select = CN(node->u.from_subquery.select);
            n->u.from_subquery.alias = CS(node->u.from_subquery.alias);
            n->u.from_subquery.lateral = node->u.from_subquery.lateral;
            n->u.from_subquery.columns = CL(node->u.from_subquery.columns);
            break;

        case LP_JOIN_CLAUSE:
            n->u.join.left = CN(node->u.join.left);
            n->u.join.right = CN(node->u.join.right);
            n->u.join.join_type = node->u.join.join_type;
            n->u.join.on_expr = CN(node->u.join.on_expr);
            n->u.join.using_columns = CL(node->u.join.using_columns);
            break;

        case LP_ORDER_TERM:
            n->u.order_term.expr = CN(node->u.order_term.expr);
            n->u.order_term.direction = node->u.order_term.direction;
            n->u.order_term.nulls = node->u.order_term.nulls;
            break;

        case LP_LIMIT:
            n->u.limit.count = CN(node->u.limit.count);
            n->u.limit.offset = CN(node->u.limit.offset);
            break;

        case LP_COLUMN_DEF:
            n->u.column_def.name = CS(node->u.column_def.name);
            n->u.column_def.type_name = CS(node->u.column_def.type_name);
            n->u.column_def.constraints = CL(node->u.column_def.constraints);
            break;

        case LP_COLUMN_CONSTRAINT:
            n->u.column_constraint.type = node->u.column_constraint.type;
            n->u.column_constraint.name = CS(node->u.column_constraint.name);
            n->u.column_constraint.expr = CN(node->u.column_constraint.expr);
            n->u.column_constraint.fk = CN(node->u.column_constraint.fk);
            n->u.column_constraint.collation = CS(node->u.column_constraint.collation);
            n->u.column_constraint.sort_order = node->u.column_constraint.sort_order;
            n->u.column_constraint.conflict_action = node->u.column_constraint.conflict_action;
            n->u.column_constraint.is_autoinc = node->u.column_constraint.is_autoinc;
            n->u.column_constraint.generated_type = node->u.column_constraint.generated_type;
            break;

        case LP_TABLE_CONSTRAINT:
            n->u.table_constraint.type = node->u.table_constraint.type;
            n->u.table_constraint.name = CS(node->u.table_constraint.name);
            n->u.table_constraint.columns = CL(node->u.table_constraint.columns);
            n->u.table_constraint.expr = CN(node->u.table_constraint.expr);
            n->u.table_constraint.fk = CN(node->u.table_constraint.fk);
            n->u.table_constraint.conflict_action = node->u.table_constraint.conflict_action;
            n->u.table_constraint.is_autoinc = node->u.table_constraint.is_autoinc;
            break;

        case LP_FOREIGN_KEY:
            n->u.foreign_key.table = CS(node->u.foreign_key.table);
            n->u.foreign_key.columns = CL(node->u.foreign_key.columns);
            n->u.foreign_key.on_delete = node->u.foreign_key.on_delete;
            n->u.foreign_key.on_update = node->u.foreign_key.on_update;
            n->u.foreign_key.deferrable = node->u.foreign_key.deferrable;
            break;

        case LP_CTE:
            n->u.cte.name = CS(node->u.cte.name);
            n->u.cte.columns = CL(node->u.cte.columns);
            n->u.cte.select = CN(node->u.cte.select);
            n->u.cte.materialized = node->u.cte.materialized;
            break;

        case LP_WITH:
            n->u.with.recursive = node->u.with.recursive;
            n->u.with.ctes = CL(node->u.with.ctes);
            break;

        case LP_UPSERT:
            n->u.upsert.conflict_target = CL(node->u.upsert.conflict_target);
            n->u.upsert.conflict_where = CN(node->u.upsert.conflict_where);
            n->u.upsert.set_clauses = CL(node->u.upsert.set_clauses);
            n->u.upsert.where = CN(node->u.upsert.where);
            n->u.upsert.next = CN(node->u.upsert.next);
            break;

        case LP_RETURNING:
            n->u.returning.columns = CL(node->u.returning.columns);
            break;

        case LP_WINDOW_DEF:
            n->u.window_def.name = CS(node->u.window_def.name);
            n->u.window_def.base_name = CS(node->u.window_def.base_name);
            n->u.window_def.partition_by = CL(node->u.window_def.partition_by);
            n->u.window_def.order_by = CL(node->u.window_def.order_by);
            n->u.window_def.frame = CN(node->u.window_def.frame);
            break;

        case LP_WINDOW_FRAME:
            n->u.window_frame.type = node->u.window_frame.type;
            n->u.window_frame.start = CN(node->u.window_frame.start);
            n->u.window_frame.end = CN(node->u.window_frame.end);
            n->u.window_frame.exclude = node->u.window_frame.exclude;
            break;

        case LP_FRAME_BOUND:
            n->u.frame_bound.type = node->u.frame_bound.type;
            n->u.frame_bound.expr = CN(node->u.frame_bound.expr);
            break;

        case LP_SET_CLAUSE:
            n->u.set_clause.column = CS(node->u.set_clause.column);
            n->u.set_clause.columns = CL(node->u.set_clause.columns);
            n->u.set_clause.expr = CN(node->u.set_clause.expr);
            break;

        case LP_INDEX_COLUMN:
            n->u.index_column.expr = CN(node->u.index_column.expr);
            n->u.index_column.collation = CS(node->u.index_column.collation);
            n->u.index_column.sort_order = node->u.index_column.sort_order;
            break;

        case LP_VALUES_ROW:
            n->u.values_row.values = CL(node->u.values_row.values);
            break;

        case LP_TRIGGER_CMD:
            n->u.trigger_cmd.stmt = CN(node->u.trigger_cmd.stmt);
            break;

        case LP_NODE_KIND_COUNT:
            break;
    }

    #undef CS
    #undef CN
    #undef CL

}

LpNode *lp_node_clone(arena_t *arena, const LpNode *node) {
    CloneStack s = { .arena = arena };
    LpNode *root = clone_add(&s, node);
    while (s.count && !s.failed) {
        ClonePair pair = s.items[--s.count];
        clone_node(&s, pair.src, pair.dst);
    }
    free(s.items);
    if (s.failed || (root && lp_fix_parents(root) != 0)) return NULL;
    return root;
}

/* ================================================================== */
/*  AST Visitor (depth-first traversal)                                */
/* ================================================================== */

typedef struct { LpNode *node; int leave; } WalkItem;
typedef struct { WalkItem *items; size_t count, capacity; int failed; } WalkStack;

static void walk_push(WalkStack *s, LpNode *node, int leave) {
    if (!node || s->failed) return;
    if (s->count == s->capacity) {
        size_t cap = s->capacity ? s->capacity * 2 : 64;
        if (cap < s->capacity || cap > SIZE_MAX / sizeof(*s->items)) { s->failed = 1; return; }
        WalkItem *items = realloc(s->items, cap * sizeof(*items));
        if (!items) { s->failed = 1; return; }
        s->items = items;
        s->capacity = cap;
    }
    s->items[s->count++] = (WalkItem){ node, leave };
}

#define WALK_NODE(n) walk_push(s, (n), 0)
#define WALK_LIST(l) do { \
    LpNodeList *_list = &(l); \
    if (_list->items) for (int _i = 0; _i < _list->count; _i++) walk_push(s, _list->items[_i], 0); \
} while (0)

static void walk_children(LpNode *node, WalkStack *s) {
    switch (node->kind) {
        case LP_STMT_SELECT:
            WALK_LIST(node->u.select.result_columns);
            WALK_NODE(node->u.select.from);
            WALK_NODE(node->u.select.where);
            WALK_LIST(node->u.select.group_by);
            WALK_NODE(node->u.select.having);
            WALK_LIST(node->u.select.window_defs);
            WALK_NODE(node->u.select.qualify);
            WALK_LIST(node->u.select.distinct_on);
            WALK_LIST(node->u.select.order_by);
            WALK_NODE(node->u.select.limit);
            WALK_NODE(node->u.select.with);
            break;

        case LP_COMPOUND_SELECT:
            WALK_NODE(node->u.compound.left);
            WALK_NODE(node->u.compound.right);
            break;

        case LP_STMT_INSERT:
            WALK_LIST(node->u.insert.columns);
            WALK_NODE(node->u.insert.source);
            WALK_NODE(node->u.insert.upsert);
            WALK_LIST(node->u.insert.returning);
            break;

        case LP_STMT_UPDATE:
            WALK_LIST(node->u.update.set_clauses);
            WALK_NODE(node->u.update.from);
            WALK_NODE(node->u.update.where);
            WALK_LIST(node->u.update.order_by);
            WALK_NODE(node->u.update.limit);
            WALK_LIST(node->u.update.returning);
            break;

        case LP_STMT_DELETE:
            WALK_NODE(node->u.del.where);
            WALK_LIST(node->u.del.order_by);
            WALK_NODE(node->u.del.limit);
            WALK_LIST(node->u.del.returning);
            break;

        case LP_STMT_CREATE_TABLE:
            WALK_LIST(node->u.create_table.columns);
            WALK_LIST(node->u.create_table.constraints);
            WALK_NODE(node->u.create_table.as_select);
            break;

        case LP_STMT_CREATE_INDEX:
            WALK_LIST(node->u.create_index.columns);
            WALK_NODE(node->u.create_index.where);
            break;

        case LP_STMT_CREATE_VIEW:
            WALK_LIST(node->u.create_view.col_names);
            WALK_NODE(node->u.create_view.select);
            break;

        case LP_STMT_CREATE_TRIGGER:
            WALK_LIST(node->u.create_trigger.update_columns);
            WALK_NODE(node->u.create_trigger.when);
            WALK_LIST(node->u.create_trigger.body);
            break;

        case LP_STMT_CREATE_VTABLE:
            break;

        case LP_STMT_DROP:
            break;

        case LP_STMT_BEGIN:
        case LP_STMT_COMMIT:
        case LP_STMT_ROLLBACK:
        case LP_STMT_SAVEPOINT:
        case LP_STMT_RELEASE:
        case LP_STMT_ROLLBACK_TO:
            break;

        case LP_STMT_PRAGMA:
            break;

        case LP_STMT_VACUUM:
            WALK_NODE(node->u.vacuum.into);
            break;

        case LP_STMT_REINDEX:
        case LP_STMT_ANALYZE:
            break;

        case LP_STMT_ATTACH:
            WALK_NODE(node->u.attach.filename);
            WALK_NODE(node->u.attach.dbname);
            WALK_NODE(node->u.attach.key);
            break;

        case LP_STMT_DETACH:
            WALK_NODE(node->u.detach.dbname);
            break;

        case LP_STMT_ALTER:
            WALK_NODE(node->u.alter.column_def);
            break;

        case LP_STMT_EXPLAIN:
            WALK_NODE(node->u.explain.stmt);
            break;

        case LP_EXPR_LITERAL_INT:
        case LP_EXPR_LITERAL_FLOAT:
        case LP_EXPR_LITERAL_STRING:
        case LP_EXPR_LITERAL_BLOB:
        case LP_EXPR_LITERAL_NULL:
        case LP_EXPR_LITERAL_BOOL:
        case LP_EXPR_FLAG_TOKEN:
            break;

        case LP_EXPR_COLUMN_REF:
            break;

        case LP_EXPR_BINARY_OP:
            WALK_NODE(node->u.binary.left);
            WALK_NODE(node->u.binary.right);
            WALK_NODE(node->u.binary.escape);
            break;

        case LP_EXPR_UNARY_OP:
            WALK_NODE(node->u.unary.operand);
            break;

        case LP_EXPR_FUNCTION:
            WALK_LIST(node->u.function.args);
            WALK_LIST(node->u.function.order_by);
            WALK_NODE(node->u.function.filter);
            WALK_NODE(node->u.function.over);
            break;

        case LP_EXPR_CAST:
            WALK_NODE(node->u.cast.expr);
            break;

        case LP_EXPR_INTERVAL:
            WALK_NODE(node->u.interval.amount);
            break;

        case LP_EXPR_COLLATE:
            WALK_NODE(node->u.collate.expr);
            break;

        case LP_EXPR_BETWEEN:
            WALK_NODE(node->u.between.expr);
            WALK_NODE(node->u.between.low);
            WALK_NODE(node->u.between.high);
            break;

        case LP_EXPR_IN:
            WALK_NODE(node->u.in.expr);
            WALK_LIST(node->u.in.values);
            WALK_NODE(node->u.in.select);
            break;

        case LP_EXPR_EXISTS:
            WALK_NODE(node->u.exists.select);
            break;

        case LP_EXPR_SUBQUERY:
            WALK_NODE(node->u.subquery.select);
            break;

        case LP_EXPR_CASE:
            WALK_NODE(node->u.case_.operand);
            WALK_LIST(node->u.case_.when_exprs);
            WALK_NODE(node->u.case_.else_expr);
            break;

        case LP_EXPR_RAISE:
            WALK_NODE(node->u.raise.message);
            break;

        case LP_EXPR_VARIABLE:
            break;

        case LP_EXPR_STAR:
            WALK_LIST(node->u.star.exclude);
            WALK_LIST(node->u.star.changes);
            break;

        case LP_EXPR_VECTOR:
            WALK_LIST(node->u.vector.values);
            break;

        case LP_RESULT_COLUMN:
            WALK_NODE(node->u.result_column.expr);
            break;

        case LP_FROM_TABLE:
            WALK_LIST(node->u.from_table.func_args);
            break;

        case LP_FROM_SUBQUERY:
            WALK_NODE(node->u.from_subquery.select);
            WALK_LIST(node->u.from_subquery.columns);
            break;

        case LP_JOIN_CLAUSE:
            WALK_NODE(node->u.join.left);
            WALK_NODE(node->u.join.right);
            WALK_NODE(node->u.join.on_expr);
            WALK_LIST(node->u.join.using_columns);
            break;

        case LP_ORDER_TERM:
            WALK_NODE(node->u.order_term.expr);
            break;

        case LP_LIMIT:
            WALK_NODE(node->u.limit.count);
            WALK_NODE(node->u.limit.offset);
            break;

        case LP_COLUMN_DEF:
            WALK_LIST(node->u.column_def.constraints);
            break;

        case LP_COLUMN_CONSTRAINT:
            WALK_NODE(node->u.column_constraint.expr);
            WALK_NODE(node->u.column_constraint.fk);
            break;

        case LP_TABLE_CONSTRAINT:
            WALK_LIST(node->u.table_constraint.columns);
            WALK_NODE(node->u.table_constraint.expr);
            WALK_NODE(node->u.table_constraint.fk);
            break;

        case LP_FOREIGN_KEY:
            WALK_LIST(node->u.foreign_key.columns);
            break;

        case LP_CTE:
            WALK_LIST(node->u.cte.columns);
            WALK_NODE(node->u.cte.select);
            break;

        case LP_WITH:
            WALK_LIST(node->u.with.ctes);
            break;

        case LP_UPSERT:
            WALK_LIST(node->u.upsert.conflict_target);
            WALK_NODE(node->u.upsert.conflict_where);
            WALK_LIST(node->u.upsert.set_clauses);
            WALK_NODE(node->u.upsert.where);
            WALK_NODE(node->u.upsert.next);
            break;

        case LP_RETURNING:
            WALK_LIST(node->u.returning.columns);
            break;

        case LP_WINDOW_DEF:
            WALK_LIST(node->u.window_def.partition_by);
            WALK_LIST(node->u.window_def.order_by);
            WALK_NODE(node->u.window_def.frame);
            break;

        case LP_WINDOW_FRAME:
            WALK_NODE(node->u.window_frame.start);
            WALK_NODE(node->u.window_frame.end);
            break;

        case LP_FRAME_BOUND:
            WALK_NODE(node->u.frame_bound.expr);
            break;

        case LP_SET_CLAUSE:
            WALK_LIST(node->u.set_clause.columns);
            WALK_NODE(node->u.set_clause.expr);
            break;

        case LP_INDEX_COLUMN:
            WALK_NODE(node->u.index_column.expr);
            break;

        case LP_VALUES_ROW:
            WALK_LIST(node->u.values_row.values);
            break;

        case LP_TRIGGER_CMD:
            WALK_NODE(node->u.trigger_cmd.stmt);
            break;

        case LP_NODE_KIND_COUNT:
            break;
    }
}

#undef WALK_NODE
#undef WALK_LIST

int lp_ast_walk(LpNode *root, LpVisitor *visitor) {
    if (!root || !visitor) return 0;
    WalkStack s = {0};
    walk_push(&s, root, 0);
    while (s.count && !s.failed) {
        WalkItem item = s.items[--s.count];
        if (item.leave) {
            if (visitor->leave && visitor->leave(visitor, item.node) == 2) break;
            continue;
        }
        int rc = visitor->enter ? visitor->enter(visitor, item.node) : 0;
        if (rc == 2) break;
        walk_push(&s, item.node, 1);
        size_t first = s.count;
        if (rc == 0) walk_children(item.node, &s);
        /* Children are collected in source order but consumed from the end. */
        for (size_t i = first, j = s.count; i < j && i < --j; i++) {
            WalkItem tmp = s.items[i]; s.items[i] = s.items[j]; s.items[j] = tmp;
        }
    }
    free(s.items);
    return s.failed ? -1 : 0;
}

/*
** How deep the expressions of a statement nest, counted as DuckDB's `max_expression_depth` counts them (see the header).
** One walk: `enter` and `leave` pair in order, so a running level and its high-water mark need no stack of their own.
*/
typedef struct { long level, deepest; } ExprDepth;

static int expr_level(const LpNode *n) {
    const LpNode *p = n->parent;
    /* count(*) has no argument in DuckDB's tree: the star under a call is no level. */
    if (n->kind == LP_EXPR_STAR && p && p->kind == LP_EXPR_FUNCTION) return 0;
    if (n->kind >= LP_EXPR_LITERAL_INT && n->kind <= LP_EXPR_VECTOR) {
        /* A run of one AND or of one OR along the left spine is one level, as DuckDB flattens a conjunction. */
        if (n->kind == LP_EXPR_BINARY_OP && (n->u.binary.op == LP_OP_AND || n->u.binary.op == LP_OP_OR)
            && p && p->kind == LP_EXPR_BINARY_OP && p->u.binary.op == n->u.binary.op && p->u.binary.left == n) return 0;
        return 1;
    }
    /* A subquery inside an expression binds with the depth of the expression that holds it, and DuckDB charges it six
       levels in all: the expression (1) and what this adds. A derived table, a CTE and a compound branch start afresh. */
    if ((n->kind == LP_STMT_SELECT || n->kind == LP_COMPOUND_SELECT) && p
        && (p->kind == LP_EXPR_IN || p->kind == LP_EXPR_EXISTS || p->kind == LP_EXPR_SUBQUERY)) return 5;
    return 0;
}

static int expr_depth_enter(LpVisitor *v, LpNode *node) {
    ExprDepth *d = (ExprDepth *)v->user_data;
    d->level += expr_level(node);
    if (d->level > d->deepest) d->deepest = d->level;
    return 0;
}

static int expr_depth_leave(LpVisitor *v, LpNode *node) {
    ((ExprDepth *)v->user_data)->level -= expr_level(node);
    return 0;
}

int lp_expr_depth(LpNode *root, long *depth) {
    ExprDepth d = {0, 0};
    LpVisitor v = { &d, expr_depth_enter, expr_depth_leave };
    int rc = lp_ast_walk(root, &v);
    *depth = d.deepest;
    return rc;
}

const char *lp_error_code_name(LpErrorCode code) {
    switch (code) {
        case LP_ERR_SYNTAX:         return "syntax";
        case LP_ERR_ILLEGAL_TOKEN:  return "illegal_token";
        case LP_ERR_INCOMPLETE:     return "incomplete";
        case LP_ERR_STACK_OVERFLOW: return "stack_overflow";
        case LP_ERR_MEMORY_LIMIT:   return "memory_limit";
    }
    return "unknown";
}

