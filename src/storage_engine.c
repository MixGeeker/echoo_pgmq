/*
 * Native PostgreSQL 18+ C batch storage engine for echoo_pgmq.
 *
 * Bypasses PL/pgSQL and SPI per-message overhead by operating directly on the
 * ordinary WAL-logged echoo_pgmq tables via PostgreSQL 18 TableAM, IndexAM
 * (including nbtree native SK_SEARCHARRAY batch scans and direct index_insert),
 * and SysCache APIs, while preserving 100% of the schema, locking order, ACL,
 * capacity, durability (synchronous_commit=on, fsync=on, full_page_writes=on),
 * poison-message quarantine and pg_dump invariants.
 */
#include "postgres.h"
#if PG_VERSION_NUM < 180000
#error "echoo_pgmq requires PostgreSQL 18 or newer"
#endif

#include "access/detoast.h"
#include "access/genam.h"
#include "access/heapam.h"
#include "access/htup_details.h"
#include "access/skey.h"
#include "access/table.h"
#include "access/tableam.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "catalog/index.h"
#include "catalog/namespace.h"
#include "catalog/pg_authid.h"
#include "catalog/pg_attribute.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type_d.h"
#include "commands/sequence.h"
#include "executor/executor.h"
#include "executor/tuptable.h"
#include "miscadmin.h"
#include "nodes/pg_list.h"
#include "storage/lmgr.h"
#include "storage/proc.h"
#include "utils/acl.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/timeout.h"
#include "utils/timestamp.h"
#include "utils/uuid.h"

#include "echoo_pgmq.h"
#include "echoo_storage_batch.h"

#include <limits.h>
#include <stdlib.h>
#include <string.h>

/*
 * Exact column numbers (1-based AttrNumber) for echoo_pgmq tables as defined
 * in sql/echoo_pgmq--0.1.0.sql through 0.1.2.sql.
 */
#define NATTS_LIMITS    6
#define ATT_LIM_SINGLETON         1
#define ATT_LIM_MAX_MESSAGES      2
#define ATT_LIM_MAX_BYTES         3
#define ATT_LIM_MAX_MESSAGE_BYTES 4
#define ATT_LIM_MESSAGE_COUNT     5
#define ATT_LIM_TOTAL_BYTES       6

#define NATTS_QUEUES    12
#define ATT_Q_QUEUE_ID            1
#define ATT_Q_NAME                2
#define ATT_Q_MAX_MESSAGES        3
#define ATT_Q_MAX_BYTES           4
#define ATT_Q_MAX_MESSAGE_BYTES   5
#define ATT_Q_MAX_ATTEMPTS        6
#define ATT_Q_MESSAGE_COUNT       7
#define ATT_Q_TOTAL_BYTES         8
#define ATT_Q_MAX_IDEMP_KEYS      9
#define ATT_Q_IDEMP_KEYS          10
#define ATT_Q_IDEMP_WINDOW        11
#define ATT_Q_CREATED_AT          12

#define NATTS_ACL       5
#define ATT_ACL_QUEUE_ID          1
#define ATT_ACL_PRINCIPAL         2
#define ATT_ACL_PRINCIPAL_ROLE    3
#define ATT_ACL_CAN_PRODUCE       4
#define ATT_ACL_CAN_CONSUME       5

#define NATTS_MESSAGES  13
#define ATT_MSG_ID                1
#define ATT_MSG_QUEUE_ID          2
#define ATT_MSG_BODY              3
#define ATT_MSG_STATE             4
#define ATT_MSG_CREATED_AT        5
#define ATT_MSG_AVAILABLE_AT      6
#define ATT_MSG_LEASE_UNTIL       7
#define ATT_MSG_OWNER             8
#define ATT_MSG_GENERATION        9
#define ATT_MSG_ATTEMPTS          10
#define ATT_MSG_ATTEMPT_LIMIT     11
#define ATT_MSG_EXHAUSTED         12
#define ATT_MSG_LAST_ERROR        13

#define ECHOO_MULTI_INSERT_CHUNK  256
#define ECHOO_EXHAUSTED_SWEEP_US  250000 /* 250ms lazy sweep interval */
#define ECHOO_MAX_POISON_PER_Q    8
#define ECHOO_MAX_EXHAUSTED_SWEEP 64
#define ECHOO_STACK_SETTLE_MAX    256
#define ECHOO_LINK_CLAIM_SAFETY_CAP 1024

#if PG_VERSION_NUM >= 190000
/* PostgreSQL 19 adds scan/option flags to these AM entry points and folds
 * ExecInsertIndexTuples' booleans into EIIT_* flags. */
#define ECHOO_INDEX_BEGINSCAN(heap, idx, snap, nkeys) \
    index_beginscan((heap), (idx), (snap), NULL, (nkeys), 0, 0)
#define ECHOO_TUPLE_UPDATE(rel, otid, slot, cid, snap, tmfd, lockmode, upd) \
    table_tuple_update((rel), (otid), (slot), (cid), 0, (snap), InvalidSnapshot, \
                       true, (tmfd), (lockmode), (upd))
#define ECHOO_TUPLE_DELETE(rel, tid, cid, snap, tmfd) \
    table_tuple_delete((rel), (tid), (cid), 0, (snap), InvalidSnapshot, true, (tmfd))
#define ECHOO_INSERT_INDEX_TUPLES(rri, slot, estate, summarizing) \
    ExecInsertIndexTuples((rri), (estate), (summarizing) ? EIIT_ONLY_SUMMARIZING : 0, \
                          (slot), NIL, NULL)
#else
#define ECHOO_INDEX_BEGINSCAN(heap, idx, snap, nkeys) \
    index_beginscan((heap), (idx), (snap), NULL, (nkeys), 0)
#define ECHOO_TUPLE_UPDATE(rel, otid, slot, cid, snap, tmfd, lockmode, upd) \
    table_tuple_update((rel), (otid), (slot), (cid), (snap), InvalidSnapshot, \
                       true, (tmfd), (lockmode), (upd))
#define ECHOO_TUPLE_DELETE(rel, tid, cid, snap, tmfd) \
    table_tuple_delete((rel), (tid), (cid), (snap), InvalidSnapshot, true, (tmfd), false)
#define ECHOO_INSERT_INDEX_TUPLES(rri, slot, estate, summarizing) \
    ExecInsertIndexTuples((rri), (slot), (estate), false, false, NULL, NIL, (summarizing))
#endif

/* Process-local OID cache invalidated automatically by PG relcache/syscache. */
typedef struct EchooOidCache
{
    bool valid;
    bool callbacks_registered;
    Oid nsp_oid;
    Oid limits_rel;
    Oid limits_pkey;
    Oid queues_rel;
    Oid queues_pkey;
    Oid queues_name_key;
    Oid acl_rel;
    Oid acl_pkey;
    Oid messages_rel;
    Oid messages_pkey;
    Oid messages_visible_idx;
    Oid messages_exhausted_idx;
    Oid messages_dead_idx;
    Oid messages_id_seq;
} EchooOidCache;

static EchooOidCache oid_cache = {0};
static bool session_initialized = false;
static TimestampTz last_exhausted_sweep = 0;
static bool saw_exhausted_message = false;

static void
echoo_relcache_inval(Datum arg, Oid relid)
{
    (void) arg;
    if (relid == InvalidOid ||
        relid == oid_cache.limits_rel ||
        relid == oid_cache.queues_rel ||
        relid == oid_cache.acl_rel ||
        relid == oid_cache.messages_rel ||
        relid == oid_cache.messages_id_seq ||
        relid == oid_cache.limits_pkey ||
        relid == oid_cache.queues_pkey ||
        relid == oid_cache.queues_name_key ||
        relid == oid_cache.acl_pkey ||
        relid == oid_cache.messages_pkey ||
        relid == oid_cache.messages_visible_idx ||
        relid == oid_cache.messages_exhausted_idx ||
        relid == oid_cache.messages_dead_idx)
    {
        oid_cache.valid = false;
    }
}

static void
echoo_syscache_inval(Datum arg, int cacheid, uint32 hashvalue)
{
    (void) arg;
    (void) cacheid;
    (void) hashvalue;
    oid_cache.valid = false;
}

static void
ensure_worker_gucs(void)
{
    if (synchronous_commit < SYNCHRONOUS_COMMIT_ON)
        SetConfigOption("synchronous_commit", "on", PGC_USERSET, PGC_S_SESSION);
    if (LockTimeout != 1000)
        SetConfigOption("lock_timeout", "1000ms", PGC_USERSET, PGC_S_SESSION);
    if (!namespace_search_path || strcmp(namespace_search_path, "pg_catalog") != 0)
        SetConfigOption("search_path", "pg_catalog", PGC_USERSET, PGC_S_SESSION);
}

void
echoo_storage_init_session(void)
{
    MemoryContext caller_ctx = CurrentMemoryContext;

    if (!oid_cache.callbacks_registered)
    {
        CacheRegisterRelcacheCallback(echoo_relcache_inval, (Datum) 0);
        CacheRegisterSyscacheCallback(PROCOID, echoo_syscache_inval, (Datum) 0);
        CacheRegisterSyscacheCallback(NAMESPACEOID, echoo_syscache_inval, (Datum) 0);
        oid_cache.callbacks_registered = true;
    }

    PG_TRY();
    {
        StartTransactionCommand();
        SetConfigOption("synchronous_commit", "on", PGC_USERSET, PGC_S_SESSION);
        SetConfigOption("search_path", "pg_catalog", PGC_USERSET, PGC_S_SESSION);
        SetConfigOption("lock_timeout", "1000ms", PGC_USERSET, PGC_S_SESSION);
        CommitTransactionCommand();
        session_initialized = true;
    }
    PG_CATCH();
    {
        ErrorData *error;
        MemoryContextSwitchTo(caller_ctx);
        error = CopyErrorData();
        FlushErrorState();
        AbortCurrentTransaction();
        ereport(LOG, (errmsg("echoo_pgmq: session GUC initialization failed (SQLSTATE %s)",
                             unpack_sql_state(error->sqlerrcode))));
        FreeErrorData(error);
    }
    PG_END_TRY();
}

/* ---------------- Batch Lifecycle & Arena Helpers ---------------- */

void
echoo_batch_init(EchooBatch *batch)
{
    memset(batch, 0, sizeof(*batch));
}

void
echoo_batch_reset(EchooBatch *batch)
{
    batch->publish_count = 0;
    batch->settle_count = 0;
    batch->claim_req_count = 0;
    batch->claimed_count = 0;
    batch->arena_used = 0;
    batch->global_bytes_budget = 0;
    batch->tx_aborted = false;
    batch->sqlstate = 0;
}

void
echoo_batch_free(EchooBatch *batch)
{
    free(batch->publishes);
    free(batch->settles);
    free(batch->claims);
    free(batch->claimed);
    free(batch->arena);
    memset(batch, 0, sizeof(*batch));
}

bool
echoo_batch_add_publish(EchooBatch *batch, const EchooBatchPublish *item)
{
    if (batch->publish_count >= batch->publish_cap)
    {
        int new_cap = batch->publish_cap ? batch->publish_cap * 2 : 256;
        EchooBatchPublish *grown = realloc(batch->publishes,
                                           (size_t) new_cap * sizeof(*grown));
        if (!grown)
            return false;
        batch->publishes = grown;
        batch->publish_cap = new_cap;
    }
    batch->publishes[batch->publish_count] = *item;
    batch->publishes[batch->publish_count].accepted = false;
    batch->publishes[batch->publish_count].id = 0;
    batch->publishes[batch->publish_count].generation = 0;
    batch->publishes[batch->publish_count].fused_claim_idx = -1;
    batch->publish_count++;
    return true;
}

bool
echoo_batch_add_settle(EchooBatch *batch, const EchooBatchSettle *item)
{
    if (batch->settle_count >= batch->settle_cap)
    {
        int new_cap = batch->settle_cap ? batch->settle_cap * 2 : 256;
        EchooBatchSettle *grown = realloc(batch->settles,
                                          (size_t) new_cap * sizeof(*grown));
        if (!grown)
            return false;
        batch->settles = grown;
        batch->settle_cap = new_cap;
    }
    batch->settles[batch->settle_count] = *item;
    batch->settles[batch->settle_count].applied = false;
    batch->settle_count++;
    return true;
}

int
echoo_batch_add_claim(EchooBatch *batch, const EchooBatchClaimReq *req)
{
    int idx;
    if (batch->claim_req_count >= batch->claim_req_cap)
    {
        int new_cap = batch->claim_req_cap ? batch->claim_req_cap * 2 : 32;
        EchooBatchClaimReq *grown = realloc(batch->claims,
                                            (size_t) new_cap * sizeof(*grown));
        if (!grown)
            return -1;
        batch->claims = grown;
        batch->claim_req_cap = new_cap;
    }
    idx = batch->claim_req_count++;
    batch->claims[idx] = *req;
    batch->claims[idx].claimed_count = 0;
    batch->claims[idx].fused_count = 0;
    batch->claims[idx].hit_empty = false;
    batch->claims[idx].auth_failed = false;
    return idx;
}

static unsigned char *
batch_arena_alloc(EchooBatch *batch, size_t size)
{
    size_t needed;
    if (size == 0)
        return batch->arena;
    if (size > SIZE_MAX - batch->arena_used)
        return NULL;
    needed = batch->arena_used + size;
    if (needed > batch->arena_cap)
    {
        size_t new_cap = batch->arena_cap ? batch->arena_cap : (256 * 1024);
        unsigned char *grown;
        while (new_cap < needed)
        {
            if (new_cap > SIZE_MAX / 2)
            {
                new_cap = needed;
                break;
            }
            new_cap *= 2;
        }
        grown = realloc(batch->arena, new_cap);
        if (!grown)
            return NULL;
        /* Fix up existing backlog-claimed body pointers if arena moved. */
        if (batch->arena && grown != batch->arena)
        {
            int i;
            for (i = 0; i < batch->claimed_count; ++i)
            {
                if (batch->claimed[i].publish_index < 0 && batch->claimed[i].body)
                {
                    ptrdiff_t off = batch->claimed[i].body - batch->arena;
                    batch->claimed[i].body = grown + off;
                }
            }
        }
        batch->arena = grown;
        batch->arena_cap = new_cap;
    }
    {
        unsigned char *ptr = batch->arena + batch->arena_used;
        batch->arena_used += size;
        return ptr;
    }
}

static bool
batch_push_claimed(EchooBatch *batch, const EchooBatchClaimedMsg *msg)
{
    if (batch->claimed_count >= batch->claimed_cap)
    {
        int new_cap = batch->claimed_cap ? batch->claimed_cap * 2 : 256;
        EchooBatchClaimedMsg *grown = realloc(batch->claimed,
                                              (size_t) new_cap * sizeof(*grown));
        if (!grown)
            return false;
        batch->claimed = grown;
        batch->claimed_cap = new_cap;
    }
    batch->claimed[batch->claimed_count++] = *msg;
    return true;
}

/* ---------------- OID & Permission Resolution ---------------- */

static void
check_worker_func_acl(Oid nsp_oid, const char *func_name, int nargs, const Oid *argtypes)
{
    oidvector *args = buildoidvector(argtypes, nargs);
    HeapTuple proctup = SearchSysCache3(PROCNAMEARGSNSP,
                                        CStringGetDatum(func_name),
                                        PointerGetDatum(args),
                                        ObjectIdGetDatum(nsp_oid));
    Oid func_oid;
    if (!HeapTupleIsValid(proctup))
        ereport(ERROR, (errcode(ERRCODE_UNDEFINED_FUNCTION),
                        errmsg("echoo_pgmq: required function %s not found", func_name)));
    func_oid = ((Form_pg_proc) GETSTRUCT(proctup))->oid;
    ReleaseSysCache(proctup);
    if (object_aclcheck(ProcedureRelationId, func_oid, GetUserId(), ACL_EXECUTE) != ACLCHECK_OK)
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                        errmsg("echoo_pgmq: worker lacks EXECUTE privilege on %s", func_name)));
}

static Oid
require_rel_oid(Oid nsp_oid, const char *relname)
{
    Oid oid = get_relname_relid(relname, nsp_oid);
    if (!OidIsValid(oid))
        ereport(ERROR, (errcode(ERRCODE_UNDEFINED_TABLE),
                        errmsg("echoo_pgmq: relation %s not found", relname)));
    return oid;
}

/*
 * The engine addresses columns by fixed attribute number. Verify the live
 * table layout once per OID-cache refresh so that a future SQL version (or an
 * administrator ALTER) that changes these tables makes the worker fall back to
 * the SQL function path instead of writing into the wrong columns.
 */
typedef struct EchooExpectedColumn
{
    const char *name;
    Oid type;
} EchooExpectedColumn;

static const EchooExpectedColumn expected_limits[NATTS_LIMITS] = {
    {"singleton", BOOLOID}, {"max_messages", INT8OID}, {"max_bytes", INT8OID},
    {"max_message_bytes", INT4OID}, {"message_count", INT8OID}, {"total_bytes", INT8OID}
};
static const EchooExpectedColumn expected_queues[NATTS_QUEUES] = {
    {"queue_id", INT8OID}, {"name", TEXTOID}, {"max_messages", INT8OID},
    {"max_bytes", INT8OID}, {"max_message_bytes", INT4OID}, {"max_attempts", INT4OID},
    {"message_count", INT8OID}, {"total_bytes", INT8OID}, {"max_idempotency_keys", INT4OID},
    {"idempotency_keys", INT4OID}, {"idempotency_window_seconds", INT4OID},
    {"created_at", TIMESTAMPTZOID}
};
static const EchooExpectedColumn expected_acl[NATTS_ACL] = {
    {"queue_id", INT8OID}, {"principal", TEXTOID}, {"principal_role", REGROLEOID},
    {"can_produce", BOOLOID}, {"can_consume", BOOLOID}
};
static const EchooExpectedColumn expected_messages[NATTS_MESSAGES] = {
    {"id", INT8OID}, {"queue_id", INT8OID}, {"body", BYTEAOID}, {"state", TEXTOID},
    {"created_at", TIMESTAMPTZOID}, {"available_at", TIMESTAMPTZOID},
    {"lease_until", TIMESTAMPTZOID}, {"owner", UUIDOID}, {"generation", INT8OID},
    {"attempts", INT4OID}, {"attempt_limit", INT4OID}, {"exhausted", BOOLOID},
    {"last_error", TEXTOID}
};

static bool storage_layout_unsupported = false;

bool
echoo_storage_batch_supported(void)
{
    return !storage_layout_unsupported;
}

static void
verify_rel_layout(Oid relid, const char *relname,
                  const EchooExpectedColumn *expected, int natts)
{
    Relation rel = table_open(relid, AccessShareLock);
    TupleDesc desc = RelationGetDescr(rel);
    int i;
    bool ok = (desc->natts == natts);

    for (i = 0; ok && i < natts; ++i)
    {
        Form_pg_attribute att = TupleDescAttr(desc, i);
        if (att->attisdropped || att->atttypid != expected[i].type ||
            strcmp(NameStr(att->attname), expected[i].name) != 0)
            ok = false;
    }
    table_close(rel, AccessShareLock);
    if (!ok)
    {
        storage_layout_unsupported = true;
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                        errmsg("echoo_pgmq: table echoo_pgmq.%s layout differs from the native batch engine",
                               relname)));
    }
}

static void
resolve_oid_cache(void)
{
    Oid nsp_oid;
    Oid pub_args[3] = {TEXTOID, BYTEAOID, TEXTOID};
    Oid claim_args[4] = {TEXTOID, TEXTOID, UUIDOID, INT4OID};
    Oid settle_args[6] = {TEXTOID, INT8OID, INT8OID, UUIDOID, TEXTOID, TEXTOID};
    Oid auth_args[3] = {TEXTOID, TEXTOID, TEXTOID};

    if (oid_cache.valid)
        return;

    nsp_oid = get_namespace_oid("echoo_pgmq", true);
    if (!OidIsValid(nsp_oid))
        ereport(ERROR, (errcode(ERRCODE_UNDEFINED_SCHEMA),
                        errmsg("echoo_pgmq: schema not installed")));

    /* Preserve the exact privilege boundary: worker must retain EXECUTE on all
     * four private worker functions. */
    check_worker_func_acl(nsp_oid, "publish", 3, pub_args);
    check_worker_func_acl(nsp_oid, "claim", 4, claim_args);
    check_worker_func_acl(nsp_oid, "settle", 6, settle_args);
    check_worker_func_acl(nsp_oid, "authorize", 3, auth_args);

    oid_cache.nsp_oid = nsp_oid;
    oid_cache.limits_rel = require_rel_oid(nsp_oid, "limits");
    oid_cache.limits_pkey = require_rel_oid(nsp_oid, "limits_pkey");
    oid_cache.queues_rel = require_rel_oid(nsp_oid, "queues");
    oid_cache.queues_pkey = require_rel_oid(nsp_oid, "queues_pkey");
    oid_cache.queues_name_key = require_rel_oid(nsp_oid, "queues_name_key");
    oid_cache.acl_rel = require_rel_oid(nsp_oid, "queue_acl");
    oid_cache.acl_pkey = require_rel_oid(nsp_oid, "queue_acl_pkey");
    oid_cache.messages_rel = require_rel_oid(nsp_oid, "messages");
    oid_cache.messages_pkey = require_rel_oid(nsp_oid, "messages_pkey");
    oid_cache.messages_visible_idx = require_rel_oid(nsp_oid, "messages_visible");
    oid_cache.messages_exhausted_idx = require_rel_oid(nsp_oid, "messages_exhausted");
    oid_cache.messages_dead_idx = require_rel_oid(nsp_oid, "messages_dead");
    oid_cache.messages_id_seq = require_rel_oid(nsp_oid, "messages_id_seq");

    verify_rel_layout(oid_cache.limits_rel, "limits", expected_limits, NATTS_LIMITS);
    verify_rel_layout(oid_cache.queues_rel, "queues", expected_queues, NATTS_QUEUES);
    verify_rel_layout(oid_cache.acl_rel, "queue_acl", expected_acl, NATTS_ACL);
    verify_rel_layout(oid_cache.messages_rel, "messages", expected_messages, NATTS_MESSAGES);
    oid_cache.valid = true;
}


/* ---------------- Per-Batch Working Structures (Transaction-Scoped) ---------------- */

typedef struct BatchQueueCtx
{
    const char *name;
    bool exists;
    bool need_quota_lock;
    bool locked;
    bool backlog_drained;
    int64 queue_id;
    int64 max_messages;
    int64 max_bytes;
    int32 max_message_bytes;
    int32 max_attempts;
    int64 message_count;
    int64 total_bytes;
    int64 delta_count;
    int64 delta_bytes;
    ItemPointerData tid;
    HeapTuple locked_tuple;
    int rr_cursor;          /* round-robin cursor across claims for this queue */
    int claim_count;        /* number of claim reqs targeting this queue */
    int *claim_indices;     /* array of indices into batch->claims */
} BatchQueueCtx;

typedef struct BatchAclEntry
{
    int q_idx;
    const char *identity;
    bool can_produce;
    bool can_consume;
} BatchAclEntry;

typedef struct BatchClaimState
{
    int q_idx;
    int acl_idx;
    int effective_inflight;
    int remaining_want;
    bool has_bytes_limit;
    size_t bytes_left;
    bool stopped;
} BatchClaimState;

typedef struct BatchLimitsCtx
{
    bool loaded;
    int64 max_messages;
    int64 max_bytes;
    int32 max_message_bytes;
    int64 message_count;
    int64 total_bytes;
    int64 delta_count;
    int64 delta_bytes;
    ItemPointerData tid;
    HeapTuple locked_tuple;
} BatchLimitsCtx;

typedef struct SettleCand
{
    int64 id;
    int settle_idx;
} SettleCand;

typedef enum MsgIdxStateKind
{
    MSG_STATE_READY = 0,
    MSG_STATE_INFLIGHT = 1,
    MSG_STATE_DEAD = 2
} MsgIdxStateKind;

typedef struct MsgInsertMeta
{
    int64 id;
    int64 queue_id;
    TimestampTz available_at;
    MsgIdxStateKind state;
    bool exhausted;
} MsgInsertMeta;

/*
 * Direct PG 18 index insertion context for echoo_pgmq.messages.
 * When messages has only the 4 standard schema indexes (all ready), this
 * bypasses CreateExecutorState/ExecOpenIndices/ExecPrepareQual/ExecQual/
 * FormIndexDatum completely, calling native index_insert() with stack Datums
 * and setting indexUnchanged=true on primary-key updates (enabling PG nbtree
 * bottom-up index deletion).
 * If any custom extra index exists, falls back transparently to ExecInsertIndexTuples.
 */
typedef struct MsgIndexCtx
{
    bool fast_mode;
    LOCKMODE idx_lock;
    Relation msg_rel;
    Relation pkey_rel;
    Relation visible_rel;
    Relation exhausted_rel;
    Relation dead_rel;
    IndexInfo *pkey_ii;
    IndexInfo *visible_ii;
    IndexInfo *exhausted_ii;
    IndexInfo *dead_ii;
    /* Fallback executor path when non-standard indexes exist */
    EState **estate_p;
    ResultRelInfo *fallback_rri;
} MsgIndexCtx;

/* ---------------- Helper Functions ---------------- */

static int
cmp_settle_cand(const void *a, const void *b)
{
    const SettleCand *ca = (const SettleCand *) a;
    const SettleCand *cb = (const SettleCand *) b;
    if (ca->id < cb->id)
        return -1;
    if (ca->id > cb->id)
        return 1;
    return (ca->settle_idx < cb->settle_idx) ? -1 : (ca->settle_idx > cb->settle_idx ? 1 : 0);
}

static int
find_or_add_queue(BatchQueueCtx **queues_p, int *count_p, int *cap_p,
                  const char *name, bool need_quota_lock)
{
    int i;
    BatchQueueCtx *queues = *queues_p;
    for (i = 0; i < *count_p; ++i)
    {
        if (queues[i].name == name || strcmp(queues[i].name, name) == 0)
        {
            if (need_quota_lock)
                queues[i].need_quota_lock = true;
            return i;
        }
    }
    if (*count_p >= *cap_p)
    {
        int new_cap = (*cap_p) ? (*cap_p) * 2 : 16;
        queues = (*queues_p) ? repalloc(*queues_p, (size_t) new_cap * sizeof(*queues))
                             : palloc((size_t) new_cap * sizeof(*queues));
        *queues_p = queues;
        *cap_p = new_cap;
    }
    i = (*count_p)++;
    memset(&queues[i], 0, sizeof(queues[i]));
    queues[i].name = name;
    queues[i].need_quota_lock = need_quota_lock;
    return i;
}

static int
find_or_add_acl(BatchAclEntry **acls_p, int *count_p, int *cap_p,
                int q_idx, const char *identity)
{
    int i;
    BatchAclEntry *acls = *acls_p;
    for (i = 0; i < *count_p; ++i)
    {
        if (acls[i].q_idx == q_idx &&
            (acls[i].identity == identity || strcmp(acls[i].identity, identity) == 0))
            return i;
    }
    if (*count_p >= *cap_p)
    {
        int new_cap = (*cap_p) ? (*cap_p) * 2 : 16;
        acls = (*acls_p) ? repalloc(*acls_p, (size_t) new_cap * sizeof(*acls))
                         : palloc((size_t) new_cap * sizeof(*acls));
        *acls_p = acls;
        *cap_p = new_cap;
    }
    i = (*count_p)++;
    acls[i].q_idx = q_idx;
    acls[i].identity = identity;
    acls[i].can_produce = false;
    acls[i].can_consume = false;
    return i;
}

static inline bool
datum_text_equals(Datum d, const char *literal, size_t literal_len)
{
    text *t = DatumGetTextPP(d);
    bool match = (VARSIZE_ANY_EXHDR(t) == literal_len &&
                  memcmp(VARDATA_ANY(t), literal, literal_len) == 0);
    if ((Pointer) t != DatumGetPointer(d))
        pfree(t);
    return match;
}

static bool
messages_has_standard_indexes_only(Relation msg_rel)
{
    List *idx_oids = RelationGetIndexList(msg_rel);
    bool has_pkey = false, has_vis = false, has_exh = false, has_dead = false;
    bool ok = false;

    if (list_length(idx_oids) == 4)
    {
        ListCell *lc;
        foreach(lc, idx_oids)
        {
            Oid oid = lfirst_oid(lc);
            if (oid == oid_cache.messages_pkey)
                has_pkey = true;
            else if (oid == oid_cache.messages_visible_idx)
                has_vis = true;
            else if (oid == oid_cache.messages_exhausted_idx)
                has_exh = true;
            else if (oid == oid_cache.messages_dead_idx)
                has_dead = true;
        }
        ok = (has_pkey && has_vis && has_exh && has_dead);
    }
    list_free(idx_oids);
    return ok;
}

static void
ensure_msg_visible_opened(MsgIndexCtx *mctx)
{
    if (!mctx->visible_rel)
        mctx->visible_rel = index_open(oid_cache.messages_visible_idx, mctx->idx_lock);
    if (!mctx->visible_ii)
        mctx->visible_ii = BuildDummyIndexInfo(mctx->visible_rel);
}

static void
ensure_msg_exhausted_opened(MsgIndexCtx *mctx)
{
    if (!mctx->exhausted_rel)
        mctx->exhausted_rel = index_open(oid_cache.messages_exhausted_idx, mctx->idx_lock);
    if (!mctx->exhausted_ii)
        mctx->exhausted_ii = BuildDummyIndexInfo(mctx->exhausted_rel);
}

static void
ensure_msg_dead_opened(MsgIndexCtx *mctx)
{
    if (!mctx->dead_rel)
        mctx->dead_rel = index_open(oid_cache.messages_dead_idx, mctx->idx_lock);
    if (!mctx->dead_ii)
        mctx->dead_ii = BuildDummyIndexInfo(mctx->dead_rel);
}

static void
insert_msg_indexes_direct(MsgIndexCtx *mctx, ItemPointer tid,
                          int64 msg_id, int64 queue_id, TimestampTz available_at,
                          MsgIdxStateKind state, bool exhausted,
                          bool is_update)
{
    Datum pkey_val = Int64GetDatum(msg_id);
    bool pkey_null = false;

    if (!mctx->pkey_ii)
        mctx->pkey_ii = BuildDummyIndexInfo(mctx->pkey_rel);

    index_insert(mctx->pkey_rel, &pkey_val, &pkey_null, tid, mctx->msg_rel,
                 UNIQUE_CHECK_YES, is_update /* id never changes on UPDATE */,
                 mctx->pkey_ii);

    if (state == MSG_STATE_DEAD)
    {
        Datum dead_vals[2];
        bool dead_nulls[2] = {false, false};
        ensure_msg_dead_opened(mctx);
        dead_vals[0] = Int64GetDatum(queue_id);
        dead_vals[1] = Int64GetDatum(msg_id);
        index_insert(mctx->dead_rel, dead_vals, dead_nulls, tid, mctx->msg_rel,
                     UNIQUE_CHECK_NO, false, mctx->dead_ii);
    }
    else if (!exhausted)
    {
        /* state IN ('ready', 'inflight') AND NOT exhausted */
        Datum vis_vals[3];
        bool vis_nulls[3] = {false, false, false};
        ensure_msg_visible_opened(mctx);
        vis_vals[0] = Int64GetDatum(queue_id);
        vis_vals[1] = TimestampTzGetDatum(available_at);
        vis_vals[2] = Int64GetDatum(msg_id);
        index_insert(mctx->visible_rel, vis_vals, vis_nulls, tid, mctx->msg_rel,
                     UNIQUE_CHECK_NO, false, mctx->visible_ii);
    }
    else if (state == MSG_STATE_INFLIGHT)
    {
        /* state = 'inflight' AND exhausted */
        Datum exh_vals[3];
        bool exh_nulls[3] = {false, false, false};
        ensure_msg_exhausted_opened(mctx);
        exh_vals[0] = Int64GetDatum(queue_id);
        exh_vals[1] = TimestampTzGetDatum(available_at);
        exh_vals[2] = Int64GetDatum(msg_id);
        index_insert(mctx->exhausted_rel, exh_vals, exh_nulls, tid, mctx->msg_rel,
                     UNIQUE_CHECK_NO, false, mctx->exhausted_ii);
    }
}

static void
update_msg_tuple_and_indexes(MsgIndexCtx *mctx,
                             ItemPointer otid, TupleTableSlot *new_slot,
                             int64 msg_id, int64 queue_id, TimestampTz available_at,
                             MsgIdxStateKind state, bool exhausted,
                             CommandId cid, Snapshot snapshot)
{
    TM_FailureData tmfd;
    LockTupleMode lockmode;
    TU_UpdateIndexes update_indexes = TU_None;
    TM_Result tmres;

    tmres = ECHOO_TUPLE_UPDATE(mctx->msg_rel, otid, new_slot, cid, snapshot,
                               &tmfd, &lockmode, &update_indexes);
    if (tmres != TM_Ok)
        elog(ERROR, "echoo_pgmq: locked tuple update failed (tmres=%d)", (int) tmres);

    if (update_indexes != TU_None)
    {
        if (mctx->fast_mode)
        {
            insert_msg_indexes_direct(mctx, &new_slot->tts_tid,
                                      msg_id, queue_id, available_at,
                                      state, exhausted, true);
        }
        else
        {
            ECHOO_INSERT_INDEX_TUPLES(mctx->fallback_rri, new_slot, *mctx->estate_p,
                                      (update_indexes == TU_Summarizing));
            ResetPerTupleExprContext(*mctx->estate_p);
        }
    }
}

/* Lazy-executor update helper for queues & limits (99.9% HOT, zero index work). */
static void
update_quota_tuple_lazy(Relation rel, ResultRelInfo **rri_p, EState **estate_p,
                        int rri_idx, ItemPointer otid, TupleTableSlot *new_slot,
                        CommandId cid, Snapshot snapshot)
{
    TM_FailureData tmfd;
    LockTupleMode lockmode;
    TU_UpdateIndexes update_indexes = TU_None;
    TM_Result tmres;

    tmres = ECHOO_TUPLE_UPDATE(rel, otid, new_slot, cid, snapshot,
                               &tmfd, &lockmode, &update_indexes);
    if (tmres != TM_Ok)
        elog(ERROR, "echoo_pgmq: locked quota tuple update failed (tmres=%d)", (int) tmres);

    if (update_indexes != TU_None)
    {
        if (*estate_p == NULL)
            *estate_p = CreateExecutorState();
        if (*rri_p == NULL)
        {
            *rri_p = palloc0(sizeof(ResultRelInfo));
            InitResultRelInfo(*rri_p, rel, rri_idx, NULL, 0);
            ExecOpenIndices(*rri_p, false);
        }
        /* Pass update=false because our synthetic EState has no planner
         * RangeTblEntry; B-tree unique checks still recognize our own updated
         * tuple version via xmax, and echoo_pgmq has no summarizing indexes. */
        ECHOO_INSERT_INDEX_TUPLES(*rri_p, new_slot, *estate_p,
                                  (update_indexes == TU_Summarizing));
        ResetPerTupleExprContext(*estate_p);
    }
}

/* Lock echoo_pgmq.limits singleton row (FOR UPDATE). */
static void
lock_limits_row(Relation limits_rel, Relation limits_pkey,
                Snapshot snapshot, CommandId cid, BatchLimitsCtx *lctx)
{
    ScanKeyData skey;
    IndexScanDesc scan;
    TupleTableSlot *scan_slot = table_slot_create(limits_rel, NULL);
    TupleTableSlot *lock_slot = table_slot_create(limits_rel, NULL);

    ScanKeyInit(&skey, 1, BTEqualStrategyNumber, F_BOOLEQ, BoolGetDatum(true));
    scan = ECHOO_INDEX_BEGINSCAN(limits_rel, limits_pkey, snapshot, 1);
    index_rescan(scan, &skey, 1, NULL, 0);

    if (index_getnext_slot(scan, ForwardScanDirection, scan_slot))
    {
        ItemPointerData tid = scan_slot->tts_tid;
        TM_FailureData tmfd;
        TM_Result tmres;

        tmres = table_tuple_lock(limits_rel, &tid, snapshot, lock_slot, cid,
                                 LockTupleExclusive, LockWaitBlock,
                                 TUPLE_LOCK_FLAG_LOCK_UPDATE_IN_PROGRESS |
                                 TUPLE_LOCK_FLAG_FIND_LAST_VERSION,
                                 &tmfd);
        if (tmres == TM_Ok)
        {
            slot_getallattrs(lock_slot);
            lctx->loaded = true;
            lctx->tid = tid;
            lctx->max_messages = DatumGetInt64(lock_slot->tts_values[ATT_LIM_MAX_MESSAGES - 1]);
            lctx->max_bytes = DatumGetInt64(lock_slot->tts_values[ATT_LIM_MAX_BYTES - 1]);
            lctx->max_message_bytes = DatumGetInt32(lock_slot->tts_values[ATT_LIM_MAX_MESSAGE_BYTES - 1]);
            lctx->message_count = DatumGetInt64(lock_slot->tts_values[ATT_LIM_MESSAGE_COUNT - 1]);
            lctx->total_bytes = DatumGetInt64(lock_slot->tts_values[ATT_LIM_TOTAL_BYTES - 1]);
            lctx->locked_tuple = ExecCopySlotHeapTuple(lock_slot);
        }
    }

    index_endscan(scan);
    ExecDropSingleTupleTableSlot(lock_slot);
    ExecDropSingleTupleTableSlot(scan_slot);
}

/* Lookup all queues by name reusing a single IndexScanDesc + TupleTableSlot.
 * When queue_count == 1 and need_quota_lock is set, lock immediately in-place
 * to eliminate a redundant queues_pkey lookup (single-queue lock order is
 * strictly limits -> queue). */
static void
lookup_queues_batch(Relation queues_rel, Relation queues_name_key,
                    Snapshot snapshot, CommandId cid,
                    BatchQueueCtx *queues, int queue_count,
                    bool lock_single_inline)
{
    IndexScanDesc scan;
    TupleTableSlot *scan_slot;
    TupleTableSlot *lock_slot = NULL;
    int q;

    if (queue_count <= 0)
        return;

    scan_slot = table_slot_create(queues_rel, NULL);
    if (lock_single_inline)
        lock_slot = table_slot_create(queues_rel, NULL);
    scan = ECHOO_INDEX_BEGINSCAN(queues_rel, queues_name_key, snapshot, 1);

    for (q = 0; q < queue_count; ++q)
    {
        BatchQueueCtx *qctx = &queues[q];
        ScanKeyData skey;
        text *name_text = cstring_to_text(qctx->name);

        ScanKeyInit(&skey, 1, BTEqualStrategyNumber, F_TEXTEQ, PointerGetDatum(name_text));
        skey.sk_collation = queues_name_key->rd_indcollation[0];
        index_rescan(scan, &skey, 1, NULL, 0);

        if (index_getnext_slot(scan, ForwardScanDirection, scan_slot))
        {
            if (lock_single_inline && qctx->need_quota_lock)
            {
                ItemPointerData tid = scan_slot->tts_tid;
                TM_FailureData tmfd;
                TM_Result tmres;

                tmres = table_tuple_lock(queues_rel, &tid, snapshot, lock_slot, cid,
                                         LockTupleNoKeyExclusive, LockWaitBlock,
                                         TUPLE_LOCK_FLAG_LOCK_UPDATE_IN_PROGRESS |
                                         TUPLE_LOCK_FLAG_FIND_LAST_VERSION,
                                         &tmfd);
                if (tmres == TM_Ok)
                {
                    slot_getallattrs(lock_slot);
                    qctx->exists = true;
                    qctx->locked = true;
                    qctx->tid = tid;
                    qctx->queue_id = DatumGetInt64(lock_slot->tts_values[ATT_Q_QUEUE_ID - 1]);
                    qctx->max_messages = DatumGetInt64(lock_slot->tts_values[ATT_Q_MAX_MESSAGES - 1]);
                    qctx->max_bytes = DatumGetInt64(lock_slot->tts_values[ATT_Q_MAX_BYTES - 1]);
                    qctx->max_message_bytes = DatumGetInt32(lock_slot->tts_values[ATT_Q_MAX_MESSAGE_BYTES - 1]);
                    qctx->max_attempts = DatumGetInt32(lock_slot->tts_values[ATT_Q_MAX_ATTEMPTS - 1]);
                    qctx->message_count = DatumGetInt64(lock_slot->tts_values[ATT_Q_MESSAGE_COUNT - 1]);
                    qctx->total_bytes = DatumGetInt64(lock_slot->tts_values[ATT_Q_TOTAL_BYTES - 1]);
                    qctx->locked_tuple = ExecCopySlotHeapTuple(lock_slot);
                }
            }
            else
            {
                slot_getallattrs(scan_slot);
                qctx->exists = true;
                qctx->tid = scan_slot->tts_tid;
                qctx->queue_id = DatumGetInt64(scan_slot->tts_values[ATT_Q_QUEUE_ID - 1]);
                qctx->max_messages = DatumGetInt64(scan_slot->tts_values[ATT_Q_MAX_MESSAGES - 1]);
                qctx->max_bytes = DatumGetInt64(scan_slot->tts_values[ATT_Q_MAX_BYTES - 1]);
                qctx->max_message_bytes = DatumGetInt32(scan_slot->tts_values[ATT_Q_MAX_MESSAGE_BYTES - 1]);
                qctx->max_attempts = DatumGetInt32(scan_slot->tts_values[ATT_Q_MAX_ATTEMPTS - 1]);
                qctx->message_count = DatumGetInt64(scan_slot->tts_values[ATT_Q_MESSAGE_COUNT - 1]);
                qctx->total_bytes = DatumGetInt64(scan_slot->tts_values[ATT_Q_TOTAL_BYTES - 1]);
            }
        }

        pfree(name_text);
    }

    index_endscan(scan);
    if (lock_slot)
        ExecDropSingleTupleTableSlot(lock_slot);
    ExecDropSingleTupleTableSlot(scan_slot);
}

/* Lock multiple queue rows in strictly ascending queue_id order, reusing one scan. */
static void
lock_queues_ordered(Relation queues_rel, Relation queues_pkey,
                    Snapshot snapshot, CommandId cid,
                    BatchQueueCtx *queues, const int *lock_order, int n_lock)
{
    IndexScanDesc scan;
    TupleTableSlot *scan_slot;
    TupleTableSlot *lock_slot;
    int a;

    if (n_lock <= 0)
        return;

    scan_slot = table_slot_create(queues_rel, NULL);
    lock_slot = table_slot_create(queues_rel, NULL);
    scan = ECHOO_INDEX_BEGINSCAN(queues_rel, queues_pkey, snapshot, 1);

    for (a = 0; a < n_lock; ++a)
    {
        BatchQueueCtx *qctx = &queues[lock_order[a]];
        ScanKeyData skey;

        ScanKeyInit(&skey, 1, BTEqualStrategyNumber, F_INT8EQ, Int64GetDatum(qctx->queue_id));
        index_rescan(scan, &skey, 1, NULL, 0);

        if (index_getnext_slot(scan, ForwardScanDirection, scan_slot))
        {
            ItemPointerData tid = scan_slot->tts_tid;
            TM_FailureData tmfd;
            TM_Result tmres;

            tmres = table_tuple_lock(queues_rel, &tid, snapshot, lock_slot, cid,
                                     LockTupleNoKeyExclusive, LockWaitBlock,
                                     TUPLE_LOCK_FLAG_LOCK_UPDATE_IN_PROGRESS |
                                     TUPLE_LOCK_FLAG_FIND_LAST_VERSION,
                                     &tmfd);
            if (tmres == TM_Ok)
            {
                slot_getallattrs(lock_slot);
                qctx->locked = true;
                qctx->tid = tid;
                qctx->max_messages = DatumGetInt64(lock_slot->tts_values[ATT_Q_MAX_MESSAGES - 1]);
                qctx->max_bytes = DatumGetInt64(lock_slot->tts_values[ATT_Q_MAX_BYTES - 1]);
                qctx->max_message_bytes = DatumGetInt32(lock_slot->tts_values[ATT_Q_MAX_MESSAGE_BYTES - 1]);
                qctx->max_attempts = DatumGetInt32(lock_slot->tts_values[ATT_Q_MAX_ATTEMPTS - 1]);
                qctx->message_count = DatumGetInt64(lock_slot->tts_values[ATT_Q_MESSAGE_COUNT - 1]);
                qctx->total_bytes = DatumGetInt64(lock_slot->tts_values[ATT_Q_TOTAL_BYTES - 1]);
                qctx->locked_tuple = ExecCopySlotHeapTuple(lock_slot);
            }
            else
            {
                qctx->exists = false;
            }
        }
        else
        {
            qctx->exists = false;
        }
    }

    index_endscan(scan);
    ExecDropSingleTupleTableSlot(lock_slot);
    ExecDropSingleTupleTableSlot(scan_slot);
}

/* Batch resolve deduplicated role + queue_acl checks reusing a single scan. */
static void
resolve_acl_entries_batch(Relation acl_rel, Relation acl_pkey, Snapshot snapshot,
                          const BatchQueueCtx *queues, BatchAclEntry *acls, int acl_count)
{
    IndexScanDesc scan;
    TupleTableSlot *slot;
    int i;

    if (acl_count <= 0)
        return;

    slot = table_slot_create(acl_rel, NULL);
    scan = ECHOO_INDEX_BEGINSCAN(acl_rel, acl_pkey, snapshot, 2);

    for (i = 0; i < acl_count; ++i)
    {
        BatchAclEntry *acl = &acls[i];
        const BatchQueueCtx *qctx = &queues[acl->q_idx];
        HeapTuple roletup;
        Oid role_oid;
        ScanKeyData skeys[2];
        text *principal_text;

        acl->can_produce = false;
        acl->can_consume = false;
        if (!qctx->exists)
            continue;

        roletup = SearchSysCache1(AUTHNAME, CStringGetDatum(acl->identity));
        if (!HeapTupleIsValid(roletup))
            continue;
        role_oid = ((Form_pg_authid) GETSTRUCT(roletup))->oid;
        ReleaseSysCache(roletup);

        principal_text = cstring_to_text(acl->identity);
        ScanKeyInit(&skeys[0], 1, BTEqualStrategyNumber, F_INT8EQ, Int64GetDatum(qctx->queue_id));
        ScanKeyInit(&skeys[1], 2, BTEqualStrategyNumber, F_TEXTEQ, PointerGetDatum(principal_text));
        skeys[1].sk_collation = acl_pkey->rd_indcollation[1];
        index_rescan(scan, skeys, 2, NULL, 0);

        if (index_getnext_slot(scan, ForwardScanDirection, slot))
        {
            Oid acl_role;
            slot_getallattrs(slot);
            acl_role = DatumGetObjectId(slot->tts_values[ATT_ACL_PRINCIPAL_ROLE - 1]);
            if (acl_role == role_oid)
            {
                acl->can_produce = DatumGetBool(slot->tts_values[ATT_ACL_CAN_PRODUCE - 1]);
                acl->can_consume = DatumGetBool(slot->tts_values[ATT_ACL_CAN_CONSUME - 1]);
            }
        }

        pfree(principal_text);
    }

    index_endscan(scan);
    ExecDropSingleTupleTableSlot(slot);
}

/* Bounded sweep (<= 64 rows) moving expired exhausted inflight messages to dead. */
static bool
sweep_exhausted_for_queue(MsgIndexCtx *mctx,
                          TupleTableSlot *scan_slot,
                          TupleTableSlot *lock_slot,
                          TupleTableSlot **upd_slot_p,
                          Snapshot snapshot, CommandId cid,
                          int64 queue_id, TimestampTz now)
{
    ScanKeyData skeys[2];
    IndexScanDesc scan;
    int moved = 0;
    text *dead_txt = NULL;
    text *err_txt = NULL;

    ensure_msg_exhausted_opened(mctx);

    ScanKeyInit(&skeys[0], 1, BTEqualStrategyNumber, F_INT8EQ, Int64GetDatum(queue_id));
    ScanKeyInit(&skeys[1], 2, BTLessEqualStrategyNumber, F_TIMESTAMPTZ_LE, TimestampTzGetDatum(now));

    scan = ECHOO_INDEX_BEGINSCAN(mctx->msg_rel, mctx->exhausted_rel, snapshot, 2);
    index_rescan(scan, skeys, 2, NULL, 0);

    while (moved < ECHOO_MAX_EXHAUSTED_SWEEP &&
           index_getnext_slot(scan, ForwardScanDirection, scan_slot))
    {
        ItemPointerData tid = scan_slot->tts_tid;
        TM_FailureData tmfd;
        TM_Result tmres;

        tmres = table_tuple_lock(mctx->msg_rel, &tid, snapshot, lock_slot, cid,
                                 LockTupleExclusive, LockWaitSkip,
                                 TUPLE_LOCK_FLAG_LOCK_UPDATE_IN_PROGRESS |
                                 TUPLE_LOCK_FLAG_FIND_LAST_VERSION,
                                 &tmfd);
        if (tmres != TM_Ok)
            continue;

        slot_getallattrs(lock_slot);
        if (DatumGetInt64(lock_slot->tts_values[ATT_MSG_QUEUE_ID - 1]) != queue_id ||
            !datum_text_equals(lock_slot->tts_values[ATT_MSG_STATE - 1], "inflight", 8) ||
            !DatumGetBool(lock_slot->tts_values[ATT_MSG_EXHAUSTED - 1]) ||
            DatumGetTimestampTz(lock_slot->tts_values[ATT_MSG_AVAILABLE_AT - 1]) > now)
            continue;

        {
            Datum values[NATTS_MESSAGES];
            bool nulls[NATTS_MESSAGES];
            HeapTuple new_tup;
            int64 msg_id = DatumGetInt64(lock_slot->tts_values[ATT_MSG_ID - 1]);
            TimestampTz avail_at = DatumGetTimestampTz(lock_slot->tts_values[ATT_MSG_AVAILABLE_AT - 1]);

            if (!*upd_slot_p)
                *upd_slot_p = MakeSingleTupleTableSlot(RelationGetDescr(mctx->msg_rel), &TTSOpsHeapTuple);
            if (!dead_txt)
                dead_txt = cstring_to_text_with_len("dead", 4);
            if (!err_txt)
                err_txt = cstring_to_text("maximum delivery attempts exceeded");

            memcpy(values, lock_slot->tts_values, sizeof(values));
            memcpy(nulls, lock_slot->tts_isnull, sizeof(nulls));
            values[ATT_MSG_STATE - 1] = PointerGetDatum(dead_txt);
            nulls[ATT_MSG_STATE - 1] = false;
            values[ATT_MSG_OWNER - 1] = (Datum) 0;
            nulls[ATT_MSG_OWNER - 1] = true;
            values[ATT_MSG_LEASE_UNTIL - 1] = (Datum) 0;
            nulls[ATT_MSG_LEASE_UNTIL - 1] = true;
            values[ATT_MSG_LAST_ERROR - 1] = PointerGetDatum(err_txt);
            nulls[ATT_MSG_LAST_ERROR - 1] = false;

            new_tup = heap_form_tuple(RelationGetDescr(mctx->msg_rel), values, nulls);
            ExecStoreHeapTuple(new_tup, *upd_slot_p, true);
            update_msg_tuple_and_indexes(mctx, &tid, *upd_slot_p,
                                         msg_id, queue_id, avail_at,
                                         MSG_STATE_DEAD, true,
                                         cid, snapshot);
            ExecClearTuple(*upd_slot_p);
            moved++;
        }
    }

    if (dead_txt)
        pfree(dead_txt);
    if (err_txt)
        pfree(err_txt);
    index_endscan(scan);
    return moved > 0;
}

/* Flush accumulated heap_multi_insert slots and update indexes (direct PG 18 fast path,
 * grouped by index for optimal nbtree rightmost-page & CPU cache locality). */
static void
flush_multi_insert(MsgIndexCtx *mctx,
                   TupleTableSlot **slots, const MsgInsertMeta *metas, int n_slots,
                   CommandId cid, BulkInsertState bistate)
{
    int k;
    if (n_slots <= 0)
        return;

    table_multi_insert(mctx->msg_rel, slots, n_slots, cid, 0, bistate);

    if (mctx->fast_mode)
    {
        bool pkey_null = false;
        bool vis_nulls[3] = {false, false, false};

        if (!mctx->pkey_ii)
            mctx->pkey_ii = BuildDummyIndexInfo(mctx->pkey_rel);
        ensure_msg_visible_opened(mctx);

        /* Pass 1: all monotonic IDs into messages_pkey (hits rightmost leaf cache). */
        for (k = 0; k < n_slots; ++k)
        {
            Datum pkey_val = Int64GetDatum(metas[k].id);
            index_insert(mctx->pkey_rel, &pkey_val, &pkey_null, &slots[k]->tts_tid,
                         mctx->msg_rel, UNIQUE_CHECK_YES, false, mctx->pkey_ii);
        }

        /* Pass 2: all visible/exhausted entries grouped together + clear slots. */
        for (k = 0; k < n_slots; ++k)
        {
            Datum idx_vals[3];
            idx_vals[0] = Int64GetDatum(metas[k].queue_id);
            idx_vals[1] = TimestampTzGetDatum(metas[k].available_at);
            idx_vals[2] = Int64GetDatum(metas[k].id);

            if (!metas[k].exhausted)
            {
                index_insert(mctx->visible_rel, idx_vals, vis_nulls, &slots[k]->tts_tid,
                             mctx->msg_rel, UNIQUE_CHECK_NO, false, mctx->visible_ii);
            }
            else if (metas[k].state == MSG_STATE_INFLIGHT)
            {
                ensure_msg_exhausted_opened(mctx);
                index_insert(mctx->exhausted_rel, idx_vals, vis_nulls, &slots[k]->tts_tid,
                             mctx->msg_rel, UNIQUE_CHECK_NO, false, mctx->exhausted_ii);
            }
            ExecClearTuple(slots[k]);
        }
    }
    else
    {
        for (k = 0; k < n_slots; ++k)
        {
            ECHOO_INSERT_INDEX_TUPLES(mctx->fallback_rri, slots[k], *mctx->estate_p, false);
            ResetPerTupleExprContext(*mctx->estate_p);
            ExecClearTuple(slots[k]);
        }
    }
}

/* ---------------- Main Batch Execution Entrypoint ---------------- */

bool
echoo_db_execute_batch(EchooBatch *batch)
{
    MemoryContext caller_ctx = CurrentMemoryContext;
    volatile bool committed = false;

    batch->claimed_count = 0;
    batch->arena_used = 0;
    batch->tx_aborted = false;
    batch->sqlstate = 0;

    if (batch->publish_count == 0 && batch->settle_count == 0 && batch->claim_req_count == 0)
        return true;

    if (!session_initialized)
        echoo_storage_init_session();

    PG_TRY();
    {
        Snapshot snapshot;
        CommandId cid;
        TimestampTz now;
        bool need_quota_locks = false;
        bool may_write_msg_idx = false;
        bool need_cci_for_claim = false;

        Relation limits_rel = NULL, limits_pkey = NULL;
        Relation queues_rel = NULL, queues_pkey = NULL, queues_name_key = NULL;
        Relation acl_rel = NULL, acl_pkey = NULL;

        MsgIndexCtx mctx;
        EState *estate = NULL;
        ResultRelInfo *queues_rri = NULL;
        ResultRelInfo *limits_rri = NULL;

        TupleTableSlot *msg_scan_slot = NULL;
        TupleTableSlot *msg_lock_slot = NULL;
        TupleTableSlot *msg_upd_slot = NULL;

        BatchLimitsCtx lctx;
        BatchQueueCtx *queues = NULL;
        int queue_count = 0, queue_cap = 0;
        BatchAclEntry *acls = NULL;
        int acl_count = 0, acl_cap = 0;

        int *pub_q_idx = NULL;
        int *pub_acl_idx = NULL;
        int *settle_q_idx = NULL;
        int *settle_acl_idx = NULL;
        BatchClaimState *claim_states = NULL;

        bool has_global_bytes_limit = (batch->global_bytes_budget > 0);
        size_t global_bytes_left = batch->global_bytes_budget;

        int i, q;
        /* Fixed for the whole transaction; local copies also let static
         * analysis correlate the per-item arrays with their counts. */
        const int n_publish = batch->publish_count;
        const int n_settle = batch->settle_count;
        const int n_claim = batch->claim_req_count;

        memset(&lctx, 0, sizeof(lctx));
        memset(&mctx, 0, sizeof(mctx));
        mctx.estate_p = &estate;

        SetCurrentStatementStartTimestamp();
        StartTransactionCommand();

        if (!enableFsync || !fullPageWrites)
            elog(ERROR, "echoo_pgmq requires fsync and full_page_writes enabled");
        ensure_worker_gucs();

        PushActiveSnapshot(GetTransactionSnapshot());
        enable_timeout_after(STATEMENT_TIMEOUT, echoo_statement_timeout_ms);

        resolve_oid_cache();

        snapshot = GetActiveSnapshot();
        cid = GetCurrentCommandId(true);
        now = GetCurrentTimestamp();

        /* Determine whether any operation modifies retained capacity or message indexes. */
        if (n_publish > 0)
        {
            need_quota_locks = true;
            may_write_msg_idx = true;
        }
        if (n_claim > 0)
            may_write_msg_idx = true;
        for (i = 0; i < n_settle; ++i)
        {
            if (batch->settles[i].outcome == ECHOO_OUTCOME_ACCEPTED)
                need_quota_locks = true;
            else
                may_write_msg_idx = true;
            if (need_quota_locks && may_write_msg_idx)
                break;
        }

        /* Collect unique queues and (queue, identity) ACL pairs across batch. */
        if (n_settle > 0)
        {
            settle_q_idx = palloc((size_t) n_settle * sizeof(int));
            settle_acl_idx = palloc((size_t) n_settle * sizeof(int));
            for (i = 0; i < n_settle; ++i)
            {
                bool q_lock = (batch->settles[i].outcome == ECHOO_OUTCOME_ACCEPTED);
                int qi = find_or_add_queue(&queues, &queue_count, &queue_cap,
                                           batch->settles[i].queue, q_lock);
                settle_q_idx[i] = qi;
                settle_acl_idx[i] = find_or_add_acl(&acls, &acl_count, &acl_cap,
                                                    qi, batch->settles[i].identity);
            }
        }

        if (n_claim > 0)
        {
            claim_states = palloc0((size_t) n_claim * sizeof(*claim_states));
            for (i = 0; i < n_claim; ++i)
            {
                EchooBatchClaimReq *req = &batch->claims[i];
                int qi = find_or_add_queue(&queues, &queue_count, &queue_cap,
                                           req->queue, false);
                claim_states[i].q_idx = qi;
                claim_states[i].acl_idx = find_or_add_acl(&acls, &acl_count, &acl_cap,
                                                          qi, req->identity);
                claim_states[i].effective_inflight = req->link_inflight;
                claim_states[i].has_bytes_limit = (req->max_bytes_budget > 0);
                claim_states[i].bytes_left = req->max_bytes_budget;
                queues[qi].claim_count++;
            }
        }

        if (n_publish > 0)
        {
            pub_q_idx = palloc((size_t) n_publish * sizeof(int));
            pub_acl_idx = palloc((size_t) n_publish * sizeof(int));
            for (i = 0; i < n_publish; ++i)
            {
                int qi = find_or_add_queue(&queues, &queue_count, &queue_cap,
                                           batch->publishes[i].queue, true);
                pub_q_idx[i] = qi;
                pub_acl_idx[i] = find_or_add_acl(&acls, &acl_count, &acl_cap,
                                                 qi, batch->publishes[i].identity);
            }
        }

        /* Attach claim request indices per queue for O(1) dispatch/fusion. */
        if (n_claim > 0)
        {
            int *filled = palloc0((size_t) queue_count * sizeof(int));
            for (q = 0; q < queue_count; ++q)
            {
                if (queues[q].claim_count > 0)
                    queues[q].claim_indices = palloc((size_t) queues[q].claim_count * sizeof(int));
            }
            for (i = 0; i < n_claim; ++i)
            {
                int qi = claim_states[i].q_idx;
                queues[qi].claim_indices[filled[qi]++] = i;
            }
            pfree(filled);
        }

        /* Open relations with proper lock levels upfront (no lock upgrades). */
        if (need_quota_locks)
        {
            limits_rel = table_open(oid_cache.limits_rel, RowExclusiveLock);
            limits_pkey = index_open(oid_cache.limits_pkey, AccessShareLock);
            queues_rel = table_open(oid_cache.queues_rel, RowExclusiveLock);
        }
        else
        {
            queues_rel = table_open(oid_cache.queues_rel, AccessShareLock);
        }
        queues_name_key = index_open(oid_cache.queues_name_key, AccessShareLock);
        if (need_quota_locks && queue_count > 1)
            queues_pkey = index_open(oid_cache.queues_pkey, AccessShareLock);
        acl_rel = table_open(oid_cache.acl_rel, AccessShareLock);
        acl_pkey = index_open(oid_cache.acl_pkey, AccessShareLock);

        /* Always open messages with RowExclusiveLock so LOCK TABLE messages IN
         * SHARE MODE blocks publish/claim/settle identically to SQL. */
        mctx.msg_rel = table_open(oid_cache.messages_rel, RowExclusiveLock);
        mctx.idx_lock = may_write_msg_idx ? RowExclusiveLock : AccessShareLock;
        mctx.pkey_rel = index_open(oid_cache.messages_pkey, mctx.idx_lock);
        if (n_claim > 0 || n_publish > 0)
            mctx.visible_rel = index_open(oid_cache.messages_visible_idx, mctx.idx_lock);

        /* Enable direct PG 18 index_insert fast path when messages has standard indexes. */
        mctx.fast_mode = messages_has_standard_indexes_only(mctx.msg_rel) &&
                         mctx.pkey_rel->rd_index->indisready &&
                         (!mctx.visible_rel || mctx.visible_rel->rd_index->indisready);
        if (!mctx.fast_mode && may_write_msg_idx)
        {
            estate = CreateExecutorState();
            mctx.fallback_rri = palloc0(sizeof(ResultRelInfo));
            InitResultRelInfo(mctx.fallback_rri, mctx.msg_rel, 1, NULL, 0);
            ExecOpenIndices(mctx.fallback_rri, false);
        }

        /* Step (a): Strictly lock limits -> queues (sorted by queue_id asc). */
        if (need_quota_locks)
            lock_limits_row(limits_rel, limits_pkey, snapshot, cid, &lctx);

        {
            bool lock_single_inline = (need_quota_locks && queue_count == 1);
            lookup_queues_batch(queues_rel, queues_name_key, snapshot, cid,
                                queues, queue_count, lock_single_inline);

            if (need_quota_locks && queue_count > 1)
            {
                int *lock_order = palloc((size_t) queue_count * sizeof(int));
                int n_lock = 0;
                int a, b;

                for (q = 0; q < queue_count; ++q)
                {
                    if (queues[q].exists && queues[q].need_quota_lock)
                        lock_order[n_lock++] = q;
                }
                /* Insertion sort by queue_id ascending. */
                for (a = 1; a < n_lock; ++a)
                {
                    int key = lock_order[a];
                    int64 key_id = queues[key].queue_id;
                    b = a - 1;
                    while (b >= 0 && queues[lock_order[b]].queue_id > key_id)
                    {
                        lock_order[b + 1] = lock_order[b];
                        b--;
                    }
                    lock_order[b + 1] = key;
                }
                lock_queues_ordered(queues_rel, queues_pkey, snapshot, cid,
                                    queues, lock_order, n_lock);
                pfree(lock_order);
            }
        }

        /* Step (b): Deduplicated role + queue_acl checks (reusing one scan). */
        resolve_acl_entries_batch(acl_rel, acl_pkey, snapshot, queues, acls, acl_count);

        /* ---------------- Stage 1: Batch Settle (PG 18 nbtree SK_SEARCHARRAY) ---------------- */
        if (n_settle > 0)
        {
            SettleCand stack_cands[ECHOO_STACK_SETTLE_MAX];
            Datum stack_ids[ECHOO_STACK_SETTLE_MAX];
            SettleCand *cands = stack_cands;
            Datum *unique_ids = stack_ids;
            int n_cand = 0;
            bool sorted = true;
            int64 prev_id = PG_INT64_MIN;

            if (n_settle > ECHOO_STACK_SETTLE_MAX)
            {
                cands = palloc((size_t) n_settle * sizeof(*cands));
                unique_ids = palloc((size_t) n_settle * sizeof(*unique_ids));
            }

            for (i = 0; i < n_settle; ++i)
            {
                EchooBatchSettle *s = &batch->settles[i];
                BatchQueueCtx *qctx = &queues[settle_q_idx[i]];
                const BatchAclEntry *acl = &acls[settle_acl_idx[i]];

                s->applied = false;
                if (!qctx->exists || !acl->can_consume)
                    continue;
                if (s->outcome == ECHOO_OUTCOME_ACCEPTED && (!lctx.loaded || !qctx->locked))
                    continue;

                if (n_cand > 0 && s->id < prev_id)
                    sorted = false;
                prev_id = s->id;
                cands[n_cand].id = s->id;
                cands[n_cand].settle_idx = i;
                n_cand++;
            }

            if (n_cand > 0)
            {
                int n_unique = 0;
                ArrayType *id_arr = NULL;
                ScanKeyData skey;
                IndexScanDesc scan;
                TimestampTz settle_now = GetCurrentTimestamp();
                int cand_cursor = 0;

                text *dead_txt = NULL;
                text *ready_txt = NULL;
                text *rej_err_txt = NULL;
                text *exh_err_txt = NULL;
                text *mod_err_txt = NULL;

                if (!sorted && n_cand > 1)
                    qsort(cands, (size_t) n_cand, sizeof(*cands), cmp_settle_cand);

                for (i = 0; i < n_cand; ++i)
                {
                    if (n_unique == 0 || cands[i].id != DatumGetInt64(unique_ids[n_unique - 1]))
                        unique_ids[n_unique++] = Int64GetDatum(cands[i].id);
                }

                msg_scan_slot = table_slot_create(mctx.msg_rel, NULL);
                msg_lock_slot = table_slot_create(mctx.msg_rel, NULL);

                if (n_unique == 1)
                {
                    ScanKeyInit(&skey, 1, BTEqualStrategyNumber, F_INT8EQ, unique_ids[0]);
                }
                else
                {
                    id_arr = construct_array_builtin(unique_ids, n_unique, INT8OID);
                    ScanKeyEntryInitialize(&skey,
                                           SK_SEARCHARRAY,
                                           1,
                                           BTEqualStrategyNumber,
                                           INT8OID,
                                           InvalidOid,
                                           F_INT8EQ,
                                           PointerGetDatum(id_arr));
                }

                /* Single PG 18 nbtree scan across all settled message IDs:
                 * adjacent IDs traverse leaf pages horizontally with a single pin. */
                scan = ECHOO_INDEX_BEGINSCAN(mctx.msg_rel, mctx.pkey_rel, snapshot, 1);
                index_rescan(scan, &skey, 1, NULL, 0);

                while (index_getnext_slot(scan, ForwardScanDirection, msg_scan_slot))
                {
                    ItemPointerData tid = msg_scan_slot->tts_tid;
                    TM_FailureData tmfd;
                    TM_Result tmres;
                    bool isnull;
                    int64 row_id;
                    int lo, hi, ci;

                    row_id = DatumGetInt64(slot_getattr(msg_scan_slot, ATT_MSG_ID, &isnull));
                    if (isnull)
                        continue;

                    /* Fast O(1) cursor advance for monotonic SAOP scan, binary search fallback. */
                    while (cand_cursor < n_cand && cands[cand_cursor].id < row_id)
                        cand_cursor++;
                    if (cand_cursor < n_cand && cands[cand_cursor].id == row_id)
                    {
                        lo = cand_cursor;
                    }
                    else
                    {
                        int left = 0, right = n_cand;
                        while (left < right)
                        {
                            int mid = left + (right - left) / 2;
                            if (cands[mid].id < row_id)
                                left = mid + 1;
                            else
                                right = mid;
                        }
                        if (left >= n_cand || cands[left].id != row_id)
                            continue;
                        lo = left;
                    }
                    hi = lo;
                    while (hi < n_cand && cands[hi].id == row_id)
                        hi++;
                    if (lo == cand_cursor)
                        cand_cursor = hi;

                    tmres = table_tuple_lock(mctx.msg_rel, &tid, snapshot, msg_lock_slot, cid,
                                             LockTupleExclusive, LockWaitBlock,
                                             TUPLE_LOCK_FLAG_LOCK_UPDATE_IN_PROGRESS |
                                             TUPLE_LOCK_FLAG_FIND_LAST_VERSION,
                                             &tmfd);
                    if (tmres != TM_Ok)
                        continue;

                    slot_getallattrs(msg_lock_slot);
                    if (msg_lock_slot->tts_isnull[ATT_MSG_OWNER - 1] ||
                        msg_lock_slot->tts_isnull[ATT_MSG_LEASE_UNTIL - 1] ||
                        !datum_text_equals(msg_lock_slot->tts_values[ATT_MSG_STATE - 1], "inflight", 8))
                        continue;

                    {
                        int64 row_qid = DatumGetInt64(msg_lock_slot->tts_values[ATT_MSG_QUEUE_ID - 1]);
                        int64 row_gen = DatumGetInt64(msg_lock_slot->tts_values[ATT_MSG_GENERATION - 1]);
                        pg_uuid_t *row_owner = DatumGetUUIDP(msg_lock_slot->tts_values[ATT_MSG_OWNER - 1]);
                        TimestampTz lease_until = DatumGetTimestampTz(msg_lock_slot->tts_values[ATT_MSG_LEASE_UNTIL - 1]);
                        bool row_exhausted;

                        if (lease_until <= settle_now)
                            continue;

                        row_exhausted = DatumGetBool(msg_lock_slot->tts_values[ATT_MSG_EXHAUSTED - 1]);

                        for (ci = lo; ci < hi; ++ci)
                        {
                            int si = cands[ci].settle_idx;
                            EchooBatchSettle *s = &batch->settles[si];
                            BatchQueueCtx *qctx = &queues[settle_q_idx[si]];

                            if (row_qid != qctx->queue_id ||
                                row_gen != s->generation ||
                                memcmp(row_owner->data, s->owner.data, UUID_LEN) != 0)
                                continue;

                            if (s->outcome == ECHOO_OUTCOME_ACCEPTED)
                            {
                                Datum body_datum = msg_lock_slot->tts_values[ATT_MSG_BODY - 1];
                                int64 body_len = (int64) (toast_raw_datum_size(body_datum) - VARHDRSZ);

                                tmres = ECHOO_TUPLE_DELETE(mctx.msg_rel, &tid, cid, snapshot, &tmfd);
                                if (tmres != TM_Ok)
                                    elog(ERROR, "echoo_pgmq: locked tuple delete failed (tmres=%d)", (int) tmres);

                                qctx->delta_count -= 1;
                                qctx->delta_bytes -= body_len;
                                lctx.delta_count -= 1;
                                lctx.delta_bytes -= body_len;
                            }
                            else if (s->outcome == ECHOO_OUTCOME_REJECTED || row_exhausted)
                            {
                                Datum values[NATTS_MESSAGES];
                                bool nulls[NATTS_MESSAGES];
                                HeapTuple new_tup;
                                TimestampTz avail_at = DatumGetTimestampTz(msg_lock_slot->tts_values[ATT_MSG_AVAILABLE_AT - 1]);
                                text *err_txt;

                                if (!msg_upd_slot)
                                    msg_upd_slot = MakeSingleTupleTableSlot(RelationGetDescr(mctx.msg_rel),
                                                                            &TTSOpsHeapTuple);
                                if (!dead_txt)
                                    dead_txt = cstring_to_text_with_len("dead", 4);
                                if (s->outcome == ECHOO_OUTCOME_REJECTED)
                                {
                                    if (!rej_err_txt)
                                        rej_err_txt = cstring_to_text("consumer rejected");
                                    err_txt = rej_err_txt;
                                }
                                else
                                {
                                    if (!exh_err_txt)
                                        exh_err_txt = cstring_to_text("maximum delivery attempts exceeded");
                                    err_txt = exh_err_txt;
                                }

                                memcpy(values, msg_lock_slot->tts_values, sizeof(values));
                                memcpy(nulls, msg_lock_slot->tts_isnull, sizeof(nulls));
                                values[ATT_MSG_STATE - 1] = PointerGetDatum(dead_txt);
                                nulls[ATT_MSG_STATE - 1] = false;
                                values[ATT_MSG_OWNER - 1] = (Datum) 0;
                                nulls[ATT_MSG_OWNER - 1] = true;
                                values[ATT_MSG_LEASE_UNTIL - 1] = (Datum) 0;
                                nulls[ATT_MSG_LEASE_UNTIL - 1] = true;
                                values[ATT_MSG_LAST_ERROR - 1] = PointerGetDatum(err_txt);
                                nulls[ATT_MSG_LAST_ERROR - 1] = false;

                                new_tup = heap_form_tuple(RelationGetDescr(mctx.msg_rel), values, nulls);
                                ExecStoreHeapTuple(new_tup, msg_upd_slot, true);
                                update_msg_tuple_and_indexes(&mctx, &tid, msg_upd_slot,
                                                             row_id, row_qid, avail_at,
                                                             MSG_STATE_DEAD, row_exhausted,
                                                             cid, snapshot);
                                ExecClearTuple(msg_upd_slot);
                            }
                            else
                            {
                                /* RELEASED or MODIFIED with remaining attempts -> ready */
                                Datum values[NATTS_MESSAGES];
                                bool nulls[NATTS_MESSAGES];
                                HeapTuple new_tup;

                                if (!msg_upd_slot)
                                    msg_upd_slot = MakeSingleTupleTableSlot(RelationGetDescr(mctx.msg_rel),
                                                                            &TTSOpsHeapTuple);
                                if (!ready_txt)
                                    ready_txt = cstring_to_text_with_len("ready", 5);

                                memcpy(values, msg_lock_slot->tts_values, sizeof(values));
                                memcpy(nulls, msg_lock_slot->tts_isnull, sizeof(nulls));
                                values[ATT_MSG_STATE - 1] = PointerGetDatum(ready_txt);
                                nulls[ATT_MSG_STATE - 1] = false;
                                values[ATT_MSG_OWNER - 1] = (Datum) 0;
                                nulls[ATT_MSG_OWNER - 1] = true;
                                values[ATT_MSG_LEASE_UNTIL - 1] = (Datum) 0;
                                nulls[ATT_MSG_LEASE_UNTIL - 1] = true;
                                values[ATT_MSG_AVAILABLE_AT - 1] = TimestampTzGetDatum(settle_now);
                                nulls[ATT_MSG_AVAILABLE_AT - 1] = false;
                                if (s->outcome == ECHOO_OUTCOME_MODIFIED)
                                {
                                    if (!mod_err_txt)
                                        mod_err_txt = cstring_to_text("consumer modified");
                                    values[ATT_MSG_LAST_ERROR - 1] = PointerGetDatum(mod_err_txt);
                                    nulls[ATT_MSG_LAST_ERROR - 1] = false;
                                }
                                else
                                {
                                    values[ATT_MSG_LAST_ERROR - 1] = (Datum) 0;
                                    nulls[ATT_MSG_LAST_ERROR - 1] = true;
                                }

                                new_tup = heap_form_tuple(RelationGetDescr(mctx.msg_rel), values, nulls);
                                ExecStoreHeapTuple(new_tup, msg_upd_slot, true);
                                update_msg_tuple_and_indexes(&mctx, &tid, msg_upd_slot,
                                                             row_id, row_qid, settle_now,
                                                             MSG_STATE_READY, false,
                                                             cid, snapshot);
                                ExecClearTuple(msg_upd_slot);

                                /* Only requeuing to ready requires CCI when a consumer will
                                 * scan this queue in Stage 2; pure ACCEPTED deletes skip CCI. */
                                if (qctx->claim_count > 0)
                                    need_cci_for_claim = true;
                            }

                            s->applied = true;

                            /* Immediately release the consumer's inflight slot for Stage 2/3. */
                            if (claim_states)
                            {
                                if (s->claim_req_idx >= 0 && s->claim_req_idx < n_claim)
                                {
                                    if (claim_states[s->claim_req_idx].effective_inflight > 0)
                                        claim_states[s->claim_req_idx].effective_inflight--;
                                }
                                else
                                {
                                    int r;
                                    for (r = 0; r < n_claim; ++r)
                                    {
                                        if (memcmp(batch->claims[r].owner.data, s->owner.data, UUID_LEN) == 0)
                                        {
                                            if (claim_states[r].effective_inflight > 0)
                                                claim_states[r].effective_inflight--;
                                            break;
                                        }
                                    }
                                }
                            }

                            /* Tuple has been deleted or transitioned out of inflight; do not
                             * re-apply any duplicate settle entry targeting the same row. */
                            break;
                        }
                    }
                }

                index_endscan(scan);
                if (id_arr)
                    pfree(id_arr);
                if (dead_txt)
                    pfree(dead_txt);
                if (ready_txt)
                    pfree(ready_txt);
                if (rej_err_txt)
                    pfree(rej_err_txt);
                if (exh_err_txt)
                    pfree(exh_err_txt);
                if (mod_err_txt)
                    pfree(mod_err_txt);
            }

            if (cands != stack_cands)
            {
                pfree(cands);
                pfree(unique_ids);
            }

            /* Skip CommandCounterIncrement + snapshot refresh on pure ACCEPTED / REJECTED
             * paths; only run when Stage 1 moved a message back to ready for Stage 2 claim. */
            if (need_cci_for_claim)
            {
                CommandCounterIncrement();
                UpdateActiveSnapshotCommandId();
                snapshot = GetActiveSnapshot();
                cid = GetCurrentCommandId(true);
            }
        }

        /* Compute final per-claim-request capacities after Stage 1 freed slots. */
        if (n_claim > 0)
        {
            for (i = 0; i < n_claim; ++i)
            {
                EchooBatchClaimReq *req = &batch->claims[i];
                BatchClaimState *st = &claim_states[i];
                const BatchQueueCtx *qctx = &queues[st->q_idx];
                const BatchAclEntry *acl = &acls[st->acl_idx];
                int avail_inflight;
                int hard_cap;
                int safety_cap;
                int want;

                if (!qctx->exists || !acl->can_consume ||
                    req->visibility_seconds < 1 || req->visibility_seconds > 86400)
                {
                    req->auth_failed = true;
                    st->remaining_want = 0;
                    st->stopped = true;
                    continue;
                }

                avail_inflight = req->max_inflight - st->effective_inflight;
                hard_cap = (req->credit < avail_inflight) ? req->credit : avail_inflight;
                if (hard_cap < 0)
                    hard_cap = 0;

                /* Allow active consumers to drain standing backlog completely without
                 * artificial truncation below real credit/inflight capacity, while
                 * keeping a generous per-link safety cap against unbounded single-batch scans. */
                safety_cap = (req->max_count > ECHOO_LINK_CLAIM_SAFETY_CAP)
                                 ? req->max_count
                                 : ECHOO_LINK_CLAIM_SAFETY_CAP;
                want = (hard_cap < safety_cap) ? hard_cap : safety_cap;
                st->remaining_want = want;
            }
        }

        /* ---------------- Stage 2: Batch Claim (Backlog FIFO Priority) ---------------- */
        if (n_claim > 0)
        {
            bool do_exhausted_sweep = saw_exhausted_message ||
                                      (now - last_exhausted_sweep >= ECHOO_EXHAUSTED_SWEEP_US);
            bool any_exhausted_swept = false;
            IndexScanDesc vis_scan = NULL;
            text *inflight_txt = NULL;
            text *dead_txt = NULL;
            text *rej_err_txt = NULL;

            if (!msg_scan_slot)
                msg_scan_slot = table_slot_create(mctx.msg_rel, NULL);
            if (!msg_lock_slot)
                msg_lock_slot = table_slot_create(mctx.msg_rel, NULL);

            now = GetCurrentTimestamp();

            for (q = 0; q < queue_count; ++q)
            {
                BatchQueueCtx *qctx = &queues[q];
                int total_want = 0;
                int c;
                ScanKeyData skeys[2];
                int poison_inspected = 0;
                bool stopped_early = false;

                if (!qctx->exists || qctx->claim_count == 0)
                    continue;

                for (c = 0; c < qctx->claim_count; ++c)
                {
                    int ri = qctx->claim_indices[c];
                    if (!claim_states[ri].stopped)
                        total_want += claim_states[ri].remaining_want;
                }
                if (total_want <= 0)
                    continue;

                /* Zero-message fast path: when we hold the queue's quota lock and its
                 * retained message_count is strictly 0, no ready/inflight/exhausted rows
                 * can exist — skip both index scans and enable Stage 3 fusion directly. */
                if (qctx->locked && (qctx->message_count + qctx->delta_count) == 0)
                {
                    qctx->backlog_drained = true;
                    continue;
                }

                if (do_exhausted_sweep)
                {
                    if (sweep_exhausted_for_queue(&mctx, msg_scan_slot, msg_lock_slot,
                                                  &msg_upd_slot, snapshot, cid,
                                                  qctx->queue_id, now))
                        any_exhausted_swept = true;
                }

                if (!vis_scan)
                {
                    ensure_msg_visible_opened(&mctx);
                    vis_scan = ECHOO_INDEX_BEGINSCAN(mctx.msg_rel, mctx.visible_rel,
                                                     snapshot, 2);
                }

                ScanKeyInit(&skeys[0], 1, BTEqualStrategyNumber, F_INT8EQ,
                            Int64GetDatum(qctx->queue_id));
                ScanKeyInit(&skeys[1], 2, BTLessEqualStrategyNumber, F_TIMESTAMPTZ_LE,
                            TimestampTzGetDatum(now));
                index_rescan(vis_scan, skeys, 2, NULL, 0);

                while (total_want > 0 && poison_inspected < ECHOO_MAX_POISON_PER_Q)
                {
                    ItemPointerData tid;
                    TM_FailureData tmfd;
                    TM_Result tmres;
                    int64 msg_id, gen;
                    int32 attempts, attempt_limit;
                    Datum body_datum;
                    bytea *payload;
                    size_t body_size;
                    bool is_poison;

                    if (!index_getnext_slot(vis_scan, ForwardScanDirection, msg_scan_slot))
                        break;

                    tid = msg_scan_slot->tts_tid;
                    tmres = table_tuple_lock(mctx.msg_rel, &tid, snapshot, msg_lock_slot, cid,
                                             LockTupleExclusive, LockWaitSkip,
                                             TUPLE_LOCK_FLAG_LOCK_UPDATE_IN_PROGRESS |
                                             TUPLE_LOCK_FLAG_FIND_LAST_VERSION,
                                             &tmfd);
                    if (tmres != TM_Ok)
                        continue;

                    slot_getallattrs(msg_lock_slot);
                    if (DatumGetInt64(msg_lock_slot->tts_values[ATT_MSG_QUEUE_ID - 1]) != qctx->queue_id ||
                        DatumGetBool(msg_lock_slot->tts_values[ATT_MSG_EXHAUSTED - 1]) ||
                        DatumGetTimestampTz(msg_lock_slot->tts_values[ATT_MSG_AVAILABLE_AT - 1]) > now ||
                        !(datum_text_equals(msg_lock_slot->tts_values[ATT_MSG_STATE - 1], "ready", 5) ||
                          datum_text_equals(msg_lock_slot->tts_values[ATT_MSG_STATE - 1], "inflight", 8)))
                        continue;

                    msg_id = DatumGetInt64(msg_lock_slot->tts_values[ATT_MSG_ID - 1]);
                    gen = DatumGetInt64(msg_lock_slot->tts_values[ATT_MSG_GENERATION - 1]);
                    attempts = DatumGetInt32(msg_lock_slot->tts_values[ATT_MSG_ATTEMPTS - 1]);
                    attempt_limit = DatumGetInt32(msg_lock_slot->tts_values[ATT_MSG_ATTEMPT_LIMIT - 1]);
                    body_datum = msg_lock_slot->tts_values[ATT_MSG_BODY - 1];
                    payload = DatumGetByteaPP(body_datum);
                    body_size = VARSIZE_ANY_EXHDR(payload);

                    is_poison = (body_size == 0 ||
                                 body_size > (size_t) echoo_max_message_bytes ||
                                 !echoo_message_valid((const unsigned char *) VARDATA_ANY(payload),
                                                      body_size));

                    if (is_poison)
                    {
                        Datum values[NATTS_MESSAGES];
                        bool nulls[NATTS_MESSAGES];
                        HeapTuple new_tup;
                        int32 new_attempts = attempts + 1;
                        bool new_exhausted = (new_attempts >= attempt_limit);
                        TimestampTz avail_at = DatumGetTimestampTz(msg_lock_slot->tts_values[ATT_MSG_AVAILABLE_AT - 1]);

                        if ((Pointer) payload != DatumGetPointer(body_datum))
                            pfree(payload);

                        if (!msg_upd_slot)
                            msg_upd_slot = MakeSingleTupleTableSlot(RelationGetDescr(mctx.msg_rel),
                                                                    &TTSOpsHeapTuple);
                        if (!dead_txt)
                            dead_txt = cstring_to_text_with_len("dead", 4);
                        if (!rej_err_txt)
                            rej_err_txt = cstring_to_text("consumer rejected");

                        memcpy(values, msg_lock_slot->tts_values, sizeof(values));
                        memcpy(nulls, msg_lock_slot->tts_isnull, sizeof(nulls));
                        values[ATT_MSG_STATE - 1] = PointerGetDatum(dead_txt);
                        nulls[ATT_MSG_STATE - 1] = false;
                        values[ATT_MSG_OWNER - 1] = (Datum) 0;
                        nulls[ATT_MSG_OWNER - 1] = true;
                        values[ATT_MSG_LEASE_UNTIL - 1] = (Datum) 0;
                        nulls[ATT_MSG_LEASE_UNTIL - 1] = true;
                        values[ATT_MSG_GENERATION - 1] = Int64GetDatum(gen + 1);
                        nulls[ATT_MSG_GENERATION - 1] = false;
                        values[ATT_MSG_ATTEMPTS - 1] = Int32GetDatum(new_attempts);
                        nulls[ATT_MSG_ATTEMPTS - 1] = false;
                        values[ATT_MSG_EXHAUSTED - 1] = BoolGetDatum(new_exhausted);
                        nulls[ATT_MSG_EXHAUSTED - 1] = false;
                        values[ATT_MSG_LAST_ERROR - 1] = PointerGetDatum(rej_err_txt);
                        nulls[ATT_MSG_LAST_ERROR - 1] = false;

                        new_tup = heap_form_tuple(RelationGetDescr(mctx.msg_rel), values, nulls);
                        ExecStoreHeapTuple(new_tup, msg_upd_slot, true);
                        update_msg_tuple_and_indexes(&mctx, &tid, msg_upd_slot,
                                                     msg_id, qctx->queue_id, avail_at,
                                                     MSG_STATE_DEAD, new_exhausted,
                                                     cid, snapshot);
                        ExecClearTuple(msg_upd_slot);

                        poison_inspected++;
                        if (poison_inspected >= ECHOO_MAX_POISON_PER_Q)
                            stopped_early = true;
                        continue;
                    }

                    /* Pick an eligible consumer on this queue (round-robin). */
                    {
                        int chosen = -1;
                        int step;
                        for (step = 0; step < qctx->claim_count; ++step)
                        {
                            int slot_idx = (qctx->rr_cursor + step) % qctx->claim_count;
                            int ri = qctx->claim_indices[slot_idx];
                            BatchClaimState *st = &claim_states[ri];
                            EchooBatchClaimReq *req = &batch->claims[ri];

                            if (st->stopped || st->remaining_want <= 0)
                                continue;
                            if (req->claimed_count > 0)
                            {
                                if (has_global_bytes_limit && body_size > global_bytes_left)
                                    continue;
                                if (st->has_bytes_limit && body_size > st->bytes_left)
                                    continue;
                            }
                            chosen = ri;
                            qctx->rr_cursor = (slot_idx + 1) % qctx->claim_count;
                            break;
                        }

                        if (chosen < 0)
                        {
                            if ((Pointer) payload != DatumGetPointer(body_datum))
                                pfree(payload);
                            stopped_early = true;
                            break;
                        }

                        {
                            EchooBatchClaimReq *req = &batch->claims[chosen];
                            BatchClaimState *st = &claim_states[chosen];
                            bool size_exceeded = (req->remote_max_bytes > 0 &&
                                                  body_size > req->remote_max_bytes);
                            int64 new_gen = gen + 1;
                            int32 new_attempts = attempts + 1;
                            bool new_exhausted = (new_attempts >= attempt_limit);
                            TimestampTz lease_until = now + (int64) req->visibility_seconds * USECS_PER_SEC;
                            Datum values[NATTS_MESSAGES];
                            bool nulls[NATTS_MESSAGES];
                            HeapTuple new_tup;
                            unsigned char *arena_buf = NULL;
                            EchooBatchClaimedMsg out_msg;

                            if (!msg_upd_slot)
                                msg_upd_slot = MakeSingleTupleTableSlot(RelationGetDescr(mctx.msg_rel),
                                                                        &TTSOpsHeapTuple);
                            if (!inflight_txt)
                                inflight_txt = cstring_to_text_with_len("inflight", 8);

                            memcpy(values, msg_lock_slot->tts_values, sizeof(values));
                            memcpy(nulls, msg_lock_slot->tts_isnull, sizeof(nulls));
                            values[ATT_MSG_STATE - 1] = PointerGetDatum(inflight_txt);
                            nulls[ATT_MSG_STATE - 1] = false;
                            values[ATT_MSG_AVAILABLE_AT - 1] = TimestampTzGetDatum(lease_until);
                            nulls[ATT_MSG_AVAILABLE_AT - 1] = false;
                            values[ATT_MSG_LEASE_UNTIL - 1] = TimestampTzGetDatum(lease_until);
                            nulls[ATT_MSG_LEASE_UNTIL - 1] = false;
                            values[ATT_MSG_OWNER - 1] = UUIDPGetDatum(&req->owner);
                            nulls[ATT_MSG_OWNER - 1] = false;
                            values[ATT_MSG_GENERATION - 1] = Int64GetDatum(new_gen);
                            nulls[ATT_MSG_GENERATION - 1] = false;
                            values[ATT_MSG_ATTEMPTS - 1] = Int32GetDatum(new_attempts);
                            nulls[ATT_MSG_ATTEMPTS - 1] = false;
                            values[ATT_MSG_EXHAUSTED - 1] = BoolGetDatum(new_exhausted);
                            nulls[ATT_MSG_EXHAUSTED - 1] = false;

                            if (new_exhausted)
                                saw_exhausted_message = true;

                            new_tup = heap_form_tuple(RelationGetDescr(mctx.msg_rel), values, nulls);
                            ExecStoreHeapTuple(new_tup, msg_upd_slot, true);
                            update_msg_tuple_and_indexes(&mctx, &tid, msg_upd_slot,
                                                         msg_id, qctx->queue_id, lease_until,
                                                         MSG_STATE_INFLIGHT, new_exhausted,
                                                         cid, snapshot);
                            ExecClearTuple(msg_upd_slot);

                            if (!size_exceeded)
                            {
                                arena_buf = batch_arena_alloc(batch, body_size);
                                if (!arena_buf)
                                {
                                    if ((Pointer) payload != DatumGetPointer(body_datum))
                                        pfree(payload);
                                    elog(ERROR, "echoo_pgmq: batch arena allocation failed");
                                }
                                memcpy(arena_buf, VARDATA_ANY(payload), body_size);
                            }
                            if ((Pointer) payload != DatumGetPointer(body_datum))
                                pfree(payload);

                            out_msg.req_index = chosen;
                            out_msg.id = msg_id;
                            out_msg.generation = new_gen;
                            out_msg.body = arena_buf;
                            out_msg.size = body_size;
                            out_msg.publish_index = -1;
                            out_msg.size_exceeded = size_exceeded;

                            if (!batch_push_claimed(batch, &out_msg))
                                elog(ERROR, "echoo_pgmq: claimed array allocation failed");

                            req->claimed_count++;
                            st->effective_inflight++;
                            st->remaining_want--;
                            total_want--;
                            if (has_global_bytes_limit)
                                global_bytes_left = (body_size >= global_bytes_left) ? 0 : (global_bytes_left - body_size);
                            if (st->has_bytes_limit)
                                st->bytes_left = (body_size >= st->bytes_left) ? 0 : (st->bytes_left - body_size);
                            if (size_exceeded)
                            {
                                total_want -= st->remaining_want;
                                st->remaining_want = 0;
                                st->stopped = true;
                            }
                        }
                    }
                }

                /* If scan reached natural EOF (total_want still > 0 and no early stop),
                 * this queue has zero remaining visible backlog, enabling Stage 3 fusion. */
                if (!stopped_early && total_want > 0)
                    qctx->backlog_drained = true;
            }

            if (vis_scan)
                index_endscan(vis_scan);
            if (inflight_txt)
                pfree(inflight_txt);
            if (dead_txt)
                pfree(dead_txt);
            if (rej_err_txt)
                pfree(rej_err_txt);

            if (do_exhausted_sweep)
            {
                last_exhausted_sweep = now;
                if (!any_exhausted_swept)
                    saw_exhausted_message = false;
            }
        }

        if (msg_upd_slot)
            ExecDropSingleTupleTableSlot(msg_upd_slot);
        if (msg_lock_slot)
            ExecDropSingleTupleTableSlot(msg_lock_slot);
        if (msg_scan_slot)
            ExecDropSingleTupleTableSlot(msg_scan_slot);

        /* ---------------- Stage 3: Batch Publish + Publish-and-Claim Fusion ---------------- */
        if (n_publish > 0 && lctx.loaded)
        {
            BulkInsertState bistate = GetBulkInsertState();
            TupleTableSlot *insert_slots[ECHOO_MULTI_INSERT_CHUNK];
            MsgInsertMeta insert_metas[ECHOO_MULTI_INSERT_CHUNK];
            int n_slots = 0;
            int slots_alloc = (n_publish < ECHOO_MULTI_INSERT_CHUNK)
                                  ? n_publish
                                  : ECHOO_MULTI_INSERT_CHUNK;
            int s_idx;
            text *ready_txt = cstring_to_text_with_len("ready", 5);
            text *inflight_txt = cstring_to_text_with_len("inflight", 8);
            bytea *reusable_payload = NULL;
            size_t reusable_payload_cap = 0;
            TupleDesc msg_tupdesc = RelationGetDescr(mctx.msg_rel);

            for (s_idx = 0; s_idx < slots_alloc; ++s_idx)
                insert_slots[s_idx] = MakeSingleTupleTableSlot(msg_tupdesc, &TTSOpsHeapTuple);

            now = GetCurrentTimestamp();

            for (i = 0; i < n_publish; ++i)
            {
                EchooBatchPublish *p = &batch->publishes[i];
                BatchQueueCtx *qctx = &queues[pub_q_idx[i]];
                const BatchAclEntry *acl = &acls[pub_acl_idx[i]];
                int64 cur_lim_cnt, cur_lim_bytes, cur_q_cnt, cur_q_bytes;
                int64 msg_id;
                int fused_req = -1;
                Datum values[NATTS_MESSAGES];
                bool nulls[NATTS_MESSAGES];
                HeapTuple new_tup;
                TimestampTz row_avail_at;
                MsgIdxStateKind row_state;
                bool row_exhausted;

                p->accepted = false;
                p->id = 0;
                p->generation = 0;
                p->fused_claim_idx = -1;

                if (!qctx->exists || !qctx->locked || !acl->can_produce)
                    continue;
                if (p->size == 0 ||
                    p->size > (size_t) echoo_max_message_bytes ||
                    p->size > (size_t) lctx.max_message_bytes ||
                    p->size > (size_t) qctx->max_message_bytes)
                    continue;

                cur_lim_cnt = lctx.message_count + lctx.delta_count;
                cur_lim_bytes = lctx.total_bytes + lctx.delta_bytes;
                cur_q_cnt = qctx->message_count + qctx->delta_count;
                cur_q_bytes = qctx->total_bytes + qctx->delta_bytes;

                /* Subtraction prevents signed overflow, matching SQL _enqueue. */
                if (cur_lim_cnt >= lctx.max_messages ||
                    (int64) p->size > lctx.max_bytes - cur_lim_bytes ||
                    cur_q_cnt >= qctx->max_messages ||
                    (int64) p->size > qctx->max_bytes - cur_q_bytes)
                    continue;

                /* Attempt same-transaction Publish-and-Claim fusion when this queue
                 * has no remaining older backlog and an authorized consumer is ready. */
                if (qctx->backlog_drained && qctx->claim_count > 0 && claim_states != NULL)
                {
                    int step;
                    for (step = 0; step < qctx->claim_count; ++step)
                    {
                        int slot_idx = (qctx->rr_cursor + step) % qctx->claim_count;
                        int ri = qctx->claim_indices[slot_idx];
                        BatchClaimState *st = &claim_states[ri];
                        EchooBatchClaimReq *req = &batch->claims[ri];

                        if (st->stopped || st->remaining_want <= 0)
                            continue;
                        if (req->remote_max_bytes > 0 && p->size > req->remote_max_bytes)
                            continue;
                        if (has_global_bytes_limit && p->size > global_bytes_left)
                            continue;
                        if (st->has_bytes_limit && p->size > st->bytes_left)
                            continue;

                        fused_req = ri;
                        qctx->rr_cursor = (slot_idx + 1) % qctx->claim_count;
                        break;
                    }
                }

                msg_id = nextval_internal(oid_cache.messages_id_seq, false);

                if (VARHDRSZ + p->size > reusable_payload_cap)
                {
                    size_t new_cap = reusable_payload_cap ? reusable_payload_cap * 2 : 4096;
                    while (new_cap < VARHDRSZ + p->size)
                        new_cap *= 2;
                    reusable_payload = reusable_payload ? repalloc(reusable_payload, new_cap)
                                                        : palloc(new_cap);
                    reusable_payload_cap = new_cap;
                }
                SET_VARSIZE(reusable_payload, VARHDRSZ + p->size);
                memcpy(VARDATA(reusable_payload), p->body, p->size);

                memset(nulls, 0, sizeof(nulls));
                values[ATT_MSG_ID - 1] = Int64GetDatum(msg_id);
                values[ATT_MSG_QUEUE_ID - 1] = Int64GetDatum(qctx->queue_id);
                values[ATT_MSG_BODY - 1] = PointerGetDatum(reusable_payload);
                values[ATT_MSG_CREATED_AT - 1] = TimestampTzGetDatum(now);
                values[ATT_MSG_ATTEMPT_LIMIT - 1] = Int32GetDatum(qctx->max_attempts);
                values[ATT_MSG_LAST_ERROR - 1] = (Datum) 0;
                nulls[ATT_MSG_LAST_ERROR - 1] = true;

                if (fused_req >= 0)
                {
                    EchooBatchClaimReq *req = &batch->claims[fused_req];
                    BatchClaimState *st = &claim_states[fused_req];
                    TimestampTz lease_until = now + (int64) req->visibility_seconds * USECS_PER_SEC;
                    bool exhausted = (1 >= qctx->max_attempts);
                    EchooBatchClaimedMsg out_msg;

                    values[ATT_MSG_STATE - 1] = PointerGetDatum(inflight_txt);
                    values[ATT_MSG_AVAILABLE_AT - 1] = TimestampTzGetDatum(lease_until);
                    values[ATT_MSG_LEASE_UNTIL - 1] = TimestampTzGetDatum(lease_until);
                    values[ATT_MSG_OWNER - 1] = UUIDPGetDatum(&req->owner);
                    values[ATT_MSG_GENERATION - 1] = Int64GetDatum(1);
                    values[ATT_MSG_ATTEMPTS - 1] = Int32GetDatum(1);
                    values[ATT_MSG_EXHAUSTED - 1] = BoolGetDatum(exhausted);

                    row_avail_at = lease_until;
                    row_state = MSG_STATE_INFLIGHT;
                    row_exhausted = exhausted;

                    if (exhausted)
                        saw_exhausted_message = true;

                    p->accepted = true;
                    p->id = msg_id;
                    p->generation = 1;
                    p->fused_claim_idx = fused_req;

                    out_msg.req_index = fused_req;
                    out_msg.id = msg_id;
                    out_msg.generation = 1;
                    out_msg.body = p->body; /* zero-copy: points directly to publish buffer */
                    out_msg.size = p->size;
                    out_msg.publish_index = i;
                    out_msg.size_exceeded = false;

                    if (!batch_push_claimed(batch, &out_msg))
                        elog(ERROR, "echoo_pgmq: claimed array allocation failed");

                    req->claimed_count++;
                    req->fused_count++;
                    st->effective_inflight++;
                    st->remaining_want--;
                    if (has_global_bytes_limit)
                        global_bytes_left -= p->size;
                    if (st->has_bytes_limit)
                        st->bytes_left -= p->size;
                }
                else
                {
                    /* Storing a ready row creates backlog; preserve strict FIFO by
                     * disabling fusion for any subsequent publish on this queue. */
                    qctx->backlog_drained = false;

                    values[ATT_MSG_STATE - 1] = PointerGetDatum(ready_txt);
                    values[ATT_MSG_AVAILABLE_AT - 1] = TimestampTzGetDatum(now);
                    values[ATT_MSG_LEASE_UNTIL - 1] = (Datum) 0;
                    nulls[ATT_MSG_LEASE_UNTIL - 1] = true;
                    values[ATT_MSG_OWNER - 1] = (Datum) 0;
                    nulls[ATT_MSG_OWNER - 1] = true;
                    values[ATT_MSG_GENERATION - 1] = Int64GetDatum(0);
                    values[ATT_MSG_ATTEMPTS - 1] = Int32GetDatum(0);
                    values[ATT_MSG_EXHAUSTED - 1] = BoolGetDatum(false);

                    row_avail_at = now;
                    row_state = MSG_STATE_READY;
                    row_exhausted = false;

                    p->accepted = true;
                    p->id = msg_id;
                    p->generation = 0;
                    p->fused_claim_idx = -1;
                }

                lctx.delta_count += 1;
                lctx.delta_bytes += (int64) p->size;
                qctx->delta_count += 1;
                qctx->delta_bytes += (int64) p->size;

                new_tup = heap_form_tuple(msg_tupdesc, values, nulls);

                insert_metas[n_slots].id = msg_id;
                insert_metas[n_slots].queue_id = qctx->queue_id;
                insert_metas[n_slots].available_at = row_avail_at;
                insert_metas[n_slots].state = row_state;
                insert_metas[n_slots].exhausted = row_exhausted;
                ExecStoreHeapTuple(new_tup, insert_slots[n_slots++], true);

                if (n_slots == slots_alloc)
                {
                    flush_multi_insert(&mctx, insert_slots, insert_metas,
                                       n_slots, cid, bistate);
                    n_slots = 0;
                }
            }

            if (n_slots > 0)
            {
                flush_multi_insert(&mctx, insert_slots, insert_metas,
                                   n_slots, cid, bistate);
            }

            for (s_idx = 0; s_idx < slots_alloc; ++s_idx)
                ExecDropSingleTupleTableSlot(insert_slots[s_idx]);
            FreeBulkInsertState(bistate);
            if (reusable_payload)
                pfree(reusable_payload);
            pfree(ready_txt);
            pfree(inflight_txt);
        }

        /* Finalize hit_empty flags for consumer links after Stage 2 + Stage 3. */
        if (n_claim > 0)
        {
            for (i = 0; i < n_claim; ++i)
            {
                EchooBatchClaimReq *req = &batch->claims[i];
                BatchClaimState *st = &claim_states[i];
                const BatchQueueCtx *qctx = &queues[st->q_idx];

                if (!req->auth_failed && !st->stopped &&
                    qctx->backlog_drained && st->remaining_want > 0)
                {
                    req->hit_empty = true;
                }
            }
        }

        /* ---------------- Stage 4: Coalesced HOT Counter Updates ---------------- */
        if (need_quota_locks)
        {
            TupleTableSlot *q_slot = NULL;
            for (q = 0; q < queue_count; ++q)
            {
                BatchQueueCtx *qctx = &queues[q];
                if (qctx->locked && (qctx->delta_count != 0 || qctx->delta_bytes != 0))
                {
                    Datum repl_val[NATTS_QUEUES];
                    bool repl_isnull[NATTS_QUEUES];
                    bool do_replace[NATTS_QUEUES];
                    HeapTuple new_qtup;

                    if (!q_slot)
                        q_slot = MakeSingleTupleTableSlot(RelationGetDescr(queues_rel),
                                                          &TTSOpsHeapTuple);

                    memset(do_replace, 0, sizeof(do_replace));
                    memset(repl_isnull, 0, sizeof(repl_isnull));
                    repl_val[ATT_Q_MESSAGE_COUNT - 1] =
                        Int64GetDatum(qctx->message_count + qctx->delta_count);
                    do_replace[ATT_Q_MESSAGE_COUNT - 1] = true;
                    repl_val[ATT_Q_TOTAL_BYTES - 1] =
                        Int64GetDatum(qctx->total_bytes + qctx->delta_bytes);
                    do_replace[ATT_Q_TOTAL_BYTES - 1] = true;

                    new_qtup = heap_modify_tuple(qctx->locked_tuple,
                                                 RelationGetDescr(queues_rel),
                                                 repl_val, repl_isnull, do_replace);
                    ExecStoreHeapTuple(new_qtup, q_slot, true);
                    update_quota_tuple_lazy(queues_rel, &queues_rri, &estate, 2,
                                            &qctx->tid, q_slot, cid, snapshot);
                    ExecClearTuple(q_slot);
                }
            }
            if (q_slot)
                ExecDropSingleTupleTableSlot(q_slot);

            if (lctx.loaded && (lctx.delta_count != 0 || lctx.delta_bytes != 0))
            {
                TupleTableSlot *l_slot = MakeSingleTupleTableSlot(RelationGetDescr(limits_rel),
                                                                  &TTSOpsHeapTuple);
                Datum repl_val[NATTS_LIMITS];
                bool repl_isnull[NATTS_LIMITS];
                bool do_replace[NATTS_LIMITS];
                HeapTuple new_ltup;

                memset(do_replace, 0, sizeof(do_replace));
                memset(repl_isnull, 0, sizeof(repl_isnull));
                repl_val[ATT_LIM_MESSAGE_COUNT - 1] =
                    Int64GetDatum(lctx.message_count + lctx.delta_count);
                do_replace[ATT_LIM_MESSAGE_COUNT - 1] = true;
                repl_val[ATT_LIM_TOTAL_BYTES - 1] =
                    Int64GetDatum(lctx.total_bytes + lctx.delta_bytes);
                do_replace[ATT_LIM_TOTAL_BYTES - 1] = true;

                new_ltup = heap_modify_tuple(lctx.locked_tuple,
                                             RelationGetDescr(limits_rel),
                                             repl_val, repl_isnull, do_replace);
                ExecStoreHeapTuple(new_ltup, l_slot, true);
                update_quota_tuple_lazy(limits_rel, &limits_rri, &estate, 3,
                                        &lctx.tid, l_slot, cid, snapshot);
                ExecClearTuple(l_slot);
                ExecDropSingleTupleTableSlot(l_slot);
            }
        }

        /* ---------------- Stage 5: Fault Hook & Synchronous Commit ---------------- */
#ifdef ECHOO_ENABLE_TEST_HOOKS
        if (n_settle > 0 && echoo_test_fail_settle_before_commit)
            elog(ERROR, "echoo_pgmq: test-injected failure before settlement commit");
#endif

        if (mctx.dead_ii)
            index_insert_cleanup(mctx.dead_rel, mctx.dead_ii);
        if (mctx.exhausted_ii)
            index_insert_cleanup(mctx.exhausted_rel, mctx.exhausted_ii);
        if (mctx.visible_ii)
            index_insert_cleanup(mctx.visible_rel, mctx.visible_ii);
        if (mctx.pkey_ii)
            index_insert_cleanup(mctx.pkey_rel, mctx.pkey_ii);

        if (mctx.fallback_rri)
            ExecCloseIndices(mctx.fallback_rri);
        if (queues_rri)
            ExecCloseIndices(queues_rri);
        if (limits_rri)
            ExecCloseIndices(limits_rri);
        if (estate)
            FreeExecutorState(estate);

        if (mctx.dead_rel)
            index_close(mctx.dead_rel, NoLock);
        if (mctx.exhausted_rel)
            index_close(mctx.exhausted_rel, NoLock);
        if (mctx.visible_rel)
            index_close(mctx.visible_rel, NoLock);
        index_close(mctx.pkey_rel, NoLock);
        table_close(mctx.msg_rel, NoLock);
        index_close(acl_pkey, NoLock);
        table_close(acl_rel, NoLock);
        index_close(queues_name_key, NoLock);
        if (queues_pkey)
            index_close(queues_pkey, NoLock);
        table_close(queues_rel, NoLock);
        if (limits_pkey)
            index_close(limits_pkey, NoLock);
        if (limits_rel)
            table_close(limits_rel, NoLock);

        disable_timeout(STATEMENT_TIMEOUT, false);
        PopActiveSnapshot();
        CommitTransactionCommand();
        committed = true;
    }
    PG_CATCH();
    {
        ErrorData *error;
        MemoryContextSwitchTo(caller_ctx);
        error = CopyErrorData();
        FlushErrorState();
        disable_timeout(STATEMENT_TIMEOUT, false);
        AbortCurrentTransaction();
        batch->tx_aborted = true;
        batch->sqlstate = error->sqlerrcode;
        batch->claimed_count = 0;
        batch->arena_used = 0;
        ereport(LOG, (errmsg("echoo_pgmq: database operation failed (SQLSTATE %s)",
                             unpack_sql_state(error->sqlerrcode))));
        FreeErrorData(error);
        committed = false;
    }
    PG_END_TRY();

    return committed;
}
