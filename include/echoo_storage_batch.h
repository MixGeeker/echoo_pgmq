#ifndef ECHOO_STORAGE_BATCH_H
#define ECHOO_STORAGE_BATCH_H

#include "postgres.h"
#include "utils/uuid.h"
#include <stdbool.h>
#include <stddef.h>

/*
 * Native PostgreSQL C batch storage engine contract for the AMQP worker.
 *
 * A single echoo_db_execute_batch() call runs one top-level transaction with
 * synchronous_commit = on and executes:
 *   1. Batch settles (freeing capacity and consumer inflight slots immediately)
 *   2. Batch claims of existing ready/expired backlog (FIFO priority)
 *   3. Batch publishes with same-transaction Publish-and-Claim fusion when a
 *      queue has no remaining backlog and an authorized consumer has available
 *      credit/inflight/byte budget
 *   4. Coalesced HOT counter updates on limits (<=1) and queues (<=1 per queue)
 *   5. Synchronous CommitTransactionCommand()
 *
 * Per-item ACL or capacity rejections never abort the batch; only unexpected
 * database errors (such as SQLSTATE 55P03 lock_timeout, statement_timeout, or
 * test-injected commit failure) abort the transaction and return false so the
 * caller can safely fall back to per-item echoo_db_* calls.
 */

typedef enum EchooOutcome
{
    ECHOO_OUTCOME_ACCEPTED = 0,
    ECHOO_OUTCOME_RELEASED = 1,
    ECHOO_OUTCOME_REJECTED = 2,
    ECHOO_OUTCOME_MODIFIED = 3
} EchooOutcome;

typedef struct EchooBatchPublish
{
    /* inputs (caller-owned until after dispatch) */
    const char *queue;
    const char *identity;
    const unsigned char *body;
    size_t size;
    void *user_data;

    /* outputs (valid when echoo_db_execute_batch returns true) */
    bool accepted;
    int64 id;
    int64 generation;       /* 0 if stored ready, 1 if fused to a consumer */
    int fused_claim_idx;    /* -1 if stored ready, else index in batch->claims */
} EchooBatchPublish;

typedef struct EchooBatchSettle
{
    /* inputs */
    const char *queue;
    const char *identity;
    pg_uuid_t owner;
    int64 id;
    int64 generation;
    EchooOutcome outcome;
    int claim_req_idx;      /* optional index in batch->claims, or -1 */
    void *user_data;

    /* outputs (valid when echoo_db_execute_batch returns true) */
    bool applied;
} EchooBatchSettle;

typedef struct EchooBatchClaimReq
{
    /* inputs */
    const char *queue;
    const char *identity;
    pg_uuid_t owner;
    int visibility_seconds;
    int link_inflight;      /* inflight before this batch's settles */
    int max_inflight;       /* max_inflight_per_link cap */
    int credit;             /* current AMQP link credit (> 0) */
    int max_count;          /* per-batch cap for this link (e.g. <= 256) */
    size_t max_bytes_budget;/* max outbound bytes for this link/conn (0 = unlimited) */
    uint64 remote_max_bytes;/* peer max_message_size (0 = unlimited) */
    void *user_data;

    /* outputs (valid when echoo_db_execute_batch returns true) */
    int claimed_count;      /* backlog claims + fused deliveries */
    int fused_count;        /* subset delivered via Publish-and-Claim fusion */
    bool hit_empty;         /* queue had no remaining claimable backlog */
    bool auth_failed;       /* queue missing or consumer lacks consume ACL */
} EchooBatchClaimReq;

typedef struct EchooBatchClaimedMsg
{
    int req_index;          /* index in batch->claims */
    int64 id;
    int64 generation;
    const unsigned char *body; /* points into batch->arena or publishes[i].body */
    size_t size;
    int publish_index;      /* -1 for backlog claim, >=0 for fused publish */
    bool size_exceeded;     /* remote_max_bytes > 0 && size > remote_max_bytes */
} EchooBatchClaimedMsg;

typedef struct EchooBatch
{
    EchooBatchPublish *publishes;
    int publish_count;
    int publish_cap;

    EchooBatchSettle *settles;
    int settle_count;
    int settle_cap;

    EchooBatchClaimReq *claims;
    int claim_req_count;
    int claim_req_cap;

    EchooBatchClaimedMsg *claimed;
    int claimed_count;
    int claimed_cap;

    /* Reusable byte arena for backlog-claimed payloads (owned by batch). */
    unsigned char *arena;
    size_t arena_used;
    size_t arena_cap;

    /* Optional global outbound byte budget across all claims/fusions (0 = unlimited). */
    size_t global_bytes_budget;

    /* Outputs on transaction abort (when echoo_db_execute_batch returns false). */
    bool tx_aborted;
    int sqlstate;
} EchooBatch;

/* Configure worker session-level GUCs (synchronous_commit, search_path,
 * lock_timeout) and register relation/syscache invalidation callbacks.
 * Call once after BackgroundWorkerInitializeConnection(). */
void echoo_storage_init_session(void);

/* Batch lifecycle helpers (process-heap allocated via malloc/realloc so they
 * safely survive across PostgreSQL transaction memory context resets). */
void echoo_batch_init(EchooBatch *batch);
void echoo_batch_reset(EchooBatch *batch);
void echoo_batch_free(EchooBatch *batch);

bool echoo_batch_add_publish(EchooBatch *batch, const EchooBatchPublish *item);
bool echoo_batch_add_settle(EchooBatch *batch, const EchooBatchSettle *item);
int echoo_batch_add_claim(EchooBatch *batch, const EchooBatchClaimReq *req);

/* Execute the full batch in one synchronous PostgreSQL transaction.
 * Returns true if committed (inspect per-item outputs), or false if the
 * transaction aborted (batch->tx_aborted = true; caller should fall back). */
bool echoo_db_execute_batch(EchooBatch *batch);

/* False once the live echoo_pgmq table layout was found to differ from the
 * column layout the batch engine writes (for example after a future SQL
 * version changes these tables). The worker then uses the per-item SQL
 * function path for the rest of its lifetime. */
bool echoo_storage_batch_supported(void);

#endif
