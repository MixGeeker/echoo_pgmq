#ifndef ECHOO_IO_PIPELINE_H
#define ECHOO_IO_PIPELINE_H

/*
 * Pure C11 multi-threaded I/O + OpenSSL mTLS + Qpid Proton pipeline.
 *
 * STRICT THREAD ISOLATION CONTRACT:
 *   This header and src/io_pipeline.c MUST NEVER include PostgreSQL headers
 *   ("postgres.h"), allocate from PG MemoryContexts, or call any PostgreSQL
 *   function or macro. OS I/O worker threads own all client sockets, Proton
 *   connection drivers, and per-thread OpenSSL SSL_CTX domains exclusively.
 *
 *   All communication with the PostgreSQL background worker main thread uses
 *   self-contained heap chunks exchanged via thread-safe queues and woken via
 *   OS eventfd (Linux) or loopback socketpair (Windows).
 */

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef _WIN32
typedef uintptr_t echoo_socket_t;
#define ECHOO_INVALID_SOCKET ((echoo_socket_t)(~(uintptr_t)0))
#else
typedef int echoo_socket_t;
#define ECHOO_INVALID_SOCKET (-1)
#endif

#define ECHOO_IO_MAX_THREADS        8
#define ECHOO_IO_DEFAULT_THREADS    4
#define ECHOO_IO_IDENTITY_MAX       64
#define ECHOO_IO_QUEUE_MAX          129

typedef struct EchooIoUuid
{
    unsigned char data[16];
} EchooIoUuid;

typedef struct EchooIoConfig
{
    int num_threads;
    int max_connections;
    int max_links_per_conn;
    int max_inflight_per_link;
    int max_message_bytes;
    int max_buffer_bytes;
    int visibility_seconds;
    int poll_interval_ms;
    int idle_timeout_ms;
    const char *tls_certificate;
    const char *tls_private_key;
    const char *tls_ca_file;
} EchooIoConfig;

/* -------------------------------------------------------------------------
 * I/O Thread -> PG Main Thread messages (batched in EchooIoSubmitChunk)
 * ------------------------------------------------------------------------- */

typedef struct EchooIoPubReq
{
    uint64_t conn_id;
    uint64_t link_id;
    uint64_t pub_seq;
    size_t body_offset;     /* offset inside chunk->body_arena */
    size_t body_size;
    size_t queue_offset;    /* NUL-terminated string inside chunk->str_arena */
    size_t identity_offset; /* NUL-terminated string inside chunk->str_arena */
} EchooIoPubReq;

typedef struct EchooIoSettleReq
{
    uint64_t conn_id;
    uint64_t link_id;
    int64_t msg_id;
    int64_t generation;
    uint64_t remote_state;  /* Proton PN_ACCEPTED / PN_REJECTED / PN_RELEASED / PN_MODIFIED */
    EchooIoUuid owner;
    uint8_t outcome;        /* matches EchooOutcome enum: 0=ACC, 1=REL, 2=REJ, 3=MOD */
    size_t queue_offset;    /* NUL-terminated string inside chunk->str_arena */
    size_t identity_offset; /* NUL-terminated string inside chunk->str_arena */
} EchooIoSettleReq;

typedef enum EchooIoCtrlKind
{
    ECHOO_IO_CTRL_AUTH_REQ = 1,
    ECHOO_IO_CTRL_CREDIT_UPDATE = 2,
    ECHOO_IO_CTRL_DRAIN_ACK = 3,
    ECHOO_IO_CTRL_LINK_CLOSED = 4,
    ECHOO_IO_CTRL_CONN_CLOSED = 5,
    ECHOO_IO_CTRL_CONN_UNPAUSED = 6
} EchooIoCtrlKind;

typedef struct EchooIoCtrlEvent
{
    EchooIoCtrlKind kind;
    uint64_t conn_id;
    uint64_t link_id;
    bool publishing;
    bool draining;
    int64_t credit_limit;
    int64_t drained_delta;
    uint64_t remote_max_bytes;
    size_t queue_offset;    /* AUTH_REQ: NUL-terminated string in chunk->str_arena */
    size_t identity_offset; /* AUTH_REQ: NUL-terminated string in chunk->str_arena */
} EchooIoCtrlEvent;

typedef struct EchooIoSubmitChunk
{
    struct EchooIoSubmitChunk *next;
    int thread_idx;

    EchooIoPubReq *pubs;
    int pub_count;
    int pub_cap;
    int pub_cursor;         /* PG-side consumption cursor for partial chunk draining */

    EchooIoSettleReq *settles;
    int settle_count;
    int settle_cap;
    int settle_cursor;      /* PG-side consumption cursor for partial chunk draining */

    EchooIoCtrlEvent *ctrls;
    int ctrl_count;
    int ctrl_cap;
    int ctrl_cursor;

    unsigned char *body_arena;
    size_t body_used;
    size_t body_cap;
    size_t body_accounted;  /* exact bytes currently added to global inbound_bytes */

    char *str_arena;
    size_t str_used;
    size_t str_cap;
} EchooIoSubmitChunk;

/* -------------------------------------------------------------------------
 * PG Main Thread -> I/O Thread messages (batched in EchooIoReplyChunk)
 * ------------------------------------------------------------------------- */

typedef enum EchooIoReplyKind
{
    ECHOO_IO_REPLY_AUTH = 1,
    ECHOO_IO_REPLY_PUB = 2,
    ECHOO_IO_REPLY_SETTLE = 3,
    ECHOO_IO_REPLY_CLAIM = 4,
    ECHOO_IO_REPLY_DRAIN = 5,
    ECHOO_IO_REPLY_LINK_ERROR = 6
} EchooIoReplyKind;

#define ECHOO_IO_LINK_ERR_CLAIM_FAILED  1
#define ECHOO_IO_LINK_ERR_LEASE_EXPIRED 2

#define ECHOO_IO_PUB_FB_NO_CONSUMER     0
#define ECHOO_IO_PUB_FB_FUSED           1
#define ECHOO_IO_PUB_FB_UNFUSED         2

typedef struct EchooIoReplyItem
{
    EchooIoReplyKind kind;
    uint64_t conn_id;
    uint64_t link_id;
    uint64_t pub_seq;
    int64_t msg_id;
    int64_t generation;
    uint64_t remote_state;
    EchooIoUuid owner;
    size_t body_offset;     /* REPLY_CLAIM: offset inside reply_chunk->body_arena */
    size_t body_size;       /* REPLY_CLAIM */
    bool ok;                /* AUTH: authorized, PUB: accepted, SETTLE: applied */
    bool size_exceeded;     /* REPLY_CLAIM */
    uint8_t error_code;     /* REPLY_LINK_ERROR */
    uint8_t pub_feedback;   /* REPLY_PUB: ECHOO_IO_PUB_FB_* */
} EchooIoReplyItem;

typedef struct EchooIoReplyChunk
{
    struct EchooIoReplyChunk *next;
    int thread_idx;

    EchooIoReplyItem *items;
    int item_count;
    int item_cap;

    unsigned char *body_arena;
    size_t body_used;
    size_t body_cap;
} EchooIoReplyChunk;

typedef struct EchooIoPipeline EchooIoPipeline;

/* Lifecycle (called strictly on PG main thread) */
EchooIoPipeline *echoo_io_pipeline_start(const EchooIoConfig *cfg,
                                         char *errbuf, size_t errbuf_size);
void echoo_io_pipeline_stop(EchooIoPipeline *pipe);

int echoo_io_pipeline_thread_count(const EchooIoPipeline *pipe);

/* Wakeup FD for PG WaitEventSet (WL_SOCKET_READABLE) */
echoo_socket_t echoo_io_pipeline_pg_wake_fd(const EchooIoPipeline *pipe);

/* Race-free PG sleep preparation: drains pg_wake_fd, arms signal, and returns
 * true if any I/O thread already has pending work (meaning PG must not sleep). */
bool echoo_io_pipeline_prepare_pg_wait(EchooIoPipeline *pipe);

/* Connection handoff & lock-free counters */
int echoo_io_pipeline_active_connections(const EchooIoPipeline *pipe);
int echoo_io_pipeline_accept(EchooIoPipeline *pipe, echoo_socket_t socket_fd,
                             uint64_t conn_id, int budget_slot);

/* Budget tracking (lock-free atomics, safe from PG main thread) */
int echoo_io_pipeline_slot_count(const EchooIoPipeline *pipe);
void echoo_io_pipeline_reset_conn_slot(EchooIoPipeline *pipe, int budget_slot);
size_t echoo_io_pipeline_conn_outgoing_bytes(const EchooIoPipeline *pipe, int budget_slot);
size_t echoo_io_pipeline_total_buffered_bytes(const EchooIoPipeline *pipe);
void echoo_io_pipeline_add_in_transit_out(EchooIoPipeline *pipe, int budget_slot, size_t bytes);

/* Pulling submit chunks from I/O thread t (returns linked list, oldest first) */
EchooIoSubmitChunk *echoo_io_pipeline_pop_submits(EchooIoPipeline *pipe, int thread_idx);
void echoo_io_pipeline_recycle_submit(EchooIoPipeline *pipe, EchooIoSubmitChunk *chunk);

/* Building and flushing reply chunks back to I/O thread t */
EchooIoReplyChunk *echoo_io_pipeline_acquire_reply(EchooIoPipeline *pipe, int thread_idx);
bool echoo_io_reply_push(EchooIoReplyChunk *chunk, const EchooIoReplyItem *item,
                         const unsigned char *claim_body, size_t claim_body_size);
void echoo_io_pipeline_send_reply(EchooIoPipeline *pipe, EchooIoReplyChunk *chunk);

#endif /* ECHOO_IO_PIPELINE_H */
