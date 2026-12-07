/*
 * echoo_pgmq: a PostgreSQL-managed AMQP 1.0 endpoint.
 *
 * All PostgreSQL and Proton calls execute on this background worker's main
 * thread. No protocol thread, external broker or sidecar accesses PG memory.
 * This is independently written code; it contains no Kafgres implementation.
 */
#include "postgres.h"
#if PG_VERSION_NUM < 180000
#error "echoo_pgmq requires PostgreSQL 18 or newer"
#endif
#include "fmgr.h"
#include "libpq/pqsignal.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/proc.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/wait_event.h"
#include "portability/instr_time.h"
#include "echoo_pgmq.h"
#include "echoo_io_pipeline.h"
#include "echoo_storage_batch.h"

#include <proton/condition.h>
#include <proton/codec.h>
#include <proton/connection.h>
#include <proton/connection_driver.h>
#include <proton/delivery.h>
#include <proton/disposition.h>
#include <proton/event.h>
#include <proton/link.h>
#include <proton/message.h>
#include <proton/sasl.h>
#include <proton/session.h>
#include <proton/ssl.h>
#include <proton/terminus.h>
#include <proton/transport.h>

#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#ifndef WIN32
#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

PG_MODULE_MAGIC;
PGDLLEXPORT void _PG_init(void);
PGDLLEXPORT void echoo_pgmq_main(Datum main_arg);

static bool enabled = false;
static char *database = NULL;
static char *worker_role = NULL;
static char *listen_address = NULL;
static char *tls_certificate = NULL;
static char *tls_private_key = NULL;
static char *tls_ca_file = NULL;
static int port = 5671;
#ifdef WIN32
/* WaitForMultipleObjects permits 64 handles. Reserve signal/latch/parent/listener. */
#define ECHOO_DEFAULT_CONNECTIONS 32
#define ECHOO_CONNECTION_LIMIT 60
#else
#define ECHOO_DEFAULT_CONNECTIONS 64
#define ECHOO_CONNECTION_LIMIT 1024
#endif
static int max_connections = ECHOO_DEFAULT_CONNECTIONS;
static int max_links = 16;
static int max_inflight = 32;
static int max_buffer_bytes = 64 * 1024 * 1024;
static int visibility_seconds = 60;
static int poll_interval_ms = 50;
static int idle_timeout_ms = 30000;
int echoo_statement_timeout_ms = 5000;
int echoo_max_message_bytes = 1024 * 1024;
#ifdef ECHOO_ENABLE_TEST_HOOKS
bool echoo_test_fail_settle_before_commit = false;
#endif

static volatile sig_atomic_t stop_requested = false;
static volatile sig_atomic_t reload_requested = false;
static size_t inbound_bytes = 0;
static size_t cached_total_outgoing_bytes = 0;
static pn_ssl_domain_t *tls_domain = NULL;
static bool waitset_dirty = true;
static bool batch_mode_enabled = true;
static bool pipeline_mode_enabled = true;
static EchooIoPipeline *io_pipeline = NULL;

static void
io_pipeline_exit_callback(int code, Datum arg)
{
    (void) code;
    (void) arg;
    if (io_pipeline)
    {
        echoo_io_pipeline_stop(io_pipeline);
        io_pipeline = NULL;
    }
}
static int64 last_stat_report_ms = 0;
static bool stat_report_pending = false;

#define ECHOO_MAX_SESSIONS 8
#define ECHOO_FRAME_BYTES 65536
#define ECHOO_EVENTS_PER_TURN 2048
#define ECHOO_IO_PER_TURN 65536
#define ECHOO_READ_BUDGET_PER_TURN (512 * 1024)
#define ECHOO_WRITE_BUDGET_PER_TURN (1024 * 1024)
#define ECHOO_PUB_MAX_CREDIT 1024
#define ECHOO_SESSION_INCOMING_CAP (4 * 1024 * 1024)
#define ECHOO_SESSION_OUTGOING_WINDOW 2048
#define ECHOO_BATCH_MAX_PUBS 4096
#define ECHOO_BATCH_MAX_SETTLES 4096
#define ECHOO_CONN_MAX_PUBS_PER_TURN 512
#define ECHOO_CONN_MAX_SETTLES_PER_TURN 512
#define ECHOO_BATCH_MAX_CLAIM_PER_LINK 512
#define ECHOO_INCOMING_REUSE_LIMIT (256 * 1024)
#define ECHOO_PUB_ARENA_SHRINK_LIMIT (8 * 1024 * 1024)
#define ECHOO_RECEIPT_POOL_MAX 1024
#define ECHOO_CLOSE_GRACE_MS 5000
#define ECHOO_PG_HASH_BUCKETS 64

typedef struct EchooReceipt
{
    pn_delivery_t *delivery;
    int64 id;
    int64 generation;
    int64 deadline;
    struct EchooReceipt *next;
    struct EchooReceipt *prev;
    bool settling;
} EchooReceipt;

typedef struct EchooLink
{
    pn_link_t *link;
    char *queue;
    pg_uuid_t owner;
    unsigned char *incoming;
    size_t incoming_size;
    size_t incoming_capacity;
    int inflight;
    EchooReceipt *receipts;
    int64 next_poll;
    bool closed;
    struct EchooLink *next;
    EchooReceipt *receipts_tail;
    int pending_batch_refs;
    int pending_settle_count;
    int claim_req_idx;
    bool remote_detached;
    bool pub_refill_needed;
} EchooLink;

typedef struct EchooConnection
{
    pgsocket socket;
    pn_connection_driver_t driver;
    char identity[NAMEDATALEN];
    bool authenticated;
    bool failed;
    int link_count;
    int session_count;
    int64 created_at;
    int64 closing_at;
    EchooLink *links;
    struct EchooConnection *next;
    int wait_pos;
    uint32 wait_flags;
    size_t cached_outgoing_bytes;
    int pending_batch_refs;
    pn_session_t *deferred_sessions[ECHOO_MAX_SESSIONS];
    int deferred_session_count;
} EchooConnection;

typedef struct EchooPubMeta
{
    EchooConnection *connection;
    EchooLink *link;
    pn_delivery_t *delivery;
    size_t body_offset;
    size_t body_size;
} EchooPubMeta;

typedef struct EchooSettleMeta
{
    EchooConnection *connection;
    EchooLink *link;
    pn_delivery_t *delivery;
    EchooReceipt *receipt;
    uint64 remote_state;
} EchooSettleMeta;

typedef struct EchooClaimMeta
{
    EchooConnection *connection;
    EchooLink *link;
} EchooClaimMeta;

typedef struct EchooBatchHost
{
    EchooBatch batch;
    EchooPubMeta *pub_meta;
    int pub_meta_cap;
    EchooSettleMeta *settle_meta;
    int settle_meta_cap;
    EchooClaimMeta *claim_meta;
    int claim_meta_cap;
    unsigned char *pub_arena;
    size_t pub_arena_used;
    size_t pub_arena_cap;
} EchooBatchHost;

static EchooConnection *connections = NULL;
static int connection_count = 0;
static EchooReceipt *receipt_freelist = NULL;
static int receipt_freelist_count = 0;
static EchooBatchHost batch_host;
static bool batch_host_initialized = false;

static bool pg_accept_pipeline_connection(pgsocket socket_fd);
static void pg_run_pipeline_main(void);

static int64
now_ms(void)
{
    instr_time value;
    INSTR_TIME_SET_CURRENT(value);
    return (int64) INSTR_TIME_GET_MILLISEC(value);
}

static void
signal_stop(SIGNAL_ARGS)
{
    int save_errno = errno;
    (void) postgres_signal_arg;
    stop_requested = true;
    SetLatch(MyLatch);
    errno = save_errno;
}

static void
signal_reload(SIGNAL_ARGS)
{
    int save_errno = errno;
    (void) postgres_signal_arg;
    reload_requested = true;
    SetLatch(MyLatch);
    errno = save_errno;
}

/* A deliberately narrow certificate identity contract. The dedicated CA must
 * issue one CN containing the exact PostgreSQL principal; no SASL username or
 * AMQP Open field can override it. Queue ACLs are rechecked in every SQL call. */
static bool
valid_identity(const char *value)
{
    size_t i, n;
    if (!value || !(n = strlen(value)) || n >= NAMEDATALEN)
        return false;
    for (i = 0; i < n; ++i)
    {
        unsigned char c = (unsigned char) value[i];
        if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
              (c >= '0' && c <= '9') || c == '_' || c == '-'))
            return false;
    }
    return true;
}

static bool
valid_queue(const char *value)
{
    size_t i, n;
    if (!value || !(n = strlen(value)) || n > 128)
        return false;
    for (i = 0; i < n; ++i)
    {
        unsigned char c = (unsigned char) value[i];
        if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
              (c >= '0' && c <= '9') || c == '_' || c == '-' || c == '.' || c == '/'))
            return false;
    }
    return true;
}

static EchooReceipt *
alloc_receipt(void)
{
    EchooReceipt *receipt;
    if (receipt_freelist)
    {
        receipt = receipt_freelist;
        receipt_freelist = receipt->next;
        --receipt_freelist_count;
        memset(receipt, 0, sizeof(*receipt));
        return receipt;
    }
    return calloc(1, sizeof(*receipt));
}

static void
release_receipt(EchooReceipt *receipt)
{
    if (!receipt)
        return;
    if (receipt_freelist_count < ECHOO_RECEIPT_POOL_MAX)
    {
        receipt->next = receipt_freelist;
        receipt_freelist = receipt;
        ++receipt_freelist_count;
    }
    else
    {
        free(receipt);
    }
}

static void
drain_receipt_pool(void)
{
    while (receipt_freelist)
    {
        EchooReceipt *next = receipt_freelist->next;
        free(receipt_freelist);
        receipt_freelist = next;
    }
    receipt_freelist_count = 0;
}

static void
link_append_receipt(EchooLink *link, EchooReceipt *receipt)
{
    receipt->prev = link->receipts_tail;
    receipt->next = NULL;
    if (link->receipts_tail)
        link->receipts_tail->next = receipt;
    else
        link->receipts = receipt;
    link->receipts_tail = receipt;
    ++link->inflight;
}

static void
link_remove_receipt(EchooLink *link, EchooReceipt *receipt)
{
    if (receipt->prev)
        receipt->prev->next = receipt->next;
    else
        link->receipts = receipt->next;
    if (receipt->next)
        receipt->next->prev = receipt->prev;
    else
        link->receipts_tail = receipt->prev;
    receipt->prev = NULL;
    receipt->next = NULL;
    --link->inflight;
}

static void
connection_error(EchooConnection *connection, const char *name, const char *message)
{
    pn_condition_t *condition = pn_connection_condition(connection->driver.connection);
    if (!connection->closing_at)
    {
        pn_condition_set_name(condition, name);
        pn_condition_set_description(condition, message);
        pn_connection_close(connection->driver.connection);
        connection->closing_at = now_ms();
    }
}

static void
link_error(EchooLink *link, const char *name, const char *message)
{
    pn_condition_set_name(pn_link_condition(link->link), name);
    pn_condition_set_description(pn_link_condition(link->link), message);
    pn_link_close(link->link);
    link->closed = true;
}

static void
free_incoming(EchooLink *link)
{
    inbound_bytes -= link->incoming_capacity;
    free(link->incoming);
    link->incoming = NULL;
    link->incoming_size = 0;
    link->incoming_capacity = 0;
}

static void
free_link(EchooConnection *connection, EchooLink *link)
{
    EchooLink **cursor = &connection->links;
    EchooReceipt *receipt = link->receipts;
    while (*cursor && *cursor != link)
        cursor = &(*cursor)->next;
    if (*cursor)
        *cursor = link->next;
    while (receipt)
    {
        EchooReceipt *next = receipt->next;
        pn_delivery_set_context(receipt->delivery, NULL);
        release_receipt(receipt);
        receipt = next;
    }
    link->receipts = NULL;
    link->receipts_tail = NULL;
    free_incoming(link);
    pn_link_set_context(link->link, NULL);
    free(link->queue);
    free(link);
    --connection->link_count;
    /* Outstanding durable claims intentionally expire. Disconnect is not an
     * acknowledgement and must never delete a message. */
}

static void
free_connection(EchooConnection *connection)
{
    while (connection->links)
        free_link(connection, connection->links);
    cached_total_outgoing_bytes -= connection->cached_outgoing_bytes;
    connection->cached_outgoing_bytes = 0;
    closesocket(connection->socket);
    pn_connection_driver_destroy(&connection->driver);
    free(connection);
    --connection_count;
    waitset_dirty = true;
}

static size_t
outgoing_bytes(EchooConnection *connection)
{
    pn_session_t *session;
    size_t size = 0;
    for (session = pn_session_head(connection->driver.connection, 0); session;
         session = pn_session_next(session, 0))
        size += pn_session_outgoing_bytes(session);
    return size;
}

static void
refresh_connection_outgoing(EchooConnection *connection)
{
    size_t current = outgoing_bytes(connection);
    cached_total_outgoing_bytes -= connection->cached_outgoing_bytes;
    connection->cached_outgoing_bytes = current;
    cached_total_outgoing_bytes += current;
}

static size_t
total_buffered_bytes(void)
{
    EchooConnection *connection;
    size_t size = inbound_bytes;
    for (connection = connections; connection; connection = connection->next)
        size += outgoing_bytes(connection);
    return size;
}

static size_t
total_buffered_bytes_fast(void)
{
    return inbound_bytes + cached_total_outgoing_bytes;
}

/* Only the AMQP worker calls this, after its enqueue transaction committed.
 * An empty claim is a negative cache entry, not a reason to defer new work.
 * Do not claim here: normal pump_sender preserves credit, memory, in-flight
 * and lease checks, and the existing one-message-per-link scheduling turn.
 * SQL publishes in other backends still use the ordinary polling path.
 */
static void
invalidate_empty_consumers(const char *queue)
{
    EchooConnection *connection;
    bool invalidated = false;
    for (connection = connections; connection; connection = connection->next)
    {
        EchooLink *consumer;
        if (connection->failed || connection->closing_at)
            continue;
        for (consumer = connection->links; consumer; consumer = consumer->next)
            if (!consumer->closed && pn_link_is_sender(consumer->link) &&
                consumer->next_poll != 0 && strcmp(consumer->queue, queue) == 0)
            {
                consumer->next_poll = 0;
                invalidated = true;
            }
    }
    /* A matching connection may already have had its turn this iteration.
     * The latch makes the upcoming wait return, independent of list order.
     * Coalesce notifications; idle queues produce no extra wakeups.
     */
    if (invalidated)
        SetLatch(MyLatch);
}

static void
wake_empty_consumers_for_queue(const char *queue)
{
    EchooConnection *connection;
    bool woken = false;
    for (connection = connections; connection; connection = connection->next)
    {
        EchooLink *consumer;
        if (connection->failed || connection->closing_at)
            continue;
        for (consumer = connection->links; consumer; consumer = consumer->next)
            if (!consumer->closed && pn_link_is_sender(consumer->link) &&
                consumer->next_poll != 0 && strcmp(consumer->queue, queue) == 0)
            {
                consumer->next_poll = 0;
                woken = true;
            }
    }
    if (woken)
        SetLatch(MyLatch);
}

static int
target_publish_credit(void)
{
    int target = Min(max_inflight, ECHOO_PUB_MAX_CREDIT);
    size_t buffered = total_buffered_bytes_fast();
    size_t limit = (size_t) max_buffer_bytes;
    if (target < 1)
        target = 1;
    if (buffered >= limit || limit - buffered < (size_t) echoo_max_message_bytes)
        return 1;
    if (limit - buffered < (size_t) echoo_max_message_bytes * 2)
        return Min(target, 8);
    return target;
}

static void
refill_publish_credit(EchooLink *link)
{
    int target;
    int current;
    if (!link || link->closed || !pn_link_is_receiver(link->link))
        return;
    target = target_publish_credit();
    current = pn_link_credit(link->link);
    if (current < target)
        pn_link_flow(link->link, target - current);
    link->pub_refill_needed = false;
}

static void
batch_host_init(EchooBatchHost *host)
{
    memset(host, 0, sizeof(*host));
    echoo_batch_init(&host->batch);
}

static void
batch_host_reset(EchooBatchHost *host)
{
    if (host->pub_arena_used > 0)
    {
        inbound_bytes -= host->pub_arena_used;
        host->pub_arena_used = 0;
    }
    if (host->pub_arena_cap > ECHOO_PUB_ARENA_SHRINK_LIMIT)
    {
        free(host->pub_arena);
        host->pub_arena = NULL;
        host->pub_arena_cap = 0;
    }
    echoo_batch_reset(&host->batch);
}

static void
batch_host_free(EchooBatchHost *host)
{
    if (host->pub_arena_used > 0)
    {
        inbound_bytes -= host->pub_arena_used;
        host->pub_arena_used = 0;
    }
    free(host->pub_arena);
    free(host->pub_meta);
    free(host->settle_meta);
    free(host->claim_meta);
    echoo_batch_free(&host->batch);
    memset(host, 0, sizeof(*host));
}

static bool
batch_host_reserve_pub_arena(EchooBatchHost *host, size_t extra, size_t *offset_out)
{
    size_t needed;
    if (extra > SIZE_MAX - host->pub_arena_used)
        return false;
    needed = host->pub_arena_used + extra;
    if (needed > host->pub_arena_cap)
    {
        size_t new_cap = host->pub_arena_cap ? host->pub_arena_cap : (256 * 1024);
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
        grown = realloc(host->pub_arena, new_cap);
        if (!grown)
            return false;
        host->pub_arena = grown;
        host->pub_arena_cap = new_cap;
    }
    *offset_out = host->pub_arena_used;
    host->pub_arena_used = needed;
    inbound_bytes += extra;
    return true;
}

static void
batch_host_rollback_pub_arena(EchooBatchHost *host, size_t saved_used)
{
    if (host->pub_arena_used > saved_used)
    {
        inbound_bytes -= (host->pub_arena_used - saved_used);
        host->pub_arena_used = saved_used;
    }
}

static bool
batch_host_push_publish(EchooBatchHost *host, EchooConnection *connection,
                        EchooLink *link, pn_delivery_t *delivery,
                        size_t body_offset, size_t body_size)
{
    EchooBatchPublish item;
    int idx = host->batch.publish_count;
    if (idx >= host->pub_meta_cap)
    {
        int new_cap = host->pub_meta_cap ? host->pub_meta_cap * 2 : 64;
        EchooPubMeta *grown = realloc(host->pub_meta, sizeof(*grown) * (size_t) new_cap);
        if (!grown)
            return false;
        host->pub_meta = grown;
        host->pub_meta_cap = new_cap;
    }
    memset(&item, 0, sizeof(item));
    item.queue = link->queue;
    item.identity = connection->identity;
    item.body = NULL; /* bound after pub_arena stops growing */
    item.size = body_size;
    item.fused_claim_idx = -1;
    if (!echoo_batch_add_publish(&host->batch, &item))
        return false;
    host->pub_meta[idx].connection = connection;
    host->pub_meta[idx].link = link;
    host->pub_meta[idx].delivery = delivery;
    host->pub_meta[idx].body_offset = body_offset;
    host->pub_meta[idx].body_size = body_size;
    ++connection->pending_batch_refs;
    ++link->pending_batch_refs;
    return true;
}

static bool
batch_host_push_settle(EchooBatchHost *host, EchooConnection *connection,
                       EchooLink *link, pn_delivery_t *delivery,
                       EchooReceipt *receipt, uint64 remote_state,
                       EchooOutcome outcome)
{
    EchooBatchSettle item;
    int idx = host->batch.settle_count;
    if (idx >= host->settle_meta_cap)
    {
        int new_cap = host->settle_meta_cap ? host->settle_meta_cap * 2 : 64;
        EchooSettleMeta *grown = realloc(host->settle_meta, sizeof(*grown) * (size_t) new_cap);
        if (!grown)
            return false;
        host->settle_meta = grown;
        host->settle_meta_cap = new_cap;
    }
    memset(&item, 0, sizeof(item));
    item.queue = link->queue;
    item.identity = connection->identity;
    item.owner = link->owner;
    item.id = receipt->id;
    item.generation = receipt->generation;
    item.outcome = outcome;
    item.claim_req_idx = -1;
    if (!echoo_batch_add_settle(&host->batch, &item))
        return false;
    host->settle_meta[idx].connection = connection;
    host->settle_meta[idx].link = link;
    host->settle_meta[idx].delivery = delivery;
    host->settle_meta[idx].receipt = receipt;
    host->settle_meta[idx].remote_state = remote_state;
    receipt->settling = true;
    ++connection->pending_batch_refs;
    ++link->pending_batch_refs;
    ++link->pending_settle_count;
    return true;
}

static int
batch_host_push_claim(EchooBatchHost *host, EchooConnection *connection,
                      EchooLink *link, const EchooBatchClaimReq *req)
{
    int idx;
    if (host->batch.claim_req_count >= host->claim_meta_cap)
    {
        int new_cap = host->claim_meta_cap ? host->claim_meta_cap * 2 : 32;
        EchooClaimMeta *grown = realloc(host->claim_meta, sizeof(*grown) * (size_t) new_cap);
        if (!grown)
            return -1;
        host->claim_meta = grown;
        host->claim_meta_cap = new_cap;
    }
    idx = echoo_batch_add_claim(&host->batch, req);
    if (idx < 0)
        return -1;
    host->claim_meta[idx].connection = connection;
    host->claim_meta[idx].link = link;
    link->claim_req_idx = idx;
    ++connection->pending_batch_refs;
    ++link->pending_batch_refs;
    return idx;
}

static void
receive_message(EchooConnection *connection, EchooLink *link, pn_delivery_t *delivery)
{
    size_t pending;
    ssize_t received;
    unsigned char *grown;
    bool valid;

    if (link->closed || !pn_delivery_readable(delivery))
        return;
    if (pn_link_credit(link->link) < 0)
    {
        link_error(link, "amqp:link:transfer-limit-exceeded", "Publisher exceeded granted credit");
        return;
    }
    if (pn_delivery_settled(delivery))
    {
        link_error(link, "amqp:precondition-failed", "Pre-settled publishing is not supported");
        return;
    }
    if (pn_delivery_aborted(delivery))
    {
        free_incoming(link);
        pn_delivery_settle(delivery);
        pn_link_flow(link->link, 1);
        return;
    }
    pending = pn_delivery_pending(delivery);
    if (pending > (size_t) echoo_max_message_bytes - link->incoming_size ||
        pending > (size_t) max_buffer_bytes - Min(total_buffered_bytes(), (size_t) max_buffer_bytes))
    {
        free_incoming(link);
        link_error(link, "amqp:resource-limit-exceeded", "Message or buffer limit exceeded");
        return;
    }
    if (pending)
    {
        grown = realloc(link->incoming, link->incoming_size + pending);
        if (!grown)
        {
            link_error(link, "amqp:resource-limit-exceeded", "Message allocation failed");
            return;
        }
        link->incoming = grown;
        inbound_bytes -= link->incoming_capacity;
        link->incoming_capacity = link->incoming_size + pending;
        inbound_bytes += link->incoming_capacity;
        received = pn_link_recv(link->link, (char *) grown + link->incoming_size, pending);
        if (received < 0)
        {
            link_error(link, "amqp:internal-error", "Message read failed");
            return;
        }
        link->incoming_size += received;
    }
    if (pn_delivery_partial(delivery) || pn_delivery_pending(delivery))
        return;
    valid = echoo_message_valid(link->incoming, link->incoming_size);
    if (!valid)
    {
        pn_condition_t *condition = pn_disposition_condition(pn_delivery_local(delivery));
        pn_condition_set_name(condition, "amqp:decode-error");
        pn_condition_set_description(condition, "Invalid encoded AMQP message");
        pn_delivery_update(delivery, PN_REJECTED);
    }
    else if (echoo_db_publish(link->queue, connection->identity,
                              link->incoming, link->incoming_size))
    {
        /* The SQL bridge has returned only after CommitTransactionCommand. */
        invalidate_empty_consumers(link->queue);
        pn_delivery_update(delivery, PN_ACCEPTED);
    }
    else
    {
        pn_condition_t *condition = pn_disposition_condition(pn_delivery_local(delivery));
        pn_condition_set_name(condition, "amqp:resource-limit-exceeded");
        pn_condition_set_description(condition, "Queue rejected the publish; retry after checking authorization and capacity");
        pn_delivery_update(delivery, PN_REJECTED);
    }
    free_incoming(link);
    pn_delivery_settle(delivery);
    pn_link_flow(link->link, 1);
}

static void
collect_incoming_delivery(EchooConnection *connection, EchooLink *link, pn_delivery_t *delivery)
{
    size_t pending;
    ssize_t received;
    size_t buffered;
    size_t saved_arena;
    size_t body_offset;
    size_t body_size;
    unsigned char *dst;

    if (link->closed || !pn_delivery_readable(delivery))
        return;
    if (pn_link_credit(link->link) < 0)
    {
        link_error(link, "amqp:link:transfer-limit-exceeded", "Publisher exceeded granted credit");
        return;
    }
    if (pn_delivery_settled(delivery))
    {
        link_error(link, "amqp:precondition-failed", "Pre-settled publishing is not supported");
        return;
    }
    if (pn_delivery_aborted(delivery))
    {
        link->incoming_size = 0;
        if (link->incoming_capacity > ECHOO_INCOMING_REUSE_LIMIT)
            free_incoming(link);
        pn_delivery_settle(delivery);
        link->pub_refill_needed = true;
        return;
    }

    pending = pn_delivery_pending(delivery);
    buffered = total_buffered_bytes_fast();
    if (pending > (size_t) echoo_max_message_bytes - link->incoming_size ||
        pending > (size_t) max_buffer_bytes - Min(buffered, (size_t) max_buffer_bytes))
    {
        free_incoming(link);
        link_error(link, "amqp:resource-limit-exceeded", "Message or buffer limit exceeded");
        return;
    }

    /* Fast path: complete single-frame message read directly into batch pub_arena. */
    if (link->incoming_size == 0 && !pn_delivery_partial(delivery))
    {
        if (pending == 0)
        {
            pn_condition_t *condition = pn_disposition_condition(pn_delivery_local(delivery));
            pn_condition_set_name(condition, "amqp:decode-error");
            pn_condition_set_description(condition, "Invalid encoded AMQP message");
            pn_delivery_update(delivery, PN_REJECTED);
            pn_delivery_settle(delivery);
            link->pub_refill_needed = true;
            return;
        }
        saved_arena = batch_host.pub_arena_used;
        if (!batch_host_reserve_pub_arena(&batch_host, pending, &body_offset))
        {
            link_error(link, "amqp:resource-limit-exceeded", "Message allocation failed");
            return;
        }
        dst = batch_host.pub_arena + body_offset;
        received = pn_link_recv(link->link, (char *) dst, pending);
        if (received < 0)
        {
            batch_host_rollback_pub_arena(&batch_host, saved_arena);
            link_error(link, "amqp:internal-error", "Message read failed");
            return;
        }
        if ((size_t) received < pending)
        {
            inbound_bytes -= (pending - (size_t) received);
            batch_host.pub_arena_used = saved_arena + (size_t) received;
        }
        body_size = (size_t) received;
        if (pn_delivery_partial(delivery) || pn_delivery_pending(delivery))
        {
            /* Rare short read: spill into link->incoming and wait for remainder. */
            unsigned char *grown;
            if (link->incoming_capacity < body_size)
            {
                grown = realloc(link->incoming, body_size);
                if (!grown)
                {
                    batch_host_rollback_pub_arena(&batch_host, saved_arena);
                    link_error(link, "amqp:resource-limit-exceeded", "Message allocation failed");
                    return;
                }
                inbound_bytes -= link->incoming_capacity;
                link->incoming = grown;
                link->incoming_capacity = body_size;
                inbound_bytes += link->incoming_capacity;
            }
            memcpy(link->incoming, batch_host.pub_arena + body_offset, body_size);
            link->incoming_size = body_size;
            batch_host_rollback_pub_arena(&batch_host, saved_arena);
            return;
        }
        if (!echoo_message_valid(batch_host.pub_arena + body_offset, body_size))
        {
            pn_condition_t *condition = pn_disposition_condition(pn_delivery_local(delivery));
            batch_host_rollback_pub_arena(&batch_host, saved_arena);
            pn_condition_set_name(condition, "amqp:decode-error");
            pn_condition_set_description(condition, "Invalid encoded AMQP message");
            pn_delivery_update(delivery, PN_REJECTED);
            pn_delivery_settle(delivery);
            link->pub_refill_needed = true;
            return;
        }
        if (!batch_host_push_publish(&batch_host, connection, link, delivery,
                                     body_offset, body_size))
        {
            batch_host_rollback_pub_arena(&batch_host, saved_arena);
            link_error(link, "amqp:resource-limit-exceeded", "Batch allocation failed");
            return;
        }
        pn_link_advance(link->link);
        return;
    }

    /* Multi-frame path: accumulate into reusable link->incoming buffer. */
    if (pending)
    {
        size_t needed = link->incoming_size + pending;
        if (needed > link->incoming_capacity)
        {
            size_t new_cap = link->incoming_capacity ? link->incoming_capacity : 4096;
            unsigned char *grown;
            while (new_cap < needed)
                new_cap *= 2;
            if (new_cap > (size_t) echoo_max_message_bytes)
                new_cap = needed;
            grown = realloc(link->incoming, new_cap);
            if (!grown)
            {
                link_error(link, "amqp:resource-limit-exceeded", "Message allocation failed");
                return;
            }
            inbound_bytes -= link->incoming_capacity;
            link->incoming = grown;
            link->incoming_capacity = new_cap;
            inbound_bytes += link->incoming_capacity;
        }
        received = pn_link_recv(link->link, (char *) link->incoming + link->incoming_size, pending);
        if (received < 0)
        {
            link_error(link, "amqp:internal-error", "Message read failed");
            return;
        }
        link->incoming_size += (size_t) received;
    }
    if (pn_delivery_partial(delivery) || pn_delivery_pending(delivery))
        return;

    body_size = link->incoming_size;
    if (!echoo_message_valid(link->incoming, body_size))
    {
        pn_condition_t *condition = pn_disposition_condition(pn_delivery_local(delivery));
        pn_condition_set_name(condition, "amqp:decode-error");
        pn_condition_set_description(condition, "Invalid encoded AMQP message");
        pn_delivery_update(delivery, PN_REJECTED);
        link->incoming_size = 0;
        if (link->incoming_capacity > ECHOO_INCOMING_REUSE_LIMIT)
            free_incoming(link);
        pn_delivery_settle(delivery);
        link->pub_refill_needed = true;
        return;
    }

    saved_arena = batch_host.pub_arena_used;
    if (!batch_host_reserve_pub_arena(&batch_host, body_size, &body_offset))
    {
        link_error(link, "amqp:resource-limit-exceeded", "Message allocation failed");
        return;
    }
    memcpy(batch_host.pub_arena + body_offset, link->incoming, body_size);
    link->incoming_size = 0;
    if (link->incoming_capacity > ECHOO_INCOMING_REUSE_LIMIT)
        free_incoming(link);

    if (!batch_host_push_publish(&batch_host, connection, link, delivery,
                                 body_offset, body_size))
    {
        batch_host_rollback_pub_arena(&batch_host, saved_arena);
        link_error(link, "amqp:resource-limit-exceeded", "Batch allocation failed");
        return;
    }
    pn_link_advance(link->link);
}

static void
settle_message(EchooConnection *connection, EchooLink *link, pn_delivery_t *delivery)
{
    EchooReceipt *receipt = pn_delivery_get_context(delivery);
    const char *outcome = NULL;
    uint64 state;
    if (!receipt || link->closed || !pn_delivery_updated(delivery))
        return;
    state = pn_delivery_remote_state(delivery);
    switch (state)
    {
        case PN_ACCEPTED: outcome = "accepted"; break;
        case PN_REJECTED: outcome = "rejected"; break;
        case PN_RELEASED: outcome = "released"; break;
        case PN_MODIFIED: outcome = "modified"; break;
        case 0:
            if (pn_delivery_settled(delivery))
                link_error(link, "amqp:precondition-failed", "Settlement requires an explicit outcome");
            pn_delivery_clear(delivery);
            return;
        default:
            link_error(link, "amqp:not-implemented", "Transactional and non-terminal outcomes are not supported");
            return;
    }
    if (!echoo_db_settle(link->queue, connection->identity, &link->owner,
                         receipt->id, receipt->generation, outcome))
    {
        link_error(link, "amqp:precondition-failed", "Receipt expired or settlement was not committed");
        return;
    }
    /* In receiver-settle-mode SECOND the peer receives this only after WAL
     * flush; FIRST is also accepted, but lost acknowledgements can redeliver. */
    pn_delivery_update(delivery, state);
    pn_delivery_set_context(delivery, NULL);
    link_remove_receipt(link, receipt);
    release_receipt(receipt);
    pn_delivery_settle(delivery);
}

static void
collect_settlement(EchooConnection *connection, EchooLink *link, pn_delivery_t *delivery)
{
    EchooReceipt *receipt = pn_delivery_get_context(delivery);
    EchooOutcome outcome;
    uint64 state;
    if (!receipt || receipt->settling || link->closed || !pn_delivery_updated(delivery))
        return;
    state = pn_delivery_remote_state(delivery);
    switch (state)
    {
        case PN_ACCEPTED: outcome = ECHOO_OUTCOME_ACCEPTED; break;
        case PN_REJECTED: outcome = ECHOO_OUTCOME_REJECTED; break;
        case PN_RELEASED: outcome = ECHOO_OUTCOME_RELEASED; break;
        case PN_MODIFIED: outcome = ECHOO_OUTCOME_MODIFIED; break;
        case 0:
            if (pn_delivery_settled(delivery))
                link_error(link, "amqp:precondition-failed", "Settlement requires an explicit outcome");
            pn_delivery_clear(delivery);
            return;
        default:
            link_error(link, "amqp:not-implemented", "Transactional and non-terminal outcomes are not supported");
            return;
    }
    pn_delivery_clear(delivery);
    if (!batch_host_push_settle(&batch_host, connection, link, delivery,
                                receipt, state, outcome))
        link_error(link, "amqp:resource-limit-exceeded", "Settlement batch allocation failed");
}

static void
open_link(EchooConnection *connection, pn_link_t *pnlink)
{
    bool publishing = pn_link_is_receiver(pnlink);
    pn_terminus_t *remote = publishing ? pn_link_remote_target(pnlink) : pn_link_remote_source(pnlink);
    const char *queue = pn_terminus_get_address(remote);
    EchooLink *link;
    if (connection->link_count >= max_links || !valid_queue(queue) ||
        pn_terminus_is_dynamic(remote) || pn_terminus_get_type(remote) == PN_COORDINATOR ||
        pn_terminus_get_durability(remote) != PN_NONDURABLE ||
        pn_data_size(pn_terminus_filter(remote)) != 0 ||
        pn_terminus_get_distribution_mode(remote) == PN_DIST_MODE_COPY ||
        pn_link_remote_snd_settle_mode(pnlink) == PN_SND_SETTLED)
    {
        pn_condition_set_name(pn_link_condition(pnlink), "amqp:invalid-field");
        pn_condition_set_description(pn_link_condition(pnlink), "A named queue and unsettled delivery are required; link limit may also be reached");
        pn_link_close(pnlink);
        /* Do not free before the peer's detach: Proton can still emit remote
         * close events for this endpoint. Freeing here and again on detach
         * double-frees its engine state. Close the connection to bound refused
         * endpoints even when a hostile peer never acknowledges the detach. */
        connection_error(connection, "amqp:invalid-field", "Attach rejected");
        return;
    }
    if (!echoo_db_authorize(queue, connection->identity, publishing))
    {
        pn_condition_set_name(pn_link_condition(pnlink), "amqp:unauthorized-access");
        pn_condition_set_description(pn_link_condition(pnlink), "Queue not available to this certificate principal");
        pn_link_close(pnlink);
        connection_error(connection, "amqp:unauthorized-access", "Queue access denied");
        return;
    }
    link = calloc(1, sizeof(*link));
    if (!link)
    {
        connection_error(connection, "amqp:resource-limit-exceeded", "Link allocation failed");
        return;
    }
    link->queue = strdup(queue);
    if (!link->queue || !pg_strong_random(link->owner.data, UUID_LEN))
    {
        free(link->queue);
        free(link);
        connection_error(connection, "amqp:internal-error", "Receipt identity allocation failed");
        return;
    }
    link->owner.data[6] = (link->owner.data[6] & 0x0f) | 0x40;
    link->owner.data[8] = (link->owner.data[8] & 0x3f) | 0x80;
    link->link = pnlink;
    link->claim_req_idx = -1;
    link->next = connection->links;
    connection->links = link;
    ++connection->link_count;
    pn_link_set_context(pnlink, link);
    pn_terminus_copy(pn_link_source(pnlink), pn_link_remote_source(pnlink));
    pn_terminus_copy(pn_link_target(pnlink), pn_link_remote_target(pnlink));
    pn_link_set_snd_settle_mode(pnlink, PN_SND_UNSETTLED);
    pn_link_set_rcv_settle_mode(pnlink, publishing ? PN_RCV_FIRST : pn_link_remote_rcv_settle_mode(pnlink));
    pn_link_set_max_message_size(pnlink, echoo_max_message_bytes);
    pn_link_open(pnlink);
    if (publishing)
        pn_link_flow(pnlink, batch_mode_enabled ? target_publish_credit() : 1);
}

static void
defer_session_close(EchooConnection *connection, pn_session_t *session)
{
    int i;
    for (i = 0; i < connection->deferred_session_count; ++i)
        if (connection->deferred_sessions[i] == session)
            return;
    if (connection->deferred_session_count < ECHOO_MAX_SESSIONS)
        connection->deferred_sessions[connection->deferred_session_count++] = session;
}

static void
process_event(EchooConnection *connection, pn_event_t *event)
{
    pn_link_t *pnlink = pn_event_link(event);
    EchooLink *link = pnlink ? pn_link_get_context(pnlink) : NULL;
    switch (pn_event_type(event))
    {
        case PN_CONNECTION_INIT:
            pn_connection_set_container(connection->driver.connection, "echoo_pgmq");
            break;
        case PN_CONNECTION_REMOTE_OPEN:
        {
            pn_ssl_t *ssl = pn_ssl(connection->driver.transport);
            const char *identity = pn_ssl_get_remote_subject_subfield(ssl, PN_SSL_CERT_SUBJECT_COMMON_NAME);
            if (!pn_transport_is_encrypted(connection->driver.transport) ||
                pn_ssl_get_ssf(ssl) < 128 || !valid_identity(identity))
            {
                connection_error(connection, "amqp:unauthorized-access", "Verified client certificate with a principal CN is required");
                break;
            }
            strlcpy(connection->identity, identity, sizeof(connection->identity));
            connection->authenticated = true;
            pn_connection_open(connection->driver.connection);
            break;
        }
        case PN_SESSION_REMOTE_OPEN:
            if (!connection->authenticated || ++connection->session_count > ECHOO_MAX_SESSIONS)
            {
                connection_error(connection, "amqp:resource-limit-exceeded", "Connection authentication or session limit failed");
                break;
            }
            pn_session_set_incoming_capacity(pn_event_session(event),
                                             Min((size_t) max_buffer_bytes, (size_t) ECHOO_SESSION_INCOMING_CAP));
            pn_session_set_outgoing_window(pn_event_session(event), ECHOO_SESSION_OUTGOING_WINDOW);
            pn_session_open(pn_event_session(event));
            break;
        case PN_LINK_REMOTE_OPEN:
            if (connection->authenticated && !connection->closing_at)
                open_link(connection, pnlink);
            break;
        case PN_DELIVERY:
            if (link && connection->authenticated && !connection->closing_at)
            {
                if (pn_link_is_receiver(pnlink))
                {
                    if (batch_mode_enabled)
                        collect_incoming_delivery(connection, link, pn_event_delivery(event));
                    else
                        receive_message(connection, link, pn_event_delivery(event));
                }
                else
                {
                    if (batch_mode_enabled)
                        collect_settlement(connection, link, pn_event_delivery(event));
                    else
                        settle_message(connection, link, pn_event_delivery(event));
                }
            }
            break;
        case PN_LINK_REMOTE_CLOSE:
        case PN_LINK_REMOTE_DETACH:
            pn_link_close(pnlink);
            if (link && link->pending_batch_refs > 0)
            {
                link->closed = true;
                link->remote_detached = true;
            }
            else
            {
                if (link) free_link(connection, link);
                pn_link_free(pnlink);
            }
            break;
        case PN_SESSION_REMOTE_CLOSE:
        {
            pn_session_t *session = pn_event_session(event);
            EchooLink *item = connection->links;
            bool has_refs = false;
            while (item)
            {
                if (pn_link_session(item->link) == session && item->pending_batch_refs > 0)
                {
                    has_refs = true;
                    break;
                }
                item = item->next;
            }
            if (has_refs)
            {
                for (item = connection->links; item; item = item->next)
                    if (pn_link_session(item->link) == session)
                    {
                        item->closed = true;
                        item->remote_detached = true;
                    }
                pn_session_close(session);
                defer_session_close(connection, session);
            }
            else
            {
                item = connection->links;
                while (item)
                {
                    EchooLink *next = item->next;
                    if (pn_link_session(item->link) == session)
                        free_link(connection, item);
                    item = next;
                }
                pn_session_close(session);
                pn_session_free(session);
                if (connection->session_count > 0) --connection->session_count;
            }
            break;
        }
        case PN_CONNECTION_REMOTE_CLOSE:
            pn_connection_close(connection->driver.connection);
            connection->closing_at = now_ms();
            break;
        case PN_TRANSPORT_ERROR:
            connection->failed = true;
            break;
        default:
            break;
    }
}

static void
pump_sender(EchooConnection *connection, EchooLink *link, int64 now)
{
    EchooMessage message;
    EchooReceipt *receipt;
    int result;
    ssize_t sent;
    uint64 remote_max;
    char tag[48];
    int tag_size;
    if (link->closed || !pn_link_is_sender(link->link))
        return;
    for (receipt = link->receipts; receipt; receipt = receipt->next)
        if (now >= receipt->deadline)
        {
            link_error(link, "amqp:resource-limit-exceeded", "Delivery lease expired; reconnect to receive again");
            return;
        }
    if (now < link->next_poll || pn_link_credit(link->link) <= 0 ||
        link->inflight >= max_inflight ||
        outgoing_bytes(connection) >= (size_t) echoo_max_message_bytes ||
        total_buffered_bytes() > (size_t) max_buffer_bytes - echoo_max_message_bytes)
        return;
    result = echoo_db_claim(link->queue, connection->identity, &link->owner,
                            visibility_seconds, &message);
    if (result < 0)
    {
        link_error(link, "amqp:internal-error", "Queue claim failed");
        return;
    }
    if (!result)
    {
        link->next_poll = now + poll_interval_ms;
        if (pn_link_get_drain(link->link)) pn_link_drained(link->link);
        return;
    }
    remote_max = pn_link_remote_max_message_size(link->link);
    if (remote_max && message.size > remote_max)
    {
        free(message.body);
        link_error(link, "amqp:link:message-size-exceeded", "Stored message exceeds receiver's maximum");
        return;
    }
    receipt = alloc_receipt();
    if (!receipt)
    {
        free(message.body);
        link_error(link, "amqp:resource-limit-exceeded", "Receipt allocation failed");
        return;
    }
    tag_size = snprintf(tag, sizeof(tag), INT64_FORMAT ":" INT64_FORMAT, message.id, message.generation);
    receipt->delivery = pn_delivery(link->link, pn_dtag(tag, tag_size));
    if (!receipt->delivery)
    {
        release_receipt(receipt);
        free(message.body);
        link_error(link, "amqp:resource-limit-exceeded", "Delivery allocation failed");
        return;
    }
    receipt->id = message.id;
    receipt->generation = message.generation;
    receipt->deadline = now + (int64) visibility_seconds * 1000;
    link_append_receipt(link, receipt);
    pn_delivery_set_context(receipt->delivery, receipt);
    sent = pn_link_send(link->link, (const char *) message.body, message.size);
    free(message.body);
    if (sent < 0 || (size_t) sent != message.size)
    {
        link_error(link, "amqp:internal-error", "Message transfer could not be buffered");
        return;
    }
    pn_link_advance(link->link);
    link->next_poll = 0;
}

static bool
batch_has_activity_for_queue(const EchooBatchHost *host, const char *queue)
{
    int i;
    for (i = 0; i < host->batch.publish_count; ++i)
        if (strcmp(host->batch.publishes[i].queue, queue) == 0)
            return true;
    for (i = 0; i < host->batch.settle_count; ++i)
        if ((host->batch.settles[i].outcome == ECHOO_OUTCOME_RELEASED ||
             host->batch.settles[i].outcome == ECHOO_OUTCOME_MODIFIED) &&
            strcmp(host->batch.settles[i].queue, queue) == 0)
            return true;
    return false;
}

static void
collect_sender_claims(EchooBatchHost *host, int64 now)
{
    EchooConnection *connection;
    size_t global_buffered = total_buffered_bytes_fast();
    size_t max_buf = (size_t) max_buffer_bytes;
    size_t msg_limit = (size_t) echoo_max_message_bytes;
    bool global_ok = (max_buf >= msg_limit && global_buffered <= max_buf - msg_limit);
    int i;

    host->batch.global_bytes_budget = global_ok ? (max_buf - global_buffered) : 0;

    for (connection = connections; connection; connection = connection->next)
    {
        EchooLink *link;
        size_t conn_out;
        size_t conn_budget;
        if (connection->failed || connection->closing_at || !connection->authenticated)
            continue;
        conn_out = connection->cached_outgoing_bytes;
        conn_budget = (conn_out < msg_limit) ? (msg_limit - conn_out) : 0;
        for (link = connection->links; link; link = link->next)
        {
            int credit;
            int potential_avail;
            int max_count;
            EchooBatchClaimReq req;

            link->claim_req_idx = -1;
            if (link->closed || !pn_link_is_sender(link->link))
                continue;
            /* Receipts are appended in FIFO order with fixed visibility_seconds,
             * so link->receipts is always the earliest-expiring delivery. */
            if (link->receipts && now >= link->receipts->deadline)
            {
                link_error(link, "amqp:resource-limit-exceeded", "Delivery lease expired; reconnect to receive again");
                continue;
            }
            if (!global_ok || conn_budget == 0)
                continue;
            credit = pn_link_credit(link->link);
            if (credit <= 0)
                continue;
            potential_avail = (max_inflight - link->inflight) + link->pending_settle_count;
            if (potential_avail <= 0)
                continue;
            if (now < link->next_poll)
            {
                if (!batch_has_activity_for_queue(host, link->queue))
                    continue;
                link->next_poll = 0;
            }
            max_count = Min(credit, potential_avail);
            if (max_count > ECHOO_BATCH_MAX_CLAIM_PER_LINK)
                max_count = ECHOO_BATCH_MAX_CLAIM_PER_LINK;
            memset(&req, 0, sizeof(req));
            req.queue = link->queue;
            req.identity = connection->identity;
            req.owner = link->owner;
            req.visibility_seconds = visibility_seconds;
            req.link_inflight = link->inflight;
            req.max_inflight = max_inflight;
            req.credit = credit;
            req.max_count = max_count;
            req.max_bytes_budget = conn_budget;
            req.remote_max_bytes = pn_link_remote_max_message_size(link->link);
            batch_host_push_claim(host, connection, link, &req);
        }
    }

    /* Link each pending settle to its consumer's claim request so freed slots
     * can be reused immediately in the same transaction. */
    for (i = 0; i < host->batch.settle_count; ++i)
    {
        EchooLink *link = host->settle_meta[i].link;
        if (link && link->claim_req_idx >= 0)
            host->batch.settles[i].claim_req_idx = link->claim_req_idx;
    }
}

static void
send_claimed_delivery(EchooConnection *connection, EchooLink *link,
                      int64 id, int64 generation,
                      const unsigned char *body, size_t size,
                      bool size_exceeded, int64 now)
{
    uint64 remote_max;
    EchooReceipt *receipt;
    char tag[48];
    int tag_size;
    ssize_t sent;

    if (link->closed || connection->failed)
        return;
    remote_max = pn_link_remote_max_message_size(link->link);
    if (size_exceeded || (remote_max && size > remote_max))
    {
        link_error(link, "amqp:link:message-size-exceeded", "Stored message exceeds receiver's maximum");
        return;
    }
    receipt = alloc_receipt();
    if (!receipt)
    {
        link_error(link, "amqp:resource-limit-exceeded", "Receipt allocation failed");
        return;
    }
    tag_size = snprintf(tag, sizeof(tag), INT64_FORMAT ":" INT64_FORMAT, id, generation);
    receipt->delivery = pn_delivery(link->link, pn_dtag(tag, tag_size));
    if (!receipt->delivery)
    {
        release_receipt(receipt);
        link_error(link, "amqp:resource-limit-exceeded", "Delivery allocation failed");
        return;
    }
    receipt->id = id;
    receipt->generation = generation;
    receipt->deadline = now + (int64) visibility_seconds * 1000;
    link_append_receipt(link, receipt);
    pn_delivery_set_context(receipt->delivery, receipt);
    sent = pn_link_send(link->link, (const char *) body, size);
    if (sent < 0 || (size_t) sent != size)
    {
        link_error(link, "amqp:internal-error", "Message transfer could not be buffered");
        return;
    }
    pn_link_advance(link->link);
    link->next_poll = 0;
}

static const char *
outcome_to_str(EchooOutcome outcome)
{
    switch (outcome)
    {
        case ECHOO_OUTCOME_ACCEPTED: return "accepted";
        case ECHOO_OUTCOME_RELEASED: return "released";
        case ECHOO_OUTCOME_REJECTED: return "rejected";
        case ECHOO_OUTCOME_MODIFIED: return "modified";
        default: return "rejected";
    }
}

static void
dispatch_batch_committed(EchooBatchHost *host, int64 now)
{
    int i;

    /* 1. Dispatch settlements first so inflight counts and receipts are updated
     *    before new deliveries are appended to the same link. */
    for (i = 0; i < host->batch.settle_count; ++i)
    {
        EchooBatchSettle *s = &host->batch.settles[i];
        EchooSettleMeta *meta = &host->settle_meta[i];
        EchooLink *link = meta->link;
        EchooConnection *conn = meta->connection;
        EchooReceipt *receipt = meta->receipt;

        if (s->applied)
        {
            if (!link->closed && !conn->failed)
            {
                pn_delivery_update(meta->delivery, meta->remote_state);
                pn_delivery_settle(meta->delivery);
            }
            pn_delivery_set_context(meta->delivery, NULL);
            link_remove_receipt(link, receipt);
            release_receipt(receipt);
        }
        else
        {
            receipt->settling = false;
            if (!link->closed && !conn->failed)
                link_error(link, "amqp:precondition-failed", "Receipt expired or settlement was not committed");
        }
    }

    /* 2. Dispatch publishes (PN_ACCEPTED / PN_REJECTED) and wake non-fused queues. */
    for (i = 0; i < host->batch.publish_count; ++i)
    {
        EchooBatchPublish *p = &host->batch.publishes[i];
        EchooPubMeta *meta = &host->pub_meta[i];
        EchooLink *link = meta->link;
        EchooConnection *conn = meta->connection;

        if (p->accepted)
        {
            if (p->fused_claim_idx < 0)
                wake_empty_consumers_for_queue(p->queue);
            if (!link->closed && !conn->failed)
            {
                pn_delivery_update(meta->delivery, PN_ACCEPTED);
                pn_delivery_settle(meta->delivery);
                link->pub_refill_needed = true;
            }
        }
        else
        {
            if (!link->closed && !conn->failed)
            {
                pn_condition_t *condition = pn_disposition_condition(pn_delivery_local(meta->delivery));
                pn_condition_set_name(condition, "amqp:resource-limit-exceeded");
                pn_condition_set_description(condition, "Queue rejected the publish; retry after checking authorization and capacity");
                pn_delivery_update(meta->delivery, PN_REJECTED);
                pn_delivery_settle(meta->delivery);
                link->pub_refill_needed = true;
            }
        }
    }

    /* 3. Dispatch claimed and Publish-and-Claim fused deliveries. */
    for (i = 0; i < host->batch.claimed_count; ++i)
    {
        EchooBatchClaimedMsg *msg = &host->batch.claimed[i];
        EchooClaimMeta *cmeta = &host->claim_meta[msg->req_index];
        send_claimed_delivery(cmeta->connection, cmeta->link,
                              msg->id, msg->generation,
                              msg->body, msg->size,
                              msg->size_exceeded, now);
    }

    /* 4. Update claim link states (empty poll backoff, drain, auth failure). */
    for (i = 0; i < host->batch.claim_req_count; ++i)
    {
        EchooBatchClaimReq *req = &host->batch.claims[i];
        EchooClaimMeta *cmeta = &host->claim_meta[i];
        EchooLink *link = cmeta->link;
        EchooConnection *conn = cmeta->connection;
        if (link->closed || conn->failed)
            continue;
        if (req->auth_failed)
        {
            link_error(link, "amqp:internal-error", "Queue claim failed");
            continue;
        }
        if (req->hit_empty)
        {
            link->next_poll = now + poll_interval_ms;
            if (pn_link_get_drain(link->link))
                pn_link_drained(link->link);
        }
    }
}

static void
dispatch_batch_fallback(EchooBatchHost *host, int64 now)
{
    int total_ops = host->batch.publish_count + host->batch.settle_count + host->batch.claim_req_count;
    int i;

    /* Single-operation abort (e.g. lock_timeout 55P03 or commit-fault hook):
     * avoid re-running the exact same failing transaction a second time. */
    if (total_ops == 1 && echoo_storage_batch_supported())
    {
        if (host->batch.settle_count == 1)
        {
            EchooSettleMeta *meta = &host->settle_meta[0];
            meta->receipt->settling = false;
            if (!meta->link->closed && !meta->connection->failed)
                link_error(meta->link, "amqp:precondition-failed", "Receipt expired or settlement was not committed");
        }
        else if (host->batch.publish_count == 1)
        {
            EchooPubMeta *meta = &host->pub_meta[0];
            if (!meta->link->closed && !meta->connection->failed)
            {
                pn_condition_t *condition = pn_disposition_condition(pn_delivery_local(meta->delivery));
                pn_condition_set_name(condition, "amqp:resource-limit-exceeded");
                pn_condition_set_description(condition, "Queue rejected the publish; retry after checking authorization and capacity");
                pn_delivery_update(meta->delivery, PN_REJECTED);
                pn_delivery_settle(meta->delivery);
                meta->link->pub_refill_needed = true;
            }
        }
        else if (host->batch.claim_req_count == 1)
        {
            EchooClaimMeta *cmeta = &host->claim_meta[0];
            if (!cmeta->link->closed && !cmeta->connection->failed)
                link_error(cmeta->link, "amqp:internal-error", "Queue claim failed");
        }
        return;
    }

    /* Multi-operation batch aborted: isolate per-item using single-tx fallback. */
    for (i = 0; i < host->batch.settle_count; ++i)
    {
        EchooBatchSettle *s = &host->batch.settles[i];
        EchooSettleMeta *meta = &host->settle_meta[i];
        EchooLink *link = meta->link;
        EchooConnection *conn = meta->connection;
        EchooReceipt *receipt = meta->receipt;
        if (echoo_db_settle(s->queue, s->identity, &s->owner,
                            s->id, s->generation, outcome_to_str(s->outcome)))
        {
            if (!link->closed && !conn->failed)
            {
                pn_delivery_update(meta->delivery, meta->remote_state);
                pn_delivery_settle(meta->delivery);
            }
            pn_delivery_set_context(meta->delivery, NULL);
            link_remove_receipt(link, receipt);
            release_receipt(receipt);
        }
        else
        {
            receipt->settling = false;
            if (!link->closed && !conn->failed)
                link_error(link, "amqp:precondition-failed", "Receipt expired or settlement was not committed");
        }
    }

    for (i = 0; i < host->batch.publish_count; ++i)
    {
        EchooBatchPublish *p = &host->batch.publishes[i];
        EchooPubMeta *meta = &host->pub_meta[i];
        EchooLink *link = meta->link;
        EchooConnection *conn = meta->connection;
        if (echoo_db_publish(p->queue, p->identity, p->body, p->size))
        {
            wake_empty_consumers_for_queue(p->queue);
            if (!link->closed && !conn->failed)
            {
                pn_delivery_update(meta->delivery, PN_ACCEPTED);
                pn_delivery_settle(meta->delivery);
                link->pub_refill_needed = true;
            }
        }
        else if (!link->closed && !conn->failed)
        {
            pn_condition_t *condition = pn_disposition_condition(pn_delivery_local(meta->delivery));
            pn_condition_set_name(condition, "amqp:resource-limit-exceeded");
            pn_condition_set_description(condition, "Queue rejected the publish; retry after checking authorization and capacity");
            pn_delivery_update(meta->delivery, PN_REJECTED);
            pn_delivery_settle(meta->delivery);
            link->pub_refill_needed = true;
        }
    }

    for (i = 0; i < host->batch.claim_req_count; ++i)
    {
        EchooClaimMeta *cmeta = &host->claim_meta[i];
        EchooLink *link = cmeta->link;
        EchooConnection *conn = cmeta->connection;
        EchooMessage message;
        int res;
        if (link->closed || conn->failed || pn_link_credit(link->link) <= 0 ||
            link->inflight >= max_inflight)
            continue;
        res = echoo_db_claim(link->queue, conn->identity, &link->owner,
                             visibility_seconds, &message);
        if (res < 0)
        {
            link_error(link, "amqp:internal-error", "Queue claim failed");
        }
        else if (res == 0)
        {
            link->next_poll = now + poll_interval_ms;
            if (pn_link_get_drain(link->link))
                pn_link_drained(link->link);
        }
        else
        {
            send_claimed_delivery(conn, link, message.id, message.generation,
                                  message.body, message.size, false, now);
            free(message.body);
        }
    }
}

static void
release_batch_refs_and_deferred(EchooBatchHost *host)
{
    int i;
    EchooConnection *connection;

    for (i = 0; i < host->batch.publish_count; ++i)
    {
        --host->pub_meta[i].connection->pending_batch_refs;
        --host->pub_meta[i].link->pending_batch_refs;
    }
    for (i = 0; i < host->batch.settle_count; ++i)
    {
        --host->settle_meta[i].connection->pending_batch_refs;
        --host->settle_meta[i].link->pending_batch_refs;
        --host->settle_meta[i].link->pending_settle_count;
    }
    for (i = 0; i < host->batch.claim_req_count; ++i)
    {
        --host->claim_meta[i].connection->pending_batch_refs;
        --host->claim_meta[i].link->pending_batch_refs;
        host->claim_meta[i].link->claim_req_idx = -1;
    }

    for (connection = connections; connection; connection = connection->next)
    {
        EchooLink *link = connection->links;
        while (link)
        {
            EchooLink *next = link->next;
            if (link->remote_detached && link->pending_batch_refs == 0)
            {
                pn_link_t *pnlink = link->link;
                free_link(connection, link);
                pn_link_free(pnlink);
            }
            link = next;
        }
        for (i = 0; i < connection->deferred_session_count; ++i)
        {
            pn_session_t *session = connection->deferred_sessions[i];
            pn_session_free(session);
            if (connection->session_count > 0)
                --connection->session_count;
        }
        connection->deferred_session_count = 0;
    }
}

static void
execute_and_dispatch_batch(EchooBatchHost *host, int64 now)
{
    int i;
    if (host->batch.publish_count == 0 &&
        host->batch.settle_count == 0 &&
        host->batch.claim_req_count == 0)
        return;

    /* Bind stable publish body pointers now that pub_arena will not reallocate. */
    for (i = 0; i < host->batch.publish_count; ++i)
        host->batch.publishes[i].body = host->pub_arena + host->pub_meta[i].body_offset;

    if (echoo_db_execute_batch(&host->batch))
        dispatch_batch_committed(host, now);
    else
    {
        if (!echoo_storage_batch_supported() && batch_mode_enabled)
        {
            /* Keep serving through the SQL functions; never write columns by
             * position into a table layout this binary does not know. */
            batch_mode_enabled = false;
            ereport(WARNING, (errmsg("echoo_pgmq: native batch engine disabled; using SQL function path")));
        }
        dispatch_batch_fallback(host, now);
    }

    release_batch_refs_and_deferred(host);
    batch_host_reset(host);
}

static bool
would_block(void)
{
#ifdef WIN32
    /* PostgreSQL's pgwin32 socket wrappers map WSA errors to errno. */
#endif
    return errno == EWOULDBLOCK || errno == EAGAIN || errno == EINTR;
}

static bool
drain_connection_read(EchooConnection *connection)
{
    size_t total_read = 0;
    while (total_read < (size_t) ECHOO_READ_BUDGET_PER_TURN && !connection->failed)
    {
        pn_rwbytes_t buffer = pn_connection_driver_read_buffer(&connection->driver);
        int to_read;
        int size;
        if (!buffer.size)
            break;
        to_read = (int) Min(buffer.size, (size_t) ECHOO_READ_BUDGET_PER_TURN - total_read);
        if (to_read > ECHOO_IO_PER_TURN)
            to_read = ECHOO_IO_PER_TURN;
        size = recv(connection->socket, buffer.start, to_read, 0);
        if (size > 0)
        {
            pn_connection_driver_read_done(&connection->driver, (size_t) size);
            total_read += (size_t) size;
            if (size < to_read)
                break;
        }
        else if (size == 0)
        {
            pn_connection_driver_read_close(&connection->driver);
            break;
        }
        else
        {
            if (!would_block())
                connection->failed = true;
            break;
        }
    }
    return total_read >= (size_t) ECHOO_READ_BUDGET_PER_TURN;
}

static bool
flush_connection_write(EchooConnection *connection)
{
    size_t total_written = 0;
    while (total_written < (size_t) ECHOO_WRITE_BUDGET_PER_TURN && !connection->failed)
    {
        pn_bytes_t buffer = pn_connection_driver_write_buffer(&connection->driver);
        int to_write;
        int size;
        if (!buffer.size)
            break;
        to_write = (int) Min(buffer.size, (size_t) ECHOO_WRITE_BUDGET_PER_TURN - total_written);
        if (to_write > ECHOO_IO_PER_TURN)
            to_write = ECHOO_IO_PER_TURN;
        size = send(connection->socket, buffer.start, to_write, 0);
        if (size > 0)
        {
            pn_connection_driver_write_done(&connection->driver, (size_t) size);
            total_written += (size_t) size;
            if (size < to_write)
                break;
        }
        else if (size < 0)
        {
            if (!would_block())
                connection->failed = true;
            break;
        }
        else
        {
            break;
        }
    }
    refresh_connection_outgoing(connection);
    return total_written >= (size_t) ECHOO_WRITE_BUDGET_PER_TURN &&
           !connection->failed &&
           pn_connection_driver_write_buffer(&connection->driver).size > 0;
}

static bool
service_io(EchooConnection *connection, uint32 events)
{
    bool more = false;
    if (events & WL_SOCKET_READABLE)
        more |= drain_connection_read(connection);
    if (events & WL_SOCKET_WRITEABLE)
        more |= flush_connection_write(connection);
    return more;
}

/* AMQP is a duplex request/disposition protocol. Avoid holding small TLS
 * writes behind unacknowledged data (TCP_NODELAY is per accepted socket,
 * for both IPv4 and IPv6; it does not change machine-wide TCP settings).
 */
static bool
configure_client_socket(pgsocket socket_fd)
{
    int one = 1;
    if (!pg_set_noblock(socket_fd))
        return false;
    if (setsockopt(socket_fd, IPPROTO_TCP, TCP_NODELAY,
                   (const char *) &one, sizeof(one)) != 0)
    {
        ereport(LOG, (errmsg("echoo_pgmq: could not set TCP_NODELAY on accepted socket")));
        return false;
    }
    return true;
}

static void
accept_connections(pgsocket listener)
{
    int accepted;
    int limit = pipeline_mode_enabled ? 64 : 16;
    for (accepted = 0; accepted < limit; ++accepted)
    {
        pgsocket socket_fd = accept(listener, NULL, NULL);
        EchooConnection *connection;
        if (socket_fd == PGINVALID_SOCKET)
            return;
        if ((pipeline_mode_enabled ? echoo_io_pipeline_active_connections(io_pipeline) : connection_count) >= max_connections ||
            !configure_client_socket(socket_fd))
        {
            closesocket(socket_fd);
            continue;
        }
        if (pipeline_mode_enabled)
        {
            if (!pg_accept_pipeline_connection(socket_fd))
                closesocket(socket_fd);
            continue;
        }
        connection = calloc(1, sizeof(*connection));
        if (!connection)
        {
            closesocket(socket_fd);
            continue;
        }
        connection->socket = socket_fd;
        connection->created_at = now_ms();
        connection->wait_pos = -1;
        if (pn_connection_driver_init(&connection->driver, NULL, NULL) != 0)
        {
            closesocket(socket_fd);
            free(connection);
            continue;
        }
        pn_transport_set_server(connection->driver.transport);
        pn_transport_require_encryption(connection->driver.transport, true);
        pn_transport_set_max_frame(connection->driver.transport, ECHOO_FRAME_BYTES);
        pn_transport_set_channel_max(connection->driver.transport, ECHOO_MAX_SESSIONS - 1);
        pn_transport_set_idle_timeout(connection->driver.transport, idle_timeout_ms);
        /* TLS authenticates identity. SASL ANONYMOUS is merely a supported
         * protocol negotiation, not permission to bypass the required cert. */
        pn_sasl_allowed_mechs(pn_sasl(connection->driver.transport), "ANONYMOUS EXTERNAL");
        pn_sasl_set_allow_insecure_mechs(pn_sasl(connection->driver.transport), false);
        if (pn_ssl_init(pn_ssl(connection->driver.transport), tls_domain, NULL) != 0)
        {
            closesocket(socket_fd);
            pn_connection_driver_destroy(&connection->driver);
            free(connection);
            continue;
        }
        connection->next = connections;
        connections = connection;
        ++connection_count;
        waitset_dirty = true;
    }
}

static pgsocket
create_listener(void)
{
    struct addrinfo hints, *addresses = NULL;
    pgsocket listener;
    char service[16];
    int one = 1;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_NUMERICHOST | AI_NUMERICSERV;
    snprintf(service, sizeof(service), "%d", port);
    if (getaddrinfo(listen_address, service, &hints, &addresses) != 0 || !addresses)
        ereport(FATAL, (errmsg("echoo_pgmq.listen_address must be a numeric IPv4 or IPv6 address")));
    listener = socket(addresses->ai_family, addresses->ai_socktype, addresses->ai_protocol);
    if (listener == PGINVALID_SOCKET)
        ereport(FATAL, (errmsg("echoo_pgmq: cannot create listener socket")));
#ifndef WIN32
    setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, (const char *) &one, sizeof(one));
#else
    /* Prevent a second process from hijacking the same listening port. */
    setsockopt(listener, SOL_SOCKET, SO_EXCLUSIVEADDRUSE, (const char *) &one, sizeof(one));
#endif
    if (addresses->ai_family == AF_INET6)
        setsockopt(listener, IPPROTO_IPV6, IPV6_V6ONLY, (const char *) &one, sizeof(one));
    if (!pg_set_noblock(listener) ||
        bind(listener, addresses->ai_addr, addresses->ai_addrlen) != 0 ||
        listen(listener, max_connections) != 0)
    {
        closesocket(listener);
        freeaddrinfo(addresses);
        ereport(FATAL, (errmsg("echoo_pgmq: cannot bind listener at %s:%d", listen_address, port)));
    }
    freeaddrinfo(addresses);
    return listener;
}

static void
initialize_tls(void)
{
    if (!tls_certificate[0] || !tls_private_key[0] || !tls_ca_file[0])
        ereport(FATAL, (errmsg("echoo_pgmq: enabled listener requires TLS certificate, private key and client CA"),
                        errhint("Configure echoo_pgmq.tls_certificate, tls_private_key and tls_ca_file.")));
    tls_domain = pn_ssl_domain(PN_SSL_MODE_SERVER);
    if (!tls_domain ||
        pn_ssl_domain_set_credentials(tls_domain, tls_certificate, tls_private_key, NULL) != 0 ||
        pn_ssl_domain_set_trusted_ca_db(tls_domain, tls_ca_file) != 0 ||
        pn_ssl_domain_set_peer_authentication(tls_domain, PN_SSL_VERIFY_PEER, tls_ca_file) != 0 ||
        pn_ssl_domain_set_protocols(tls_domain, "TLSv1.2 TLSv1.3") != 0)
        ereport(FATAL, (errmsg("echoo_pgmq: mandatory mutual TLS configuration failed"),
                        errhint("Use a Proton OpenSSL build, PEM files, and a dedicated client CA. No plaintext fallback exists.")));
}

static uint32
compute_connection_wait_flags(EchooConnection *connection)
{
    uint32 flags = 0;
    if (!pn_connection_driver_read_closed(&connection->driver) &&
        !pn_connection_driver_has_event(&connection->driver) &&
        pn_connection_driver_read_buffer(&connection->driver).size)
        flags |= WL_SOCKET_READABLE;
    if (pn_connection_driver_write_buffer(&connection->driver).size)
        flags |= WL_SOCKET_WRITEABLE;
    return flags;
}

static WaitEventSet *
sync_waitset(WaitEventSet *waitset, pgsocket listener)
{
    EchooConnection *connection;

    if (!waitset)
        waitset_dirty = true;

    if (!waitset_dirty)
    {
        for (connection = connections; connection; connection = connection->next)
        {
            uint32 flags = compute_connection_wait_flags(connection);
            if ((flags == 0) != (connection->wait_pos < 0))
            {
                waitset_dirty = true;
                break;
            }
            if (flags != connection->wait_flags && connection->wait_pos >= 0)
            {
                ModifyWaitEvent(waitset, connection->wait_pos, flags, NULL);
                connection->wait_flags = flags;
            }
        }
    }

    if (waitset_dirty)
    {
        if (waitset)
            FreeWaitEventSet(waitset);
        waitset = CreateWaitEventSet(NULL, max_connections + 3);
        AddWaitEventToSet(waitset, WL_LATCH_SET, PGINVALID_SOCKET, MyLatch, NULL);
        AddWaitEventToSet(waitset, WL_EXIT_ON_PM_DEATH, PGINVALID_SOCKET, NULL, NULL);
        AddWaitEventToSet(waitset, WL_SOCKET_ACCEPT, listener, NULL, NULL);
        for (connection = connections; connection; connection = connection->next)
        {
            uint32 flags = compute_connection_wait_flags(connection);
            if (flags)
            {
                connection->wait_pos = AddWaitEventToSet(waitset, flags, connection->socket, NULL, connection);
                connection->wait_flags = flags;
            }
            else
            {
                connection->wait_pos = -1;
                connection->wait_flags = 0;
            }
        }
        waitset_dirty = false;
    }

    return waitset;
}

/* =========================================================================
 * Multi-threaded I/O Pipeline Coordinator (PG Main Thread Only)
 * ========================================================================= */

typedef struct EchooPgConn
{
    uint64 conn_id;
    int thread_idx;
    int budget_slot;
    bool closed;
    struct EchooPgConn *next;
    struct EchooPgConn *hash_next;
} EchooPgConn;

typedef struct EchooPgReceipt
{
    int64 id;
    int64 generation;
    int64 deadline;
    struct EchooPgReceipt *next;
    struct EchooPgReceipt *prev;
} EchooPgReceipt;

typedef struct EchooPgConsumer
{
    uint64 conn_id;
    uint64 link_id;
    int thread_idx;
    int budget_slot;
    char *queue;
    char identity[NAMEDATALEN];
    pg_uuid_t owner;
    uint64 remote_max_bytes;

    int64 credit_limit;
    int64 credit_consumed;
    bool draining;
    bool drain_pending;

    int inflight;
    int pending_settle_count;
    int claim_req_idx;
    int64 next_poll;
    bool closed;

    EchooPgReceipt *receipts;
    EchooPgReceipt *receipts_tail;

    struct EchooPgConsumer *next;
    struct EchooPgConsumer *hash_next;
} EchooPgConsumer;

typedef struct EchooPgPubMeta
{
    uint64 conn_id;
    uint64 link_id;
    uint64 pub_seq;
    int thread_idx;
} EchooPgPubMeta;

typedef struct EchooPgSettleMeta
{
    uint64 conn_id;
    uint64 link_id;
    int thread_idx;
    int64 msg_id;
    int64 generation;
    uint64 remote_state;
    EchooPgConsumer *consumer;
} EchooPgSettleMeta;

typedef struct EchooPgClaimMeta
{
    EchooPgConsumer *consumer;
} EchooPgClaimMeta;

typedef struct EchooPgBatchHost
{
    EchooBatch batch;
    EchooPgPubMeta *pub_meta;
    int pub_meta_cap;
    EchooPgSettleMeta *settle_meta;
    int settle_meta_cap;
    EchooPgClaimMeta *claim_meta;
    int claim_meta_cap;
} EchooPgBatchHost;

static EchooPgConn *pg_conns = NULL;
static EchooPgConn *pg_conn_buckets[ECHOO_PG_HASH_BUCKETS];
static EchooPgConsumer *pg_consumers = NULL;
static EchooPgConsumer *pg_consumer_buckets[ECHOO_PG_HASH_BUCKETS];
static EchooPgReceipt *pg_receipt_freelist = NULL;
static int pg_receipt_freelist_count = 0;
static int *pg_free_slots = NULL;
static int pg_free_slot_top = 0;
static uint64 pg_next_conn_id = 0;
static EchooIoSubmitChunk *pg_queued_head[ECHOO_IO_MAX_THREADS];
static EchooIoSubmitChunk *pg_queued_tail[ECHOO_IO_MAX_THREADS];
static EchooIoSubmitChunk *pg_recycle_head = NULL;
static EchooPgBatchHost pg_batch_host;

static EchooPgReceipt *
pg_alloc_receipt(void)
{
    EchooPgReceipt *r;
    if (pg_receipt_freelist)
    {
        r = pg_receipt_freelist;
        pg_receipt_freelist = r->next;
        --pg_receipt_freelist_count;
        memset(r, 0, sizeof(*r));
        return r;
    }
    return calloc(1, sizeof(*r));
}

static void
pg_release_receipt(EchooPgReceipt *r)
{
    if (!r)
        return;
    if (pg_receipt_freelist_count < ECHOO_RECEIPT_POOL_MAX)
    {
        r->next = pg_receipt_freelist;
        pg_receipt_freelist = r;
        ++pg_receipt_freelist_count;
    }
    else
    {
        free(r);
    }
}

static void
pg_drain_receipt_pool(void)
{
    while (pg_receipt_freelist)
    {
        EchooPgReceipt *next = pg_receipt_freelist->next;
        free(pg_receipt_freelist);
        pg_receipt_freelist = next;
    }
    pg_receipt_freelist_count = 0;
}

static void
pg_consumer_append_receipt(EchooPgConsumer *c, int64 id, int64 generation, int64 deadline)
{
    EchooPgReceipt *r = pg_alloc_receipt();
    if (!r)
        return;
    r->id = id;
    r->generation = generation;
    r->deadline = deadline;
    r->prev = c->receipts_tail;
    r->next = NULL;
    if (c->receipts_tail)
        c->receipts_tail->next = r;
    else
        c->receipts = r;
    c->receipts_tail = r;
    ++c->inflight;
}

static void
pg_consumer_remove_receipt(EchooPgConsumer *c, int64 id, int64 generation)
{
    EchooPgReceipt *r = c->receipts;
    while (r)
    {
        if (r->id == id && r->generation == generation)
        {
            if (r->prev)
                r->prev->next = r->next;
            else
                c->receipts = r->next;
            if (r->next)
                r->next->prev = r->prev;
            else
                c->receipts_tail = r->prev;
            r->prev = NULL;
            r->next = NULL;
            if (c->inflight > 0)
                --c->inflight;
            pg_release_receipt(r);
            return;
        }
        r = r->next;
    }
}

static EchooPgConn *
pg_conn_lookup(uint64 conn_id)
{
    size_t bucket = (size_t) (conn_id & (ECHOO_PG_HASH_BUCKETS - 1));
    EchooPgConn *c = pg_conn_buckets[bucket];
    while (c)
    {
        if (c->conn_id == conn_id)
            return c;
        c = c->hash_next;
    }
    return NULL;
}

static void
pg_conn_insert(EchooPgConn *conn)
{
    size_t bucket = (size_t) (conn->conn_id & (ECHOO_PG_HASH_BUCKETS - 1));
    conn->next = pg_conns;
    pg_conns = conn;
    conn->hash_next = pg_conn_buckets[bucket];
    pg_conn_buckets[bucket] = conn;
}

static EchooPgConsumer *
pg_consumer_lookup(uint64 link_id)
{
    size_t bucket = (size_t) (link_id & (ECHOO_PG_HASH_BUCKETS - 1));
    EchooPgConsumer *c = pg_consumer_buckets[bucket];
    while (c)
    {
        if (c->link_id == link_id)
            return c;
        c = c->hash_next;
    }
    return NULL;
}

static void
pg_consumer_insert(EchooPgConsumer *consumer)
{
    size_t bucket = (size_t) (consumer->link_id & (ECHOO_PG_HASH_BUCKETS - 1));
    consumer->next = pg_consumers;
    pg_consumers = consumer;
    consumer->hash_next = pg_consumer_buckets[bucket];
    pg_consumer_buckets[bucket] = consumer;
}

static void
pg_free_consumer(EchooPgConsumer *c)
{
    EchooPgReceipt *r = c->receipts;
    while (r)
    {
        EchooPgReceipt *next = r->next;
        pg_release_receipt(r);
        r = next;
    }
    free(c->queue);
    free(c);
}

static void
pg_prune_closed_entities(void)
{
    EchooPgConsumer **ccur = &pg_consumers;
    EchooPgConn **kcur = &pg_conns;

    while (*ccur)
    {
        EchooPgConsumer *c = *ccur;
        if (c->closed)
        {
            size_t bucket = (size_t) (c->link_id & (ECHOO_PG_HASH_BUCKETS - 1));
            EchooPgConsumer **hcur = &pg_consumer_buckets[bucket];
            while (*hcur && *hcur != c)
                hcur = &(*hcur)->hash_next;
            if (*hcur)
                *hcur = c->hash_next;
            *ccur = c->next;
            pg_free_consumer(c);
            continue;
        }
        ccur = &c->next;
    }

    while (*kcur)
    {
        EchooPgConn *conn = *kcur;
        if (conn->closed)
        {
            size_t bucket = (size_t) (conn->conn_id & (ECHOO_PG_HASH_BUCKETS - 1));
            EchooPgConn **hcur = &pg_conn_buckets[bucket];
            while (*hcur && *hcur != conn)
                hcur = &(*hcur)->hash_next;
            if (*hcur)
                *hcur = conn->hash_next;
            *kcur = conn->next;
            if (conn->budget_slot >= 0)
                pg_free_slots[pg_free_slot_top++] = conn->budget_slot;
            free(conn);
            continue;
        }
        kcur = &conn->next;
    }
}

static bool
pg_accept_pipeline_connection(pgsocket socket_fd)
{
    EchooPgConn *pg_conn;
    int budget_slot;
    uint64 conn_id;
    int thread_idx;

    if (pg_free_slot_top <= 0)
        return false;
    pg_conn = calloc(1, sizeof(*pg_conn));
    if (!pg_conn)
        return false;
    budget_slot = pg_free_slots[--pg_free_slot_top];
    echoo_io_pipeline_reset_conn_slot(io_pipeline, budget_slot);
    conn_id = ++pg_next_conn_id;
    thread_idx = echoo_io_pipeline_accept(io_pipeline, (echoo_socket_t) socket_fd,
                                          conn_id, budget_slot);
    if (thread_idx < 0)
    {
        pg_free_slots[pg_free_slot_top++] = budget_slot;
        free(pg_conn);
        return false;
    }
    pg_conn->conn_id = conn_id;
    pg_conn->thread_idx = thread_idx;
    pg_conn->budget_slot = budget_slot;
    pg_conn_insert(pg_conn);
    return true;
}

static EchooIoReplyChunk *
pg_ensure_reply_chunk(EchooIoReplyChunk **replies, int thread_idx)
{
    if (!replies[thread_idx])
        replies[thread_idx] = echoo_io_pipeline_acquire_reply(io_pipeline, thread_idx);
    return replies[thread_idx];
}

static void
pg_flush_replies(EchooIoReplyChunk **replies, int num_threads)
{
    int t;
    for (t = 0; t < num_threads; ++t)
    {
        if (replies[t])
        {
            echoo_io_pipeline_send_reply(io_pipeline, replies[t]);
            replies[t] = NULL;
        }
    }
}

static void
pg_batch_host_init(EchooPgBatchHost *host)
{
    memset(host, 0, sizeof(*host));
    echoo_batch_init(&host->batch);
}

static void
pg_batch_host_free(EchooPgBatchHost *host)
{
    free(host->pub_meta);
    free(host->settle_meta);
    free(host->claim_meta);
    echoo_batch_free(&host->batch);
    memset(host, 0, sizeof(*host));
}

static bool
pg_batch_host_push_pub(EchooPgBatchHost *host, EchooIoSubmitChunk *chunk,
                       const EchooIoPubReq *req)
{
    EchooBatchPublish item;
    int idx = host->batch.publish_count;
    if (idx >= host->pub_meta_cap)
    {
        int new_cap = host->pub_meta_cap ? host->pub_meta_cap * 2 : 128;
        EchooPgPubMeta *grown = realloc(host->pub_meta, sizeof(*grown) * (size_t) new_cap);
        if (!grown)
            return false;
        host->pub_meta = grown;
        host->pub_meta_cap = new_cap;
    }
    memset(&item, 0, sizeof(item));
    item.queue = chunk->str_arena + req->queue_offset;
    item.identity = chunk->str_arena + req->identity_offset;
    item.body = chunk->body_arena + req->body_offset;
    item.size = req->body_size;
    item.fused_claim_idx = -1;
    if (!echoo_batch_add_publish(&host->batch, &item))
        return false;
    host->pub_meta[idx].conn_id = req->conn_id;
    host->pub_meta[idx].link_id = req->link_id;
    host->pub_meta[idx].pub_seq = req->pub_seq;
    host->pub_meta[idx].thread_idx = chunk->thread_idx;
    return true;
}

static bool
pg_batch_host_push_settle(EchooPgBatchHost *host, EchooIoSubmitChunk *chunk,
                          const EchooIoSettleReq *req)
{
    EchooBatchSettle item;
    EchooPgConsumer *consumer;
    int idx = host->batch.settle_count;
    if (idx >= host->settle_meta_cap)
    {
        int new_cap = host->settle_meta_cap ? host->settle_meta_cap * 2 : 128;
        EchooPgSettleMeta *grown = realloc(host->settle_meta, sizeof(*grown) * (size_t) new_cap);
        if (!grown)
            return false;
        host->settle_meta = grown;
        host->settle_meta_cap = new_cap;
    }
    memset(&item, 0, sizeof(item));
    item.queue = chunk->str_arena + req->queue_offset;
    item.identity = chunk->str_arena + req->identity_offset;
    memcpy(item.owner.data, req->owner.data, UUID_LEN);
    item.id = (int64) req->msg_id;
    item.generation = (int64) req->generation;
    item.outcome = (EchooOutcome) req->outcome;
    item.claim_req_idx = -1;
    if (!echoo_batch_add_settle(&host->batch, &item))
        return false;
    consumer = pg_consumer_lookup(req->link_id);
    host->settle_meta[idx].conn_id = req->conn_id;
    host->settle_meta[idx].link_id = req->link_id;
    host->settle_meta[idx].thread_idx = chunk->thread_idx;
    host->settle_meta[idx].msg_id = (int64) req->msg_id;
    host->settle_meta[idx].generation = (int64) req->generation;
    host->settle_meta[idx].remote_state = (uint64) req->remote_state;
    host->settle_meta[idx].consumer = consumer;
    if (consumer && !consumer->closed)
        ++consumer->pending_settle_count;
    return true;
}

static int
pg_batch_host_push_claim(EchooPgBatchHost *host, EchooPgConsumer *consumer,
                         const EchooBatchClaimReq *req)
{
    int idx;
    if (host->batch.claim_req_count >= host->claim_meta_cap)
    {
        int new_cap = host->claim_meta_cap ? host->claim_meta_cap * 2 : 64;
        /* malloc + copy instead of realloc: GCC's -fanalyzer (security.yml)
         * mis-tracks realloc on this path and reports a false leak. */
        EchooPgClaimMeta *grown = malloc(sizeof(*grown) * (size_t) new_cap);
        if (!grown)
            return -1;
        if (host->claim_meta)
        {
            memcpy(grown, host->claim_meta, sizeof(*grown) * (size_t) host->claim_meta_cap);
            free(host->claim_meta);
        }
        host->claim_meta = grown;
        host->claim_meta_cap = new_cap;
    }
    idx = echoo_batch_add_claim(&host->batch, req);
    if (idx < 0)
        return -1;
    host->claim_meta[idx].consumer = consumer;
    consumer->claim_req_idx = idx;
    return idx;
}

static bool
pg_batch_has_activity_for_queue(const EchooPgBatchHost *host, const char *queue)
{
    int i;
    for (i = 0; i < host->batch.publish_count; ++i)
        if (strcmp(host->batch.publishes[i].queue, queue) == 0)
            return true;
    for (i = 0; i < host->batch.settle_count; ++i)
        if ((host->batch.settles[i].outcome == ECHOO_OUTCOME_RELEASED ||
             host->batch.settles[i].outcome == ECHOO_OUTCOME_MODIFIED) &&
            strcmp(host->batch.settles[i].queue, queue) == 0)
            return true;
    return false;
}

static void
pg_wake_empty_consumers_for_queue(const char *queue)
{
    EchooPgConsumer *c;
    for (c = pg_consumers; c; c = c->next)
        if (!c->closed && c->next_poll != 0 && strcmp(c->queue, queue) == 0)
            c->next_poll = 0;
}

static void
pg_pop_all_submits(int num_threads)
{
    int t;
    for (t = 0; t < num_threads; ++t)
    {
        EchooIoSubmitChunk *list = echoo_io_pipeline_pop_submits(io_pipeline, t);
        EchooIoSubmitChunk *tail;
        if (!list)
            continue;
        tail = list;
        while (tail->next)
            tail = tail->next;
        if (pg_queued_tail[t])
            pg_queued_tail[t]->next = list;
        else
            pg_queued_head[t] = list;
        pg_queued_tail[t] = tail;
    }
}

static void
pg_process_all_ctrls(int num_threads)
{
    EchooIoReplyChunk *auth_replies[ECHOO_IO_MAX_THREADS];
    int t;

    memset(auth_replies, 0, sizeof(auth_replies));

    for (t = 0; t < num_threads; ++t)
    {
        EchooIoSubmitChunk *chunk;
        for (chunk = pg_queued_head[t]; chunk; chunk = chunk->next)
        {
            while (chunk->ctrl_cursor < chunk->ctrl_count)
            {
                const EchooIoCtrlEvent *ev = &chunk->ctrls[chunk->ctrl_cursor++];
                switch (ev->kind)
                {
                    case ECHOO_IO_CTRL_AUTH_REQ:
                    {
                        const char *queue = chunk->str_arena + ev->queue_offset;
                        const char *identity = chunk->str_arena + ev->identity_offset;
                        EchooPgConn *conn = pg_conn_lookup(ev->conn_id);
                        bool ok = false;
                        EchooIoReplyItem reply;
                        EchooIoReplyChunk *rc;

                        memset(&reply, 0, sizeof(reply));
                        reply.kind = ECHOO_IO_REPLY_AUTH;
                        reply.conn_id = ev->conn_id;
                        reply.link_id = ev->link_id;

                        if (conn && !conn->closed &&
                            echoo_db_authorize(queue, identity, ev->publishing))
                        {
                            pg_uuid_t owner;
                            if (pg_strong_random(owner.data, UUID_LEN))
                            {
                                owner.data[6] = (owner.data[6] & 0x0f) | 0x40;
                                owner.data[8] = (owner.data[8] & 0x3f) | 0x80;
                                memcpy(reply.owner.data, owner.data, UUID_LEN);
                                ok = true;

                                if (!ev->publishing)
                                {
                                    EchooPgConsumer *c = calloc(1, sizeof(*c));
                                    if (c)
                                        c->queue = strdup(queue);
                                    if (c && c->queue)
                                    {
                                        c->conn_id = ev->conn_id;
                                        c->link_id = ev->link_id;
                                        c->thread_idx = t;
                                        c->budget_slot = conn->budget_slot;
                                        strlcpy(c->identity, identity, sizeof(c->identity));
                                        c->owner = owner;
                                        c->remote_max_bytes = ev->remote_max_bytes;
                                        c->claim_req_idx = -1;
                                        pg_consumer_insert(c);
                                    }
                                    else
                                    {
                                        if (c)
                                        {
                                            free(c->queue);
                                            free(c);
                                        }
                                        ok = false;
                                    }
                                }
                            }
                        }
                        reply.ok = ok;
                        rc = pg_ensure_reply_chunk(auth_replies, t);
                        if (rc)
                            (void) echoo_io_reply_push(rc, &reply, NULL, 0);
                        break;
                    }

                    case ECHOO_IO_CTRL_CREDIT_UPDATE:
                    {
                        EchooPgConsumer *c = pg_consumer_lookup(ev->link_id);
                        if (c && !c->closed)
                        {
                            c->credit_limit = (int64) ev->credit_limit;
                            c->draining = ev->draining;
                            if (ev->draining)
                                c->next_poll = 0;
                        }
                        break;
                    }

                    case ECHOO_IO_CTRL_DRAIN_ACK:
                    {
                        EchooPgConsumer *c = pg_consumer_lookup(ev->link_id);
                        if (c && !c->closed)
                        {
                            c->credit_consumed += (int64) ev->drained_delta;
                            c->credit_limit = (int64) ev->credit_limit;
                            c->draining = ev->draining;
                            c->drain_pending = false;
                        }
                        break;
                    }

                    case ECHOO_IO_CTRL_LINK_CLOSED:
                    {
                        EchooPgConsumer *c = pg_consumer_lookup(ev->link_id);
                        if (c)
                            c->closed = true;
                        break;
                    }

                    case ECHOO_IO_CTRL_CONN_CLOSED:
                    {
                        EchooPgConn *conn = pg_conn_lookup(ev->conn_id);
                        EchooPgConsumer *c;
                        for (c = pg_consumers; c; c = c->next)
                            if (c->conn_id == ev->conn_id)
                                c->closed = true;
                        if (conn)
                            conn->closed = true;
                        break;
                    }

                    case ECHOO_IO_CTRL_CONN_UNPAUSED:
                        break;

                    default:
                        break;
                }
            }
        }
    }

    /* Flush AUTH responses immediately without waiting for data batch fsync. */
    pg_flush_replies(auth_replies, num_threads);
}

static bool
pg_collect_submits_into_batch(EchooPgBatchHost *host, int num_threads)
{
    int pass;
    int t;
    bool has_more = false;
    int fair_pub_share = Max(1, ECHOO_BATCH_MAX_PUBS / num_threads);
    int fair_settle_share = Max(1, ECHOO_BATCH_MAX_SETTLES / num_threads);

    /* Pass 0: give each thread a fair share; Pass 1: fill remaining headroom. */
    for (pass = 0; pass < 2; ++pass)
    {
        for (t = 0; t < num_threads; ++t)
        {
            int taken_pubs = 0;
            int taken_settles = 0;
            int pub_cap = (pass == 0) ? fair_pub_share : ECHOO_BATCH_MAX_PUBS;
            int settle_cap = (pass == 0) ? fair_settle_share : ECHOO_BATCH_MAX_SETTLES;

            while (pg_queued_head[t])
            {
                EchooIoSubmitChunk *chunk = pg_queued_head[t];

                while (chunk->settle_cursor < chunk->settle_count &&
                       taken_settles < settle_cap &&
                       host->batch.settle_count < ECHOO_BATCH_MAX_SETTLES)
                {
                    if (!pg_batch_host_push_settle(host, chunk,
                                                   &chunk->settles[chunk->settle_cursor]))
                        break;
                    ++chunk->settle_cursor;
                    ++taken_settles;
                }

                while (chunk->pub_cursor < chunk->pub_count &&
                       taken_pubs < pub_cap &&
                       host->batch.publish_count < ECHOO_BATCH_MAX_PUBS)
                {
                    if (!pg_batch_host_push_pub(host, chunk,
                                                &chunk->pubs[chunk->pub_cursor]))
                        break;
                    ++chunk->pub_cursor;
                    ++taken_pubs;
                }

                if (chunk->ctrl_cursor >= chunk->ctrl_count &&
                    chunk->pub_cursor >= chunk->pub_count &&
                    chunk->settle_cursor >= chunk->settle_count)
                {
                    pg_queued_head[t] = chunk->next;
                    if (!pg_queued_head[t])
                        pg_queued_tail[t] = NULL;
                    chunk->next = pg_recycle_head;
                    pg_recycle_head = chunk;
                }
                else
                {
                    break;
                }
            }
        }
    }

    for (t = 0; t < num_threads; ++t)
    {
        if (pg_queued_head[t])
        {
            has_more = true;
            break;
        }
    }
    return has_more;
}

static void
pg_collect_sender_claims(EchooPgBatchHost *host, EchooIoReplyChunk **replies, int64 now)
{
    EchooPgConsumer *c;
    size_t global_buffered = echoo_io_pipeline_total_buffered_bytes(io_pipeline);
    size_t max_buf = (size_t) max_buffer_bytes;
    size_t msg_limit = (size_t) echoo_max_message_bytes;
    bool global_ok = (max_buf >= msg_limit && global_buffered <= max_buf - msg_limit);
    int i;

    host->batch.global_bytes_budget = global_ok ? (max_buf - global_buffered) : 0;

    for (c = pg_consumers; c; c = c->next)
    {
        int64 avail_credit;
        int potential_avail;
        int max_count;
        size_t conn_out;
        size_t conn_budget;
        EchooBatchClaimReq req;

        c->claim_req_idx = -1;
        if (c->closed || c->drain_pending)
            continue;

        if (c->receipts && now >= c->receipts->deadline)
        {
            EchooIoReplyItem err;
            EchooIoReplyChunk *rc = pg_ensure_reply_chunk(replies, c->thread_idx);
            c->closed = true;
            memset(&err, 0, sizeof(err));
            err.kind = ECHOO_IO_REPLY_LINK_ERROR;
            err.conn_id = c->conn_id;
            err.link_id = c->link_id;
            err.error_code = ECHOO_IO_LINK_ERR_LEASE_EXPIRED;
            if (rc)
                (void) echoo_io_reply_push(rc, &err, NULL, 0);
            continue;
        }

        if (!global_ok)
            continue;
        conn_out = echoo_io_pipeline_conn_outgoing_bytes(io_pipeline, c->budget_slot);
        conn_budget = (conn_out < msg_limit) ? (msg_limit - conn_out) : 0;
        if (conn_budget == 0)
            continue;

        avail_credit = c->credit_limit - c->credit_consumed;
        if (avail_credit <= 0)
            continue;
        potential_avail = (max_inflight - c->inflight) + c->pending_settle_count;
        if (potential_avail <= 0)
            continue;

        if (now < c->next_poll)
        {
            if (!pg_batch_has_activity_for_queue(host, c->queue))
                continue;
            c->next_poll = 0;
        }

        max_count = (avail_credit > (int64) potential_avail) ? potential_avail : (int) avail_credit;
        if (max_count > ECHOO_BATCH_MAX_CLAIM_PER_LINK)
            max_count = ECHOO_BATCH_MAX_CLAIM_PER_LINK;

        memset(&req, 0, sizeof(req));
        req.queue = c->queue;
        req.identity = c->identity;
        req.owner = c->owner;
        req.visibility_seconds = visibility_seconds;
        req.link_inflight = c->inflight;
        req.max_inflight = max_inflight;
        req.credit = (avail_credit > INT_MAX) ? INT_MAX : (int) avail_credit;
        req.max_count = max_count;
        req.max_bytes_budget = conn_budget;
        req.remote_max_bytes = c->remote_max_bytes;
        (void) pg_batch_host_push_claim(host, c, &req);
    }

    for (i = 0; i < host->batch.settle_count; ++i)
    {
        EchooPgConsumer *sc = host->settle_meta[i].consumer;
        if (sc && !sc->closed && sc->claim_req_idx >= 0)
            host->batch.settles[i].claim_req_idx = sc->claim_req_idx;
    }
}

static void
pg_dispatch_batch_committed(EchooPgBatchHost *host, EchooIoReplyChunk **replies, int64 now)
{
    int i;

    /* 1. Dispatch settlements first. */
    for (i = 0; i < host->batch.settle_count; ++i)
    {
        EchooBatchSettle *s = &host->batch.settles[i];
        EchooPgSettleMeta *meta = &host->settle_meta[i];
        EchooPgConsumer *c = meta->consumer;
        EchooIoReplyItem reply;
        EchooIoReplyChunk *rc = pg_ensure_reply_chunk(replies, meta->thread_idx);

        if (s->applied)
        {
            if (c)
                pg_consumer_remove_receipt(c, meta->msg_id, meta->generation);
        }
        else if (c)
        {
            c->closed = true;
        }

        memset(&reply, 0, sizeof(reply));
        reply.kind = ECHOO_IO_REPLY_SETTLE;
        reply.conn_id = meta->conn_id;
        reply.link_id = meta->link_id;
        reply.msg_id = meta->msg_id;
        reply.generation = meta->generation;
        reply.remote_state = meta->remote_state;
        reply.ok = s->applied;
        if (rc)
            (void) echoo_io_reply_push(rc, &reply, NULL, 0);
    }

    /* 2. Dispatch publishes (PN_ACCEPTED / PN_REJECTED) and wake non-fused queues. */
    {
        const char *last_q = NULL;
        bool last_has_cons = false;

        for (i = 0; i < host->batch.publish_count; ++i)
        {
            EchooBatchPublish *p = &host->batch.publishes[i];
            EchooPgPubMeta *meta = &host->pub_meta[i];
            EchooIoReplyItem reply;
            EchooIoReplyChunk *rc = pg_ensure_reply_chunk(replies, meta->thread_idx);
            uint8 fb = ECHOO_IO_PUB_FB_NO_CONSUMER;

            if (p->accepted)
            {
                if (p->fused_claim_idx >= 0)
                {
                    fb = ECHOO_IO_PUB_FB_FUSED;
                }
                else
                {
                    pg_wake_empty_consumers_for_queue(p->queue);
                    if (!last_q || strcmp(last_q, p->queue) != 0)
                    {
                        EchooPgConsumer *qc;
                        last_q = p->queue;
                        last_has_cons = false;
                        for (qc = pg_consumers; qc; qc = qc->next)
                        {
                            if (!qc->closed && strcmp(qc->queue, p->queue) == 0)
                            {
                                last_has_cons = true;
                                break;
                            }
                        }
                    }
                    fb = last_has_cons ? ECHOO_IO_PUB_FB_UNFUSED : ECHOO_IO_PUB_FB_NO_CONSUMER;
                }
            }

            memset(&reply, 0, sizeof(reply));
            reply.kind = ECHOO_IO_REPLY_PUB;
            reply.conn_id = meta->conn_id;
            reply.link_id = meta->link_id;
            reply.pub_seq = meta->pub_seq;
            reply.ok = p->accepted;
            reply.pub_feedback = fb;
            if (rc)
                (void) echoo_io_reply_push(rc, &reply, NULL, 0);
        }
    }

    /* 3. Dispatch claimed and Publish-and-Claim fused deliveries. */
    for (i = 0; i < host->batch.claimed_count; ++i)
    {
        EchooBatchClaimedMsg *msg = &host->batch.claimed[i];
        EchooPgConsumer *c = host->claim_meta[msg->req_index].consumer;
        EchooIoReplyItem reply;
        EchooIoReplyChunk *rc;

        if (!c || c->closed)
            continue;

        rc = pg_ensure_reply_chunk(replies, c->thread_idx);
        memset(&reply, 0, sizeof(reply));
        reply.kind = ECHOO_IO_REPLY_CLAIM;
        reply.conn_id = c->conn_id;
        reply.link_id = c->link_id;
        reply.msg_id = msg->id;
        reply.generation = msg->generation;
        reply.body_size = msg->size;
        reply.size_exceeded = msg->size_exceeded;

        if (msg->size_exceeded || (c->remote_max_bytes && msg->size > c->remote_max_bytes))
        {
            reply.size_exceeded = true;
            c->closed = true;
            if (rc)
                (void) echoo_io_reply_push(rc, &reply, NULL, 0);
            continue;
        }

        if (rc && echoo_io_reply_push(rc, &reply, msg->body, msg->size))
        {
            echoo_io_pipeline_add_in_transit_out(io_pipeline, c->budget_slot, msg->size);
            c->credit_consumed += 1;
            c->next_poll = 0;
            pg_consumer_append_receipt(c, msg->id, msg->generation,
                                       now + (int64) visibility_seconds * 1000);
        }
    }

    /* 4. Update claim link states (empty backoff, drain, auth failure). */
    for (i = 0; i < host->batch.claim_req_count; ++i)
    {
        EchooBatchClaimReq *req = &host->batch.claims[i];
        EchooPgConsumer *c = host->claim_meta[i].consumer;
        if (!c || c->closed)
            continue;
        if (req->auth_failed)
        {
            EchooIoReplyItem err;
            EchooIoReplyChunk *rc = pg_ensure_reply_chunk(replies, c->thread_idx);
            c->closed = true;
            memset(&err, 0, sizeof(err));
            err.kind = ECHOO_IO_REPLY_LINK_ERROR;
            err.conn_id = c->conn_id;
            err.link_id = c->link_id;
            err.error_code = ECHOO_IO_LINK_ERR_CLAIM_FAILED;
            if (rc)
                (void) echoo_io_reply_push(rc, &err, NULL, 0);
            continue;
        }
        if (req->hit_empty)
        {
            c->next_poll = now + poll_interval_ms;
            if (c->draining)
            {
                EchooIoReplyItem dr;
                EchooIoReplyChunk *rc = pg_ensure_reply_chunk(replies, c->thread_idx);
                c->drain_pending = true;
                memset(&dr, 0, sizeof(dr));
                dr.kind = ECHOO_IO_REPLY_DRAIN;
                dr.conn_id = c->conn_id;
                dr.link_id = c->link_id;
                if (rc)
                    (void) echoo_io_reply_push(rc, &dr, NULL, 0);
            }
        }
    }
}

static void
pg_dispatch_batch_fallback(EchooPgBatchHost *host, EchooIoReplyChunk **replies, int64 now)
{
    int total_ops = host->batch.publish_count + host->batch.settle_count + host->batch.claim_req_count;
    int i;

    /* Single-operation abort (e.g. 55P03 lock_timeout or commit-fault hook):
     * avoid re-running the exact same failing transaction a second time. */
    if (total_ops == 1 && batch_mode_enabled && echoo_storage_batch_supported())
    {
        if (host->batch.settle_count == 1)
        {
            EchooPgSettleMeta *meta = &host->settle_meta[0];
            EchooIoReplyItem reply;
            EchooIoReplyChunk *rc = pg_ensure_reply_chunk(replies, meta->thread_idx);
            if (meta->consumer)
                meta->consumer->closed = true;
            memset(&reply, 0, sizeof(reply));
            reply.kind = ECHOO_IO_REPLY_SETTLE;
            reply.conn_id = meta->conn_id;
            reply.link_id = meta->link_id;
            reply.msg_id = meta->msg_id;
            reply.generation = meta->generation;
            reply.remote_state = meta->remote_state;
            reply.ok = false;
            if (rc)
                (void) echoo_io_reply_push(rc, &reply, NULL, 0);
        }
        else if (host->batch.publish_count == 1)
        {
            EchooPgPubMeta *meta = &host->pub_meta[0];
            EchooIoReplyItem reply;
            EchooIoReplyChunk *rc = pg_ensure_reply_chunk(replies, meta->thread_idx);
            memset(&reply, 0, sizeof(reply));
            reply.kind = ECHOO_IO_REPLY_PUB;
            reply.conn_id = meta->conn_id;
            reply.link_id = meta->link_id;
            reply.pub_seq = meta->pub_seq;
            reply.ok = false;
            if (rc)
                (void) echoo_io_reply_push(rc, &reply, NULL, 0);
        }
        else if (host->batch.claim_req_count == 1)
        {
            EchooPgConsumer *c = host->claim_meta[0].consumer;
            if (c)
            {
                EchooIoReplyItem err;
                EchooIoReplyChunk *rc = pg_ensure_reply_chunk(replies, c->thread_idx);
                c->closed = true;
                memset(&err, 0, sizeof(err));
                err.kind = ECHOO_IO_REPLY_LINK_ERROR;
                err.conn_id = c->conn_id;
                err.link_id = c->link_id;
                err.error_code = ECHOO_IO_LINK_ERR_CLAIM_FAILED;
                if (rc)
                    (void) echoo_io_reply_push(rc, &err, NULL, 0);
            }
        }
        return;
    }

    /* Multi-operation batch aborted: isolate per-item via single-tx fallback. */
    for (i = 0; i < host->batch.settle_count; ++i)
    {
        EchooBatchSettle *s = &host->batch.settles[i];
        EchooPgSettleMeta *meta = &host->settle_meta[i];
        EchooPgConsumer *c = meta->consumer;
        EchooIoReplyItem reply;
        EchooIoReplyChunk *rc = pg_ensure_reply_chunk(replies, meta->thread_idx);
        bool ok = echoo_db_settle(s->queue, s->identity, &s->owner,
                                  s->id, s->generation, outcome_to_str(s->outcome));
        if (ok)
        {
            if (c)
                pg_consumer_remove_receipt(c, meta->msg_id, meta->generation);
        }
        else if (c)
        {
            c->closed = true;
        }
        memset(&reply, 0, sizeof(reply));
        reply.kind = ECHOO_IO_REPLY_SETTLE;
        reply.conn_id = meta->conn_id;
        reply.link_id = meta->link_id;
        reply.msg_id = meta->msg_id;
        reply.generation = meta->generation;
        reply.remote_state = meta->remote_state;
        reply.ok = ok;
        if (rc)
            (void) echoo_io_reply_push(rc, &reply, NULL, 0);
    }

    for (i = 0; i < host->batch.publish_count; ++i)
    {
        EchooBatchPublish *p = &host->batch.publishes[i];
        EchooPgPubMeta *meta = &host->pub_meta[i];
        EchooIoReplyItem reply;
        EchooIoReplyChunk *rc = pg_ensure_reply_chunk(replies, meta->thread_idx);
        bool ok = echoo_db_publish(p->queue, p->identity, p->body, p->size);
        if (ok)
            pg_wake_empty_consumers_for_queue(p->queue);
        memset(&reply, 0, sizeof(reply));
        reply.kind = ECHOO_IO_REPLY_PUB;
        reply.conn_id = meta->conn_id;
        reply.link_id = meta->link_id;
        reply.pub_seq = meta->pub_seq;
        reply.ok = ok;
        if (rc)
            (void) echoo_io_reply_push(rc, &reply, NULL, 0);
    }

    for (i = 0; i < host->batch.claim_req_count; ++i)
    {
        EchooPgConsumer *c = host->claim_meta[i].consumer;
        EchooMessage message;
        int res;
        if (!c || c->closed || c->drain_pending ||
            (c->credit_limit - c->credit_consumed) <= 0 ||
            c->inflight >= max_inflight)
            continue;
        res = echoo_db_claim(c->queue, c->identity, &c->owner, visibility_seconds, &message);
        if (res < 0)
        {
            EchooIoReplyItem err;
            EchooIoReplyChunk *rc = pg_ensure_reply_chunk(replies, c->thread_idx);
            c->closed = true;
            memset(&err, 0, sizeof(err));
            err.kind = ECHOO_IO_REPLY_LINK_ERROR;
            err.conn_id = c->conn_id;
            err.link_id = c->link_id;
            err.error_code = ECHOO_IO_LINK_ERR_CLAIM_FAILED;
            if (rc)
                (void) echoo_io_reply_push(rc, &err, NULL, 0);
        }
        else if (res == 0)
        {
            c->next_poll = now + poll_interval_ms;
            if (c->draining)
            {
                EchooIoReplyItem dr;
                EchooIoReplyChunk *rc = pg_ensure_reply_chunk(replies, c->thread_idx);
                c->drain_pending = true;
                memset(&dr, 0, sizeof(dr));
                dr.kind = ECHOO_IO_REPLY_DRAIN;
                dr.conn_id = c->conn_id;
                dr.link_id = c->link_id;
                if (rc)
                    (void) echoo_io_reply_push(rc, &dr, NULL, 0);
            }
        }
        else
        {
            EchooIoReplyItem reply;
            EchooIoReplyChunk *rc = pg_ensure_reply_chunk(replies, c->thread_idx);
            memset(&reply, 0, sizeof(reply));
            reply.kind = ECHOO_IO_REPLY_CLAIM;
            reply.conn_id = c->conn_id;
            reply.link_id = c->link_id;
            reply.msg_id = message.id;
            reply.generation = message.generation;
            reply.body_size = message.size;
            if (c->remote_max_bytes && message.size > c->remote_max_bytes)
            {
                reply.size_exceeded = true;
                c->closed = true;
                if (rc)
                    (void) echoo_io_reply_push(rc, &reply, NULL, 0);
            }
            else if (rc && echoo_io_reply_push(rc, &reply, message.body, message.size))
            {
                echoo_io_pipeline_add_in_transit_out(io_pipeline, c->budget_slot, message.size);
                c->credit_consumed += 1;
                c->next_poll = 0;
                pg_consumer_append_receipt(c, message.id, message.generation,
                                           now + (int64) visibility_seconds * 1000);
            }
            free(message.body);
        }
    }
}

static long
pg_compute_wait_timeout(int64 now, bool has_more_queued)
{
    EchooPgConsumer *c;
    size_t global_buffered;
    size_t max_buf = (size_t) max_buffer_bytes;
    size_t msg_limit = (size_t) echoo_max_message_bytes;
    bool global_ok;
    long timeout = -1;

    if (has_more_queued)
        return 0;
    if (!pg_consumers)
        return -1;

    global_buffered = echoo_io_pipeline_total_buffered_bytes(io_pipeline);
    global_ok = (max_buf >= msg_limit && global_buffered <= max_buf - msg_limit);

    for (c = pg_consumers; c; c = c->next)
    {
        if (c->closed)
            continue;
        if (c->receipts)
        {
            int64 rem = c->receipts->deadline - now;
            if (rem <= 0)
                return 0;
            if (timeout < 0 || rem < timeout)
                timeout = (long) rem;
        }
        if (c->drain_pending)
            continue;
        if ((c->credit_limit - c->credit_consumed) > 0 &&
            c->inflight < max_inflight &&
            global_ok &&
            echoo_io_pipeline_conn_outgoing_bytes(io_pipeline, c->budget_slot) < msg_limit)
        {
            if (c->next_poll == 0)
                return 0;
            else
            {
                int64 rem = c->next_poll - now;
                if (rem <= 0)
                    return 0;
                if (timeout < 0 || rem < timeout)
                    timeout = (long) rem;
            }
        }
    }

    return timeout;
}

static void
pg_run_pipeline_main(void)
{
    EchooIoConfig cfg;
    char errbuf[256];
    pgsocket listener;
    WaitEventSet *waitset;
    WaitEvent events[4];
    int num_threads;
    int slot_count;
    int i;

    if (!tls_certificate[0] || !tls_private_key[0] || !tls_ca_file[0])
        ereport(FATAL, (errmsg("echoo_pgmq: enabled listener requires TLS certificate, private key and client CA"),
                        errhint("Configure echoo_pgmq.tls_certificate, tls_private_key and tls_ca_file.")));

    memset(&cfg, 0, sizeof(cfg));
    cfg.num_threads = ECHOO_IO_DEFAULT_THREADS;
    cfg.max_connections = max_connections;
    cfg.max_links_per_conn = max_links;
    cfg.max_inflight_per_link = max_inflight;
    cfg.max_message_bytes = echoo_max_message_bytes;
    cfg.max_buffer_bytes = max_buffer_bytes;
    cfg.visibility_seconds = visibility_seconds;
    cfg.poll_interval_ms = poll_interval_ms;
    cfg.idle_timeout_ms = idle_timeout_ms;
    cfg.tls_certificate = tls_certificate;
    cfg.tls_private_key = tls_private_key;
    cfg.tls_ca_file = tls_ca_file;

    /* Join the I/O threads before exit() runs library atexit handlers (such
     * as OpenSSL's global cleanup) if this worker exits through ereport(FATAL)
     * or an escaped ERROR while the pipeline is running. */
    on_proc_exit(io_pipeline_exit_callback, (Datum) 0);
    io_pipeline = echoo_io_pipeline_start(&cfg, errbuf, sizeof(errbuf));
    if (!io_pipeline)
        ereport(FATAL, (errmsg("echoo_pgmq: %s", errbuf),
                        errhint("Use a Proton OpenSSL build, PEM files, and a dedicated client CA. No plaintext fallback exists.")));

    num_threads = echoo_io_pipeline_thread_count(io_pipeline);
    slot_count = echoo_io_pipeline_slot_count(io_pipeline);
    pg_free_slots = malloc(sizeof(int) * (size_t) slot_count);
    if (!pg_free_slots)
        ereport(FATAL, (errmsg("echoo_pgmq: out of memory allocating slot table")));
    pg_free_slot_top = 0;
    for (i = slot_count - 1; i >= 0; --i)
        pg_free_slots[pg_free_slot_top++] = i;

    pg_batch_host_init(&pg_batch_host);
    listener = create_listener();

    /* Advertise the worker in pg_stat_activity only after the listener socket
     * and I/O pipeline threads are bound and ready to accept connections. */
    BackgroundWorkerInitializeConnection(database, worker_role, BGWORKER_BYPASS_ROLELOGINCHECK);
    echoo_storage_init_session();

    waitset = CreateWaitEventSet(NULL, 4);
    AddWaitEventToSet(waitset, WL_LATCH_SET, PGINVALID_SOCKET, MyLatch, NULL);
    AddWaitEventToSet(waitset, WL_EXIT_ON_PM_DEATH, PGINVALID_SOCKET, NULL, NULL);
    AddWaitEventToSet(waitset, WL_SOCKET_ACCEPT, listener, NULL, (void *) (uintptr_t) 1);
    AddWaitEventToSet(waitset, WL_SOCKET_READABLE,
                      (pgsocket) echoo_io_pipeline_pg_wake_fd(io_pipeline),
                      NULL, (void *) (uintptr_t) 2);

    ereport(LOG, (errmsg("echoo_pgmq: AMQP 1.0 mutual-TLS listener started on %s:%d (%d I/O threads)",
                         listen_address, port, num_threads)));

    while (!stop_requested)
    {
        EchooIoReplyChunk *replies[ECHOO_IO_MAX_THREADS];
        int64 now;
        bool has_more_queued;
        long timeout;
        int count;

        ResetLatch(MyLatch);
        CHECK_FOR_INTERRUPTS();
        if (reload_requested)
        {
            reload_requested = false;
            ProcessConfigFile(PGC_SIGHUP);
        }

        memset(replies, 0, sizeof(replies));

        /* 1. Drain all I/O threads' submitted chunks and process control events. */
        pg_pop_all_submits(num_threads);
        pg_process_all_ctrls(num_threads);

        /* 2. Collect publishes and settles fairly up to 4096/4096 without copying. */
        has_more_queued = pg_collect_submits_into_batch(&pg_batch_host, num_threads);

        /* 3. Collect consumer claims (including same-batch Publish-and-Claim fusion). */
        now = now_ms();
        pg_collect_sender_claims(&pg_batch_host, replies, now);

        /* 4. Execute single synchronous PostgreSQL 18 transaction and dispatch replies. */
        if (pg_batch_host.batch.publish_count > 0 ||
            pg_batch_host.batch.settle_count > 0 ||
            pg_batch_host.batch.claim_req_count > 0)
        {
            if (batch_mode_enabled && echoo_db_execute_batch(&pg_batch_host.batch))
                pg_dispatch_batch_committed(&pg_batch_host, replies, now_ms());
            else
            {
                if (!echoo_storage_batch_supported() && batch_mode_enabled)
                {
                    /* Keep serving through the SQL functions; never write columns by
                     * position into a table layout this binary does not know. */
                    batch_mode_enabled = false;
                    ereport(WARNING, (errmsg("echoo_pgmq: native batch engine disabled; using SQL function path")));
                }
                pg_dispatch_batch_fallback(&pg_batch_host, replies, now_ms());
            }
            stat_report_pending = true;
        }

        /* 5. Immediately push all replies back to I/O threads before recycling. */
        pg_flush_replies(replies, num_threads);

        /* 6. Reset per-batch consumer state, batch arrays, recycle consumed chunks,
         *    and free closed consumer/connection shadow records. */
        for (i = 0; i < pg_batch_host.batch.settle_count; ++i)
        {
            EchooPgConsumer *c = pg_batch_host.settle_meta[i].consumer;
            if (c && c->pending_settle_count > 0)
                --c->pending_settle_count;
        }
        for (i = 0; i < pg_batch_host.batch.claim_req_count; ++i)
        {
            EchooPgConsumer *c = pg_batch_host.claim_meta[i].consumer;
            if (c)
                c->claim_req_idx = -1;
        }
        echoo_batch_reset(&pg_batch_host.batch);

        while (pg_recycle_head)
        {
            EchooIoSubmitChunk *next = pg_recycle_head->next;
            echoo_io_pipeline_recycle_submit(io_pipeline, pg_recycle_head);
            pg_recycle_head = next;
        }
        pg_prune_closed_entities();

        /* Background workers never reach the backend idle loop that flushes
         * pending table statistics, so force a flush at most once per second
         * outside a transaction. When idle with pending stats, bound the next
         * wait so autovacuum still sees recent writes promptly. */
        {
            int64 stat_now = now_ms();
            if (stat_now - last_stat_report_ms >= 1000)
            {
                pgstat_report_stat(true);
                last_stat_report_ms = stat_now;
                stat_report_pending = false;
            }

            /* 7. Compute next wait timeout; arm race-free wakeup only when sleeping. */
            timeout = pg_compute_wait_timeout(stat_now, has_more_queued);
            if (stat_report_pending)
            {
                int64 stat_rem = (last_stat_report_ms + 1000) - stat_now;
                if (stat_rem <= 0)
                    timeout = 0;
                else if (timeout < 0 || stat_rem < timeout)
                    timeout = (long) stat_rem;
            }
        }
        if (timeout != 0 && echoo_io_pipeline_prepare_pg_wait(io_pipeline))
            timeout = 0;

        count = WaitEventSetWait(waitset, timeout, events, 4, PG_WAIT_EXTENSION);
        for (i = 0; i < count; ++i)
        {
            if (events[i].user_data == (void *) (uintptr_t) 1 ||
                (events[i].events & WL_SOCKET_ACCEPT))
                accept_connections(listener);
        }
    }

    FreeWaitEventSet(waitset);
    closesocket(listener);

    for (i = 0; i < num_threads; ++i)
    {
        while (pg_queued_head[i])
        {
            EchooIoSubmitChunk *next = pg_queued_head[i]->next;
            echoo_io_pipeline_recycle_submit(io_pipeline, pg_queued_head[i]);
            pg_queued_head[i] = next;
        }
        pg_queued_tail[i] = NULL;
    }

    echoo_io_pipeline_stop(io_pipeline);
    io_pipeline = NULL;

    while (pg_consumers)
    {
        EchooPgConsumer *next = pg_consumers->next;
        pg_free_consumer(pg_consumers);
        pg_consumers = next;
    }
    memset(pg_consumer_buckets, 0, sizeof(pg_consumer_buckets));
    while (pg_conns)
    {
        EchooPgConn *next = pg_conns->next;
        free(pg_conns);
        pg_conns = next;
    }
    memset(pg_conn_buckets, 0, sizeof(pg_conn_buckets));
    free(pg_free_slots);
    pg_free_slots = NULL;
    pg_free_slot_top = 0;
    pg_drain_receipt_pool();
    pg_batch_host_free(&pg_batch_host);
}

void
echoo_pgmq_main(Datum main_arg)
{
    pgsocket listener;
    WaitEvent *events;
    WaitEventSet *waitset = NULL;
    bool io_more = false;
    (void) main_arg;
    pqsignal(SIGTERM, signal_stop);
    pqsignal(SIGHUP, signal_reload);
#ifndef WIN32
#ifdef PG_SIG_IGN
    /* PostgreSQL 19 handlers take signal info; use its typed SIG_IGN. */
    pqsignal(SIGPIPE, PG_SIG_IGN);
#else
    pqsignal(SIGPIPE, SIG_IGN);
#endif
#endif
    BackgroundWorkerUnblockSignals();
#ifdef WIN32
    /* PG's Winsock wrappers otherwise emulate blocking even on an OS
     * nonblocking socket. This worker never uses blocking network calls. */
    pgwin32_noblock = 1;
#endif
    if (pipeline_mode_enabled)
    {
        pg_run_pipeline_main();
        proc_exit(0);
    }
    BackgroundWorkerInitializeConnection(database, worker_role, BGWORKER_BYPASS_ROLELOGINCHECK);
    echoo_storage_init_session();
    batch_host_init(&batch_host);
    batch_host_initialized = true;
    initialize_tls();
    listener = create_listener();
    events = MemoryContextAllocZero(TopMemoryContext, sizeof(*events) * (max_connections + 2));
    ereport(LOG, (errmsg("echoo_pgmq: AMQP 1.0 mutual-TLS listener started on %s:%d", listen_address, port)));
    while (!stop_requested)
    {
        EchooConnection **cursor;
        EchooConnection *connection;
        int64 now = now_ms();
        long timeout = poll_interval_ms;
        int count, i;
        bool batch_capped = false;

        ResetLatch(MyLatch);
        CHECK_FOR_INTERRUPTS();
        if (reload_requested)
        {
            reload_requested = false;
            ProcessConfigFile(PGC_SIGHUP);
        }

        if (io_more)
        {
            timeout = 0;
            io_more = false;
        }

        /* Phase 1a: Drive Proton events across all connections and collect
         * publishes/settlements into the current micro-batch. Per-connection
         * caps ensure publishers and consumers on separate connections share
         * every batch fairly so Publish-and-Claim fusion stays active. */
        cursor = &connections;
        while ((connection = *cursor) != NULL)
        {
            pn_event_t *event;
            int handled = 0;
            int start_pubs = batch_host.batch.publish_count;
            int start_settles = batch_host.batch.settle_count;
            while (handled < ECHOO_EVENTS_PER_TURN &&
                   (!batch_mode_enabled ||
                    ((batch_host.batch.publish_count - start_pubs) < ECHOO_CONN_MAX_PUBS_PER_TURN &&
                     (batch_host.batch.settle_count - start_settles) < ECHOO_CONN_MAX_SETTLES_PER_TURN &&
                     batch_host.batch.publish_count < ECHOO_BATCH_MAX_PUBS &&
                     batch_host.batch.settle_count < ECHOO_BATCH_MAX_SETTLES)) &&
                   (event = pn_connection_driver_next_event(&connection->driver)) != NULL)
            {
                ++handled;
                process_event(connection, event);
            }
            if (batch_mode_enabled &&
                ((batch_host.batch.publish_count - start_pubs) >= ECHOO_CONN_MAX_PUBS_PER_TURN ||
                 (batch_host.batch.settle_count - start_settles) >= ECHOO_CONN_MAX_SETTLES_PER_TURN ||
                 batch_host.batch.publish_count >= ECHOO_BATCH_MAX_PUBS ||
                 batch_host.batch.settle_count >= ECHOO_BATCH_MAX_SETTLES))
                batch_capped = true;
            if (pn_connection_driver_has_event(&connection->driver))
                timeout = 0;
            pn_transport_tick(connection->driver.transport, now);
            if (!connection->authenticated && now - connection->created_at >= idle_timeout_ms)
                connection->failed = true;
            if (connection->closing_at && now - connection->closing_at >= ECHOO_CLOSE_GRACE_MS)
                connection->failed = true;
            if ((connection->failed || pn_connection_driver_finished(&connection->driver)) &&
                connection->pending_batch_refs == 0)
            {
                *cursor = connection->next;
                free_connection(connection);
                continue;
            }
            cursor = &connection->next;
        }

        if (batch_mode_enabled)
        {
            /* Phase 1b: Collect batched consumer claims (including queues woken
             * by same-turn publishes/releases and slots freed by settles). */
            collect_sender_claims(&batch_host, now);

            /* Phase 2 & Phase 3a: Execute single batched synchronous transaction
             * and dispatch all committed outcomes/deliveries. */
            execute_and_dispatch_batch(&batch_host, now);
        }
        else
        {
            for (connection = connections; connection; connection = connection->next)
            {
                EchooLink *link;
                if (connection->closing_at || connection->failed)
                    continue;
                for (link = connection->links; link; link = link->next)
                    pump_sender(connection, link, now);
            }
        }

        /* Background workers never reach the backend idle loop that flushes
         * pending table statistics, so without this the worker's inserts,
         * updates and deletes on echoo_pgmq.messages are invisible to
         * autovacuum until the worker exits and the table only bloats.
         * Its non-forced form keys off the last transaction's stop time and
         * so never flushes while the worker is idle; force at most once per
         * second instead (cheap when nothing is pending). Must run outside a
         * transaction. */
        if (now - last_stat_report_ms >= 1000)
        {
            pgstat_report_stat(true);
            last_stat_report_ms = now;
        }

        /* Phase 3b: Refill publisher credits, immediately flush all queued TLS
         * output in merged records, prune finished connections, and compute
         * next poll timeout. */
        cursor = &connections;
        while ((connection = *cursor) != NULL)
        {
            EchooLink *link;
            for (link = connection->links; link; link = link->next)
                if (link->pub_refill_needed)
                    refill_publish_credit(link);

            if (!connection->failed &&
                pn_connection_driver_write_buffer(&connection->driver).size > 0)
            {
                if (flush_connection_write(connection))
                    timeout = 0;
            }
            else
            {
                refresh_connection_outgoing(connection);
            }

            if (connection->failed || pn_connection_driver_finished(&connection->driver))
            {
                *cursor = connection->next;
                free_connection(connection);
                continue;
            }

            if (pn_connection_driver_has_event(&connection->driver))
                timeout = 0;

            if (!connection->closing_at)
            {
                for (link = connection->links; link; link = link->next)
                {
                    if (link->closed || !pn_link_is_sender(link->link))
                        continue;
                    if (link->next_poll == 0)
                    {
                        if (pn_link_credit(link->link) > 0 &&
                            link->inflight < max_inflight &&
                            connection->cached_outgoing_bytes < (size_t) echoo_max_message_bytes &&
                            (size_t) max_buffer_bytes >= (size_t) echoo_max_message_bytes &&
                            total_buffered_bytes_fast() <= (size_t) max_buffer_bytes - (size_t) echoo_max_message_bytes)
                            timeout = 0;
                    }
                    else if (timeout > 0)
                    {
                        int64 rem = link->next_poll - now;
                        if (rem <= 0)
                            timeout = 0;
                        else if (rem < timeout)
                            timeout = (long) rem;
                    }
                }
            }
            cursor = &connection->next;
        }

        if (batch_capped)
            timeout = 0;

        waitset = sync_waitset(waitset, listener);
        count = WaitEventSetWait(waitset, timeout, events, max_connections + 2, PG_WAIT_EXTENSION);
        for (i = 0; i < count; ++i)
        {
            if (events[i].events & WL_LATCH_SET)
                continue;
            if (events[i].user_data)
                io_more |= service_io((EchooConnection *) events[i].user_data, events[i].events);
            else if (events[i].events & WL_SOCKET_ACCEPT)
                accept_connections(listener);
        }
    }
    if (waitset)
        FreeWaitEventSet(waitset);
    closesocket(listener);
    while (connections)
    {
        EchooConnection *next = connections->next;
        free_connection(connections);
        connections = next;
    }
    if (batch_host_initialized)
    {
        batch_host_free(&batch_host);
        batch_host_initialized = false;
    }
    drain_receipt_pool();
    pn_ssl_domain_free(tls_domain);
    proc_exit(0);
}

void
_PG_init(void)
{
    BackgroundWorker worker;
    /* SQL envelope helpers also load this module in ordinary backends.
     * PGC_POSTMASTER settings may only be registered during shared preload. */
    if (!process_shared_preload_libraries_in_progress)
        return;
    DefineCustomBoolVariable("echoo_pgmq.enabled", "Enable the native AMQP listener.", NULL,
                             &enabled, false, PGC_POSTMASTER, 0, NULL, NULL, NULL);
#define STRING_GUC(name, description, pointer, default_value) \
    DefineCustomStringVariable("echoo_pgmq." name, description, NULL, pointer, default_value, PGC_POSTMASTER, 0, NULL, NULL, NULL)
#define INT_GUC(name, description, pointer, default_value, minimum, maximum) \
    DefineCustomIntVariable("echoo_pgmq." name, description, NULL, pointer, default_value, minimum, maximum, PGC_POSTMASTER, 0, NULL, NULL, NULL)
    STRING_GUC("database", "Database containing the echoo_pgmq extension.", &database, "postgres");
    STRING_GUC("role", "Restricted database role executing the worker API.", &worker_role, "echoo_pgmq_worker");
    STRING_GUC("listen_address", "Numeric listener address; defaults to loopback.", &listen_address, "127.0.0.1");
    STRING_GUC("tls_certificate", "Server certificate PEM path (Proton OpenSSL backend).", &tls_certificate, "");
    STRING_GUC("tls_private_key", "Unencrypted server private-key PEM path; protect with OS permissions.", &tls_private_key, "");
    STRING_GUC("tls_ca_file", "Dedicated CA PEM file for mandatory client-certificate verification.", &tls_ca_file, "");
    INT_GUC("port", "AMQP TLS listener port.", &port, 5671, 1, 65535);
    INT_GUC("max_connections", "Maximum simultaneous network connections.", &max_connections, ECHOO_DEFAULT_CONNECTIONS, 1, ECHOO_CONNECTION_LIMIT);
    INT_GUC("max_links_per_connection", "Maximum active links per connection.", &max_links, 16, 1, 128);
    INT_GUC("max_message_bytes", "Maximum encoded AMQP message size.", &echoo_max_message_bytes, 1048576, 1024, 16777216);
    INT_GUC("max_inflight_per_link", "Maximum unsettled deliveries per consumer link.", &max_inflight, 32, 1, 1024);
    INT_GUC("max_buffer_bytes", "Global application and queued-output byte budget.", &max_buffer_bytes, 67108864, 16777216, 1073741824);
    INT_GUC("visibility_seconds", "Lease timeout; unacknowledged messages become available again.", &visibility_seconds, 60, 1, 86400);
    INT_GUC("poll_interval_ms", "Maximum delay before polling credited empty consumers.", &poll_interval_ms, 50, 1, 10000);
    INT_GUC("idle_timeout_ms", "AMQP idle and initial TLS handshake deadline.", &idle_timeout_ms, 30000, 1000, 3600000);
    INT_GUC("statement_timeout_ms", "Maximum time for each queue SQL operation.", &echoo_statement_timeout_ms, 5000, 100, 60000);
#undef STRING_GUC
#undef INT_GUC
#ifdef ECHOO_ENABLE_TEST_HOOKS
    /* Compiled out of normal builds. PGC_SIGHUP settings can only be changed
     * through administrator-controlled server configuration. */
    DefineCustomBoolVariable("echoo_pgmq.test_fail_settle_before_commit",
        "TEST BUILD ONLY: abort settlement immediately before transaction commit.", NULL,
        &echoo_test_fail_settle_before_commit, false, PGC_SIGHUP,
        GUC_NOT_IN_SAMPLE | GUC_SUPERUSER_ONLY, NULL, NULL, NULL);
#endif
    MarkGUCPrefixReserved("echoo_pgmq");
    if (!process_shared_preload_libraries_in_progress || !enabled)
        return;
    memset(&worker, 0, sizeof(worker));
    worker.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
    worker.bgw_start_time = BgWorkerStart_RecoveryFinished;
    worker.bgw_restart_time = 10;
    snprintf(worker.bgw_library_name, BGW_MAXLEN, "echoo_pgmq");
    snprintf(worker.bgw_function_name, BGW_MAXLEN, "echoo_pgmq_main");
    snprintf(worker.bgw_name, BGW_MAXLEN, "echoo_pgmq AMQP listener");
    snprintf(worker.bgw_type, BGW_MAXLEN, "echoo_pgmq AMQP listener");
    RegisterBackgroundWorker(&worker);
}
