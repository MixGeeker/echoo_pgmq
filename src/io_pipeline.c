/*
 * echoo_pgmq: pure C11 multi-threaded I/O + OpenSSL mTLS + Qpid Proton pipeline.
 *
 * STRICT THREAD ISOLATION:
 *   This translation unit NEVER includes PostgreSQL headers and NEVER calls any
 *   PostgreSQL function, memory context, or macro. Each OS I/O thread owns its
 *   assigned client sockets, Proton connection drivers, and dedicated OpenSSL
 *   pn_ssl_domain_t exclusively — zero shared Proton locks or state.
 */

#ifndef _WIN32
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#endif

#include "echoo_io_pipeline.h"
#include "echoo_message_valid.h"

#include <proton/condition.h>
#include <proton/codec.h>
#include <proton/connection.h>
#include <proton/connection_driver.h>
#include <proton/delivery.h>
#include <proton/disposition.h>
#include <proton/event.h>
#include <proton/link.h>
#include <proton/sasl.h>
#include <proton/session.h>
#include <proton/ssl.h>
#include <proton/terminus.h>
#include <proton/transport.h>

#include <errno.h>
#include <inttypes.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
#include <process.h>
#else
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>
#endif

/* -------------------------------------------------------------------------
 * Tuning constants
 * ------------------------------------------------------------------------- */
#define ECHOO_IO_MAX_SESSIONS           8
#define ECHOO_IO_FRAME_BYTES            65536
#define ECHOO_IO_EVENTS_PER_TURN        2048
#define ECHOO_IO_CHUNK_BYTES            65536
#define ECHOO_IO_READ_BUDGET_PER_TURN   (512 * 1024)
#define ECHOO_IO_WRITE_BUDGET_PER_TURN  (1024 * 1024)
#define ECHOO_IO_PUB_MAX_CREDIT         1024
#define ECHOO_IO_SESSION_INCOMING_CAP   (4 * 1024 * 1024)
#define ECHOO_IO_SESSION_OUTGOING_WIN   2048
#define ECHOO_IO_CONN_MAX_PUBS_TURN     512
#define ECHOO_IO_CONN_MAX_SETTLES_TURN  512
#define ECHOO_IO_INCOMING_REUSE_LIMIT   (256 * 1024)
#define ECHOO_IO_ARENA_SHRINK_LIMIT     (4 * 1024 * 1024)
#define ECHOO_IO_RECEIPT_POOL_MAX       1024
#define ECHOO_IO_CHUNK_POOL_MAX         4
#define ECHOO_IO_CLOSE_GRACE_MS         5000
#define ECHOO_IO_CONN_HASH_BUCKETS      64
#define ECHOO_IO_EPOLL_MAX_EVENTS       128

/* -------------------------------------------------------------------------
 * Platform abstraction: atomics, mutexes, threads, time, wakeups, sockets
 * ------------------------------------------------------------------------- */

#ifdef _WIN32

typedef CRITICAL_SECTION io_mutex_t;
static inline void io_mutex_init(io_mutex_t *m)    { InitializeCriticalSection(m); }
static inline void io_mutex_destroy(io_mutex_t *m) { DeleteCriticalSection(m); }
static inline void io_mutex_lock(io_mutex_t *m)    { EnterCriticalSection(m); }
static inline void io_mutex_unlock(io_mutex_t *m)  { LeaveCriticalSection(m); }

typedef volatile LONG io_atomic_int_t;
typedef volatile LONG64 io_atomic_size_t;

static inline int io_atomic_load_int(const io_atomic_int_t *p)
{
    return (int) InterlockedCompareExchange((volatile LONG *) p, 0, 0);
}
static inline void io_atomic_store_int(io_atomic_int_t *p, int v)
{
    InterlockedExchange(p, (LONG) v);
}
static inline int io_atomic_exchange_int(io_atomic_int_t *p, int v)
{
    return (int) InterlockedExchange(p, (LONG) v);
}
static inline int io_atomic_add_int(io_atomic_int_t *p, int delta)
{
    return (int) InterlockedExchangeAdd(p, (LONG) delta);
}
static inline size_t io_atomic_load_size(const io_atomic_size_t *p)
{
    LONG64 v = InterlockedCompareExchange64((volatile LONG64 *) p, 0, 0);
    return v > 0 ? (size_t) v : 0;
}
static inline void io_atomic_store_size(io_atomic_size_t *p, size_t v)
{
    InterlockedExchange64(p, (LONG64) v);
}
static inline void io_atomic_add_size(io_atomic_size_t *p, size_t delta)
{
    InterlockedExchangeAdd64(p, (LONG64) delta);
}
static inline void io_atomic_sub_size(io_atomic_size_t *p, size_t delta)
{
    InterlockedExchangeAdd64(p, -(LONG64) delta);
}

static inline int64_t io_now_ms(void)
{
    return (int64_t) GetTickCount64();
}

static inline void io_closesocket(echoo_socket_t fd)
{
    if (fd != ECHOO_INVALID_SOCKET)
        closesocket((SOCKET) fd);
}

static inline bool io_would_block(void)
{
    int err = WSAGetLastError();
    return err == WSAEWOULDBLOCK || err == WSAEINTR;
}

typedef struct EchooWakeFd
{
    echoo_socket_t rd;
    echoo_socket_t wr;
} EchooWakeFd;

static bool
io_wake_init(EchooWakeFd *w)
{
    SOCKET listener = INVALID_SOCKET;
    SOCKET client = INVALID_SOCKET;
    SOCKET accepted = INVALID_SOCKET;
    struct sockaddr_in addr;
    int addrlen = (int) sizeof(addr);
    int one = 1;
    u_long nb = 1;

    w->rd = ECHOO_INVALID_SOCKET;
    w->wr = ECHOO_INVALID_SOCKET;

    listener = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (listener == INVALID_SOCKET)
        return false;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    if (bind(listener, (struct sockaddr *) &addr, sizeof(addr)) != 0 ||
        listen(listener, 1) != 0 ||
        getsockname(listener, (struct sockaddr *) &addr, &addrlen) != 0)
    {
        closesocket(listener);
        return false;
    }
    client = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (client == INVALID_SOCKET ||
        connect(client, (struct sockaddr *) &addr, sizeof(addr)) != 0)
    {
        if (client != INVALID_SOCKET)
            closesocket(client);
        closesocket(listener);
        return false;
    }
    accepted = accept(listener, NULL, NULL);
    closesocket(listener);
    if (accepted == INVALID_SOCKET)
    {
        closesocket(client);
        return false;
    }
    setsockopt(client, IPPROTO_TCP, TCP_NODELAY, (const char *) &one, sizeof(one));
    setsockopt(accepted, IPPROTO_TCP, TCP_NODELAY, (const char *) &one, sizeof(one));
    if (ioctlsocket(client, FIONBIO, &nb) != 0 ||
        ioctlsocket(accepted, FIONBIO, &nb) != 0)
    {
        closesocket(client);
        closesocket(accepted);
        return false;
    }
    w->rd = (echoo_socket_t) accepted;
    w->wr = (echoo_socket_t) client;
    return true;
}

static void
io_wake_destroy(EchooWakeFd *w)
{
    io_closesocket(w->rd);
    io_closesocket(w->wr);
    w->rd = ECHOO_INVALID_SOCKET;
    w->wr = ECHOO_INVALID_SOCKET;
}

static inline void
io_wake_signal(EchooWakeFd *w)
{
    char b = 1;
    (void) send((SOCKET) w->wr, &b, 1, 0);
}

static inline void
io_wake_drain(EchooWakeFd *w)
{
    char buf[64];
    while (recv((SOCKET) w->rd, buf, (int) sizeof(buf), 0) > 0)
        ;
}

#else /* POSIX / Linux */

typedef pthread_mutex_t io_mutex_t;
static inline void io_mutex_init(io_mutex_t *m)    { pthread_mutex_init(m, NULL); }
static inline void io_mutex_destroy(io_mutex_t *m) { pthread_mutex_destroy(m); }
static inline void io_mutex_lock(io_mutex_t *m)    { pthread_mutex_lock(m); }
static inline void io_mutex_unlock(io_mutex_t *m)  { pthread_mutex_unlock(m); }

typedef atomic_int io_atomic_int_t;
typedef atomic_size_t io_atomic_size_t;

static inline int io_atomic_load_int(const io_atomic_int_t *p)
{
    return atomic_load_explicit((io_atomic_int_t *) p, memory_order_seq_cst);
}
static inline void io_atomic_store_int(io_atomic_int_t *p, int v)
{
    atomic_store_explicit(p, v, memory_order_seq_cst);
}
static inline int io_atomic_exchange_int(io_atomic_int_t *p, int v)
{
    return atomic_exchange_explicit(p, v, memory_order_seq_cst);
}
static inline int io_atomic_add_int(io_atomic_int_t *p, int delta)
{
    return atomic_fetch_add_explicit(p, delta, memory_order_seq_cst);
}
static inline size_t io_atomic_load_size(const io_atomic_size_t *p)
{
    return atomic_load_explicit((io_atomic_size_t *) p, memory_order_relaxed);
}
static inline void io_atomic_store_size(io_atomic_size_t *p, size_t v)
{
    atomic_store_explicit(p, v, memory_order_relaxed);
}
static inline void io_atomic_add_size(io_atomic_size_t *p, size_t delta)
{
    atomic_fetch_add_explicit(p, delta, memory_order_relaxed);
}
static inline void io_atomic_sub_size(io_atomic_size_t *p, size_t delta)
{
    atomic_fetch_sub_explicit(p, delta, memory_order_relaxed);
}

static inline int64_t io_now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t) ts.tv_sec * 1000 + (int64_t) (ts.tv_nsec / 1000000);
}

static inline void io_closesocket(echoo_socket_t fd)
{
    if (fd != ECHOO_INVALID_SOCKET)
        close(fd);
}

static inline bool io_would_block(void)
{
    return errno == EWOULDBLOCK || errno == EAGAIN || errno == EINTR;
}

typedef struct EchooWakeFd
{
    int fd;
} EchooWakeFd;

static bool
io_wake_init(EchooWakeFd *w)
{
    w->fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    return w->fd >= 0;
}

static void
io_wake_destroy(EchooWakeFd *w)
{
    if (w->fd >= 0)
    {
        close(w->fd);
        w->fd = -1;
    }
}

static inline void
io_wake_signal(EchooWakeFd *w)
{
    uint64_t one = 1;
    ssize_t rc;
    do
    {
        rc = write(w->fd, &one, sizeof(one));
    } while (rc < 0 && errno == EINTR);
}

static inline void
io_wake_drain(EchooWakeFd *w)
{
    uint64_t val;
    while (read(w->fd, &val, sizeof(val)) > 0)
        ;
}

#endif /* _WIN32 */

static inline size_t
io_min_size(size_t a, size_t b)
{
    return a < b ? a : b;
}

static inline int
io_min_int(int a, int b)
{
    return a < b ? a : b;
}

static void
io_strlcpy(char *dst, const char *src, size_t dst_size)
{
    size_t len;
    if (!dst_size)
        return;
    len = strlen(src);
    if (len >= dst_size)
        len = dst_size - 1;
    memcpy(dst, src, len);
    dst[len] = '\0';
}

/* -------------------------------------------------------------------------
 * Pure C AMQP identity / queue validators (mirroring src/echoo_pgmq.c)
 * ------------------------------------------------------------------------- */

static bool
io_valid_identity(const char *value)
{
    size_t i, n;
    if (!value || !(n = strlen(value)) || n >= ECHOO_IO_IDENTITY_MAX)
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
io_valid_queue(const char *value)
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

/* -------------------------------------------------------------------------
 * Internal data structures
 * ------------------------------------------------------------------------- */

typedef struct EchooIoConnSlot
{
    io_atomic_size_t outgoing_bytes;
    io_atomic_size_t in_transit_bytes;
} EchooIoConnSlot;

typedef struct EchooIoAcceptNode
{
    struct EchooIoAcceptNode *next;
    echoo_socket_t socket_fd;
    uint64_t conn_id;
    int budget_slot;
} EchooIoAcceptNode;

typedef struct EchooIoReceipt
{
    pn_delivery_t *delivery;
    int64_t msg_id;
    int64_t generation;
    int64_t deadline;
    struct EchooIoReceipt *next;
    struct EchooIoReceipt *prev;
    bool settling;
} EchooIoReceipt;

typedef struct EchooIoPendingPub
{
    uint64_t pub_seq;
    pn_delivery_t *delivery;
} EchooIoPendingPub;

typedef enum EchooIoLinkState
{
    ECHOO_IO_LINK_AUTH_PENDING = 0,
    ECHOO_IO_LINK_OPEN = 1,
    ECHOO_IO_LINK_CLOSED = 2
} EchooIoLinkState;

typedef struct EchooIoLink
{
    uint64_t link_id;
    pn_link_t *link;
    char *queue;
    EchooIoUuid owner;
    bool publishing;
    EchooIoLinkState state;

    /* Receiver (publish) state */
    unsigned char *incoming;
    size_t incoming_size;
    size_t incoming_capacity;
    uint64_t next_pub_seq;
    EchooIoPendingPub *pending_pubs;
    int pending_pubs_head;
    int pending_pubs_count;
    int pending_pubs_cap;
    bool pub_refill_needed;
    int dyn_credit_cap;
    int wave_fused;
    int wave_unfused;
    int wave_nocons;

    /* Sender (consumer) state */
    int inflight;
    EchooIoReceipt *receipts;
    EchooIoReceipt *receipts_tail;
    int64_t credit_base;                /* total sent + total drained */
    int64_t last_reported_credit_limit;
    bool last_reported_drain;

    struct EchooIoLink *next;
} EchooIoLink;

typedef struct EchooIoConn
{
    uint64_t conn_id;
    int budget_slot;
    echoo_socket_t socket_fd;
    pn_connection_driver_t driver;
    char identity[ECHOO_IO_IDENTITY_MAX];
    bool authenticated;
    bool failed;
    int link_count;
    int session_count;
    int64_t created_at;
    int64_t closing_at;
    size_t cached_outgoing_bytes;
    bool out_paused;
    bool has_more_io;
    bool write_dirty;
#ifndef _WIN32
    uint32_t epoll_events;
    bool epoll_added;
#endif
    EchooIoLink *links;
    struct EchooIoConn *next;
    struct EchooIoConn *hash_next;
} EchooIoConn;

typedef struct EchooIoWorker
{
    struct EchooIoPipeline *pipe;
    int thread_idx;
    pn_ssl_domain_t *tls_domain;

#ifdef _WIN32
    HANDLE thread_handle;
#else
    pthread_t thread_handle;
    int epfd;
#endif
    bool thread_started;

    EchooWakeFd wake;
    io_atomic_int_t wake_signaled;
    io_atomic_int_t conn_count;

    /* Accept queue (PG -> I/O) */
    io_mutex_t accept_lock;
    EchooIoAcceptNode *accept_head;
    EchooIoAcceptNode *accept_tail;
    io_atomic_int_t accept_pending;

    /* Submit queue (I/O -> PG) */
    io_mutex_t to_pg_lock;
    EchooIoSubmitChunk *to_pg_head;
    EchooIoSubmitChunk *to_pg_tail;
    EchooIoSubmitChunk *submit_free_head;
    int submit_free_count;

    /* Reply queue (PG -> I/O) */
    io_mutex_t from_pg_lock;
    EchooIoReplyChunk *from_pg_head;
    EchooIoReplyChunk *from_pg_tail;
    EchooIoReplyChunk *reply_free_head;
    int reply_free_count;
    io_atomic_int_t from_pg_pending;

    /* Thread-local state (exclusively touched by this I/O thread) */
    EchooIoConn *conns;
    EchooIoConn *conn_buckets[ECHOO_IO_CONN_HASH_BUCKETS];
    EchooIoReceipt *receipt_freelist;
    int receipt_freelist_count;
    EchooIoSubmitChunk *staging;
    uint64_t next_link_seq;
} EchooIoWorker;

struct EchooIoPipeline
{
    EchooIoConfig cfg;
    int num_threads;
    int slot_count;
    EchooIoConnSlot *conn_slots;

    EchooWakeFd pg_wake;
    io_atomic_int_t pg_wake_signaled;
    io_atomic_int_t pg_pending_chunks;

    io_atomic_int_t stop_flag;
    io_atomic_int_t active_connections;
    io_atomic_size_t inbound_bytes;
    io_atomic_size_t outgoing_bytes;
    io_atomic_size_t in_transit_out_bytes;

    unsigned int rr_cursor;
    EchooIoWorker workers[ECHOO_IO_MAX_THREADS];
};

/* -------------------------------------------------------------------------
 * Chunk helpers
 * ------------------------------------------------------------------------- */

static EchooIoSubmitChunk *
submit_chunk_create(int thread_idx)
{
    EchooIoSubmitChunk *c = calloc(1, sizeof(*c));
    if (!c)
        return NULL;
    c->thread_idx = thread_idx;
    return c;
}

static void
submit_chunk_reset(EchooIoPipeline *pipe, EchooIoSubmitChunk *c)
{
    if (c->body_accounted > 0)
    {
        io_atomic_sub_size(&pipe->inbound_bytes, c->body_accounted);
        c->body_accounted = 0;
    }
    if (c->body_cap > ECHOO_IO_ARENA_SHRINK_LIMIT)
    {
        free(c->body_arena);
        c->body_arena = NULL;
        c->body_cap = 0;
    }
    if (c->str_cap > ECHOO_IO_ARENA_SHRINK_LIMIT)
    {
        free(c->str_arena);
        c->str_arena = NULL;
        c->str_cap = 0;
    }
    c->body_used = 0;
    c->str_used = 0;
    c->pub_count = 0;
    c->pub_cursor = 0;
    c->settle_count = 0;
    c->settle_cursor = 0;
    c->ctrl_count = 0;
    c->ctrl_cursor = 0;
    c->next = NULL;
}

static void
submit_chunk_free(EchooIoPipeline *pipe, EchooIoSubmitChunk *c)
{
    if (!c)
        return;
    if (c->body_accounted > 0)
    {
        io_atomic_sub_size(&pipe->inbound_bytes, c->body_accounted);
        c->body_accounted = 0;
    }
    free(c->pubs);
    free(c->settles);
    free(c->ctrls);
    free(c->body_arena);
    free(c->str_arena);
    free(c);
}

static EchooIoSubmitChunk *
worker_acquire_submit(EchooIoWorker *w)
{
    EchooIoSubmitChunk *c = NULL;
    io_mutex_lock(&w->to_pg_lock);
    if (w->submit_free_head)
    {
        c = w->submit_free_head;
        w->submit_free_head = c->next;
        --w->submit_free_count;
        c->next = NULL;
    }
    io_mutex_unlock(&w->to_pg_lock);
    if (!c)
        c = submit_chunk_create(w->thread_idx);
    return c;
}

static bool
submit_chunk_ensure_staging(EchooIoWorker *w)
{
    if (!w->staging)
        w->staging = worker_acquire_submit(w);
    return w->staging != NULL;
}

static bool
submit_chunk_intern_str(EchooIoSubmitChunk *c, const char *s, size_t *offset_out)
{
    size_t len = strlen(s) + 1;
    size_t needed;
    if (len > SIZE_MAX - c->str_used)
        return false;
    needed = c->str_used + len;
    if (needed > c->str_cap)
    {
        size_t new_cap = c->str_cap ? c->str_cap : 4096;
        char *grown;
        while (new_cap < needed)
            new_cap *= 2;
        grown = realloc(c->str_arena, new_cap);
        if (!grown)
            return false;
        c->str_arena = grown;
        c->str_cap = new_cap;
    }
    *offset_out = c->str_used;
    memcpy(c->str_arena + c->str_used, s, len);
    c->str_used = needed;
    return true;
}

static bool
submit_chunk_reserve_body(EchooIoPipeline *pipe, EchooIoSubmitChunk *c,
                          size_t extra, size_t *offset_out)
{
    size_t needed;
    if (extra > SIZE_MAX - c->body_used)
        return false;
    needed = c->body_used + extra;
    if (needed > c->body_cap)
    {
        size_t new_cap = c->body_cap ? c->body_cap : (256 * 1024);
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
        grown = realloc(c->body_arena, new_cap);
        if (!grown)
            return false;
        c->body_arena = grown;
        c->body_cap = new_cap;
    }
    *offset_out = c->body_used;
    c->body_used = needed;
    c->body_accounted += extra;
    io_atomic_add_size(&pipe->inbound_bytes, extra);
    return true;
}

static void
submit_chunk_rollback_body(EchooIoPipeline *pipe, EchooIoSubmitChunk *c, size_t saved_used)
{
    if (c->body_used > saved_used)
    {
        size_t delta = c->body_used - saved_used;
        c->body_used = saved_used;
        c->body_accounted -= delta;
        io_atomic_sub_size(&pipe->inbound_bytes, delta);
    }
}

static bool
submit_chunk_push_pub(EchooIoWorker *w, const EchooIoPubReq *req)
{
    EchooIoSubmitChunk *c;
    if (!submit_chunk_ensure_staging(w))
        return false;
    c = w->staging;
    if (c->pub_count >= c->pub_cap)
    {
        int new_cap = c->pub_cap ? c->pub_cap * 2 : 128;
        EchooIoPubReq *grown = realloc(c->pubs, sizeof(*grown) * (size_t) new_cap);
        if (!grown)
            return false;
        c->pubs = grown;
        c->pub_cap = new_cap;
    }
    c->pubs[c->pub_count++] = *req;
    return true;
}

static bool
submit_chunk_push_settle(EchooIoWorker *w, const EchooIoSettleReq *req)
{
    EchooIoSubmitChunk *c;
    if (!submit_chunk_ensure_staging(w))
        return false;
    c = w->staging;
    if (c->settle_count >= c->settle_cap)
    {
        int new_cap = c->settle_cap ? c->settle_cap * 2 : 128;
        EchooIoSettleReq *grown = realloc(c->settles, sizeof(*grown) * (size_t) new_cap);
        if (!grown)
            return false;
        c->settles = grown;
        c->settle_cap = new_cap;
    }
    c->settles[c->settle_count++] = *req;
    return true;
}

static bool
submit_chunk_push_ctrl(EchooIoWorker *w, const EchooIoCtrlEvent *ev)
{
    EchooIoSubmitChunk *c;
    if (!submit_chunk_ensure_staging(w))
        return false;
    c = w->staging;
    if (c->ctrl_count >= c->ctrl_cap)
    {
        int new_cap = c->ctrl_cap ? c->ctrl_cap * 2 : 32;
        EchooIoCtrlEvent *grown = realloc(c->ctrls, sizeof(*grown) * (size_t) new_cap);
        if (!grown)
            return false;
        c->ctrls = grown;
        c->ctrl_cap = new_cap;
    }
    c->ctrls[c->ctrl_count++] = *ev;
    return true;
}

static void
worker_flush_staging_to_pg(EchooIoWorker *w)
{
    EchooIoPipeline *pipe = w->pipe;
    EchooIoSubmitChunk *c = w->staging;
    if (!c || (c->pub_count == 0 && c->settle_count == 0 && c->ctrl_count == 0))
        return;
    w->staging = NULL;
    c->next = NULL;

    io_mutex_lock(&w->to_pg_lock);
    if (w->to_pg_tail)
        w->to_pg_tail->next = c;
    else
        w->to_pg_head = c;
    w->to_pg_tail = c;
    io_mutex_unlock(&w->to_pg_lock);

    /* Dekker wakeup protocol: increment pending BEFORE testing pg_wake_signaled. */
    io_atomic_add_int(&pipe->pg_pending_chunks, 1);
    if (io_atomic_exchange_int(&pipe->pg_wake_signaled, 1) == 0)
        io_wake_signal(&pipe->pg_wake);
}

static EchooIoReplyChunk *
reply_chunk_create(int thread_idx)
{
    EchooIoReplyChunk *c = calloc(1, sizeof(*c));
    if (!c)
        return NULL;
    c->thread_idx = thread_idx;
    return c;
}

static void
reply_chunk_reset(EchooIoReplyChunk *c)
{
    if (c->body_cap > ECHOO_IO_ARENA_SHRINK_LIMIT)
    {
        free(c->body_arena);
        c->body_arena = NULL;
        c->body_cap = 0;
    }
    c->body_used = 0;
    c->item_count = 0;
    c->next = NULL;
}

static void
reply_chunk_free(EchooIoReplyChunk *c)
{
    if (!c)
        return;
    free(c->items);
    free(c->body_arena);
    free(c);
}

static void
worker_wake_io(EchooIoWorker *w)
{
    if (io_atomic_exchange_int(&w->wake_signaled, 1) == 0)
        io_wake_signal(&w->wake);
}

/* -------------------------------------------------------------------------
 * I/O Thread-local receipt, link, and connection management
 * ------------------------------------------------------------------------- */

static EchooIoReceipt *
io_alloc_receipt(EchooIoWorker *w)
{
    EchooIoReceipt *r;
    if (w->receipt_freelist)
    {
        r = w->receipt_freelist;
        w->receipt_freelist = r->next;
        --w->receipt_freelist_count;
        memset(r, 0, sizeof(*r));
        return r;
    }
    return calloc(1, sizeof(*r));
}

static void
io_release_receipt(EchooIoWorker *w, EchooIoReceipt *r)
{
    if (!r)
        return;
    if (w->receipt_freelist_count < ECHOO_IO_RECEIPT_POOL_MAX)
    {
        r->next = w->receipt_freelist;
        w->receipt_freelist = r;
        ++w->receipt_freelist_count;
    }
    else
    {
        free(r);
    }
}

static void
io_drain_receipt_pool(EchooIoWorker *w)
{
    while (w->receipt_freelist)
    {
        EchooIoReceipt *next = w->receipt_freelist->next;
        free(w->receipt_freelist);
        w->receipt_freelist = next;
    }
    w->receipt_freelist_count = 0;
}

static void
io_link_append_receipt(EchooIoLink *link, EchooIoReceipt *r)
{
    r->prev = link->receipts_tail;
    r->next = NULL;
    if (link->receipts_tail)
        link->receipts_tail->next = r;
    else
        link->receipts = r;
    link->receipts_tail = r;
    ++link->inflight;
}

static void
io_link_remove_receipt(EchooIoLink *link, EchooIoReceipt *r)
{
    if (r->prev)
        r->prev->next = r->next;
    else
        link->receipts = r->next;
    if (r->next)
        r->next->prev = r->prev;
    else
        link->receipts_tail = r->prev;
    r->prev = NULL;
    r->next = NULL;
    --link->inflight;
}

static bool
io_link_push_pending_pub(EchooIoLink *link, uint64_t pub_seq, pn_delivery_t *delivery)
{
    int idx;
    if (link->pending_pubs_count >= link->pending_pubs_cap)
    {
        int old_cap = link->pending_pubs_cap;
        int new_cap = old_cap ? old_cap * 2 : 64;
        EchooIoPendingPub *grown = malloc(sizeof(*grown) * (size_t) new_cap);
        int i;
        if (!grown)
            return false;
        for (i = 0; i < link->pending_pubs_count; ++i)
            grown[i] = link->pending_pubs[(link->pending_pubs_head + i) % old_cap];
        free(link->pending_pubs);
        link->pending_pubs = grown;
        link->pending_pubs_head = 0;
        link->pending_pubs_cap = new_cap;
    }
    idx = (link->pending_pubs_head + link->pending_pubs_count) % link->pending_pubs_cap;
    link->pending_pubs[idx].pub_seq = pub_seq;
    link->pending_pubs[idx].delivery = delivery;
    ++link->pending_pubs_count;
    return true;
}

static pn_delivery_t *
io_link_pop_pending_pub(EchooIoLink *link, uint64_t pub_seq)
{
    int i;
    if (link->pending_pubs_count <= 0)
        return NULL;
    /* Fast path: exact FIFO head match (99.999% of cases). */
    if (link->pending_pubs[link->pending_pubs_head].pub_seq == pub_seq)
    {
        pn_delivery_t *d = link->pending_pubs[link->pending_pubs_head].delivery;
        link->pending_pubs_head = (link->pending_pubs_head + 1) % link->pending_pubs_cap;
        --link->pending_pubs_count;
        return d;
    }
    /* Slow scan fallback if out-of-order. */
    for (i = 1; i < link->pending_pubs_count; ++i)
    {
        int idx = (link->pending_pubs_head + i) % link->pending_pubs_cap;
        if (link->pending_pubs[idx].pub_seq == pub_seq)
        {
            pn_delivery_t *d = link->pending_pubs[idx].delivery;
            int j;
            for (j = i; j < link->pending_pubs_count - 1; ++j)
            {
                int cur = (link->pending_pubs_head + j) % link->pending_pubs_cap;
                int nxt = (link->pending_pubs_head + j + 1) % link->pending_pubs_cap;
                link->pending_pubs[cur] = link->pending_pubs[nxt];
            }
            --link->pending_pubs_count;
            return d;
        }
    }
    return NULL;
}

static void
io_conn_hash_insert(EchooIoWorker *w, EchooIoConn *conn)
{
    size_t bucket = (size_t) (conn->conn_id & (ECHOO_IO_CONN_HASH_BUCKETS - 1));
    conn->hash_next = w->conn_buckets[bucket];
    w->conn_buckets[bucket] = conn;
}

static void
io_conn_hash_remove(EchooIoWorker *w, EchooIoConn *conn)
{
    size_t bucket = (size_t) (conn->conn_id & (ECHOO_IO_CONN_HASH_BUCKETS - 1));
    EchooIoConn **cur = &w->conn_buckets[bucket];
    while (*cur)
    {
        if (*cur == conn)
        {
            *cur = conn->hash_next;
            conn->hash_next = NULL;
            return;
        }
        cur = &(*cur)->hash_next;
    }
}

static EchooIoConn *
io_conn_lookup(EchooIoWorker *w, uint64_t conn_id)
{
    size_t bucket = (size_t) (conn_id & (ECHOO_IO_CONN_HASH_BUCKETS - 1));
    EchooIoConn *c = w->conn_buckets[bucket];
    while (c)
    {
        if (c->conn_id == conn_id)
            return c;
        c = c->hash_next;
    }
    return NULL;
}

static EchooIoLink *
io_link_lookup(EchooIoConn *conn, uint64_t link_id)
{
    EchooIoLink *l = conn->links;
    while (l)
    {
        if (l->link_id == link_id)
            return l;
        l = l->next;
    }
    return NULL;
}

static void
io_connection_error(EchooIoConn *conn, const char *name, const char *message)
{
    pn_condition_t *condition = pn_connection_condition(conn->driver.connection);
    if (!conn->closing_at)
    {
        pn_condition_set_name(condition, name);
        pn_condition_set_description(condition, message);
        pn_connection_close(conn->driver.connection);
        conn->closing_at = io_now_ms();
        conn->write_dirty = true;
    }
}

static void
io_emit_link_closed(EchooIoWorker *w, uint64_t conn_id, uint64_t link_id)
{
    EchooIoCtrlEvent ev;
    memset(&ev, 0, sizeof(ev));
    ev.kind = ECHOO_IO_CTRL_LINK_CLOSED;
    ev.conn_id = conn_id;
    ev.link_id = link_id;
    (void) submit_chunk_push_ctrl(w, &ev);
}

static void
io_link_error(EchooIoWorker *w, EchooIoConn *conn, EchooIoLink *link,
              const char *name, const char *message)
{
    if (link->state == ECHOO_IO_LINK_CLOSED)
        return;
    pn_condition_set_name(pn_link_condition(link->link), name);
    pn_condition_set_description(pn_link_condition(link->link), message);
    pn_link_close(link->link);
    link->state = ECHOO_IO_LINK_CLOSED;
    conn->write_dirty = true;
    io_emit_link_closed(w, conn->conn_id, link->link_id);
}

static void
io_free_incoming(EchooIoPipeline *pipe, EchooIoLink *link)
{
    if (link->incoming_capacity > 0)
        io_atomic_sub_size(&pipe->inbound_bytes, link->incoming_capacity);
    free(link->incoming);
    link->incoming = NULL;
    link->incoming_size = 0;
    link->incoming_capacity = 0;
}

static void
io_free_link(EchooIoWorker *w, EchooIoConn *conn, EchooIoLink *link)
{
    EchooIoLink **cursor = &conn->links;
    EchooIoReceipt *r = link->receipts;
    while (*cursor && *cursor != link)
        cursor = &(*cursor)->next;
    if (*cursor)
        *cursor = link->next;
    while (r)
    {
        EchooIoReceipt *next = r->next;
        if (r->delivery)
            pn_delivery_set_context(r->delivery, NULL);
        io_release_receipt(w, r);
        r = next;
    }
    link->receipts = NULL;
    link->receipts_tail = NULL;
    io_free_incoming(w->pipe, link);
    free(link->pending_pubs);
    link->pending_pubs = NULL;
    if (link->link)
        pn_link_set_context(link->link, NULL);
    free(link->queue);
    free(link);
    if (conn->link_count > 0)
        --conn->link_count;
}

static size_t
io_calc_outgoing_bytes(EchooIoConn *conn)
{
    pn_session_t *session;
    size_t size = 0;
    for (session = pn_session_head(conn->driver.connection, 0); session;
         session = pn_session_next(session, 0))
        size += pn_session_outgoing_bytes(session);
    return size;
}

static void
io_refresh_connection_outgoing(EchooIoWorker *w, EchooIoConn *conn)
{
    EchooIoPipeline *pipe = w->pipe;
    size_t current = io_calc_outgoing_bytes(conn);
    size_t prev = conn->cached_outgoing_bytes;
    size_t msg_limit = (size_t) pipe->cfg.max_message_bytes;

    if (current != prev)
    {
        if (current > prev)
            io_atomic_add_size(&pipe->outgoing_bytes, current - prev);
        else
            io_atomic_sub_size(&pipe->outgoing_bytes, prev - current);
        conn->cached_outgoing_bytes = current;
        io_atomic_store_size(&pipe->conn_slots[conn->budget_slot].outgoing_bytes, current);
    }

    if (current >= msg_limit)
    {
        conn->out_paused = true;
    }
    else if (conn->out_paused)
    {
        EchooIoCtrlEvent ev;
        conn->out_paused = false;
        memset(&ev, 0, sizeof(ev));
        ev.kind = ECHOO_IO_CTRL_CONN_UNPAUSED;
        ev.conn_id = conn->conn_id;
        (void) submit_chunk_push_ctrl(w, &ev);
    }
}

static size_t
io_total_buffered_bytes(const EchooIoPipeline *pipe)
{
    return io_atomic_load_size(&pipe->inbound_bytes) +
           io_atomic_load_size(&pipe->outgoing_bytes) +
           io_atomic_load_size(&pipe->in_transit_out_bytes);
}

static int
io_max_publish_credit(const EchooIoPipeline *pipe)
{
    int target = io_min_int(pipe->cfg.max_inflight_per_link, ECHOO_IO_PUB_MAX_CREDIT);
    size_t buffered = io_total_buffered_bytes(pipe);
    size_t limit = (size_t) pipe->cfg.max_buffer_bytes;
    size_t max_msg = (size_t) pipe->cfg.max_message_bytes;
    if (target < 1)
        target = 1;
    if (buffered >= limit || limit - buffered < max_msg)
        return 1;
    if (limit - buffered < max_msg * 2)
        return io_min_int(target, 8);
    return target;
}

static void
io_update_publish_aimd(const EchooIoPipeline *pipe, EchooIoLink *link)
{
    int max_cap = io_max_publish_credit(pipe);
    if (link->dyn_credit_cap <= 0 || link->dyn_credit_cap > max_cap)
        link->dyn_credit_cap = max_cap;

    if (link->wave_unfused > 0)
    {
        /* Queue has an active consumer yet publish did not fuse (backlog
         * present or consumer credit exhausted): back off multiplicatively so
         * the consumer clears backlog and re-locks 100% Publish-and-Claim. */
        if (link->wave_fused == 0)
            link->dyn_credit_cap = link->dyn_credit_cap / 2;
        else
            link->dyn_credit_cap = (link->dyn_credit_cap * 3) / 4;
        if (link->dyn_credit_cap < 1)
            link->dyn_credit_cap = 1;
    }
    else if (link->wave_nocons > 0)
    {
        /* No active consumer (e.g. preload or unattached burst): full window. */
        link->dyn_credit_cap = max_cap;
    }
    else if (link->wave_fused > 0)
    {
        /* 100% fused wave: probe upward smoothly to track consumer ceiling. */
        if (link->dyn_credit_cap < 16)
            link->dyn_credit_cap *= 2;
        else
            link->dyn_credit_cap += (link->dyn_credit_cap >= 16) ? (link->dyn_credit_cap / 16) : 1;
        if (link->dyn_credit_cap > max_cap)
            link->dyn_credit_cap = max_cap;
    }

    link->wave_fused = 0;
    link->wave_unfused = 0;
    link->wave_nocons = 0;
}

static void
io_refill_publish_credit(EchooIoWorker *w, EchooIoConn *conn, EchooIoLink *link)
{
    int max_cap;
    int target;
    int current;
    int outstanding;
    if (!link || link->state != ECHOO_IO_LINK_OPEN || !link->publishing)
        return;
    io_update_publish_aimd(w->pipe, link);
    max_cap = io_max_publish_credit(w->pipe);
    target = io_min_int(link->dyn_credit_cap, max_cap);
    if (target < 1)
        target = 1;
    current = pn_link_credit(link->link);
    outstanding = (current > 0 ? current : 0) + link->pending_pubs_count;
    if (outstanding < target)
    {
        pn_link_flow(link->link, target - outstanding);
        conn->write_dirty = true;
    }
    link->pub_refill_needed = false;
}

static void
io_free_connection(EchooIoWorker *w, EchooIoConn *conn, bool notify_pg)
{
    EchooIoPipeline *pipe = w->pipe;

#ifndef _WIN32
    if (conn->epoll_added)
    {
        (void) epoll_ctl(w->epfd, EPOLL_CTL_DEL, conn->socket_fd, NULL);
        conn->epoll_added = false;
    }
#endif

    io_conn_hash_remove(w, conn);
    while (conn->links)
        io_free_link(w, conn, conn->links);

    if (conn->cached_outgoing_bytes > 0)
    {
        io_atomic_sub_size(&pipe->outgoing_bytes, conn->cached_outgoing_bytes);
        conn->cached_outgoing_bytes = 0;
    }
    io_atomic_store_size(&pipe->conn_slots[conn->budget_slot].outgoing_bytes, 0);

    if (notify_pg)
    {
        EchooIoCtrlEvent ev;
        memset(&ev, 0, sizeof(ev));
        ev.kind = ECHOO_IO_CTRL_CONN_CLOSED;
        ev.conn_id = conn->conn_id;
        (void) submit_chunk_push_ctrl(w, &ev);
    }

    io_closesocket(conn->socket_fd);
    pn_connection_driver_destroy(&conn->driver);
    free(conn);

    io_atomic_add_int(&w->conn_count, -1);
    io_atomic_add_int(&pipe->active_connections, -1);
}

/* -------------------------------------------------------------------------
 * I/O Thread Proton event handlers
 * ------------------------------------------------------------------------- */

static void
io_report_consumer_credit(EchooIoWorker *w, EchooIoConn *conn, EchooIoLink *link, bool force)
{
    int64_t limit;
    bool draining;
    EchooIoCtrlEvent ev;

    if (!link || link->publishing || link->state != ECHOO_IO_LINK_OPEN)
        return;

    limit = link->credit_base + (int64_t) pn_link_credit(link->link);
    draining = pn_link_get_drain(link->link);
    if (!force && limit == link->last_reported_credit_limit && draining == link->last_reported_drain)
        return;

    link->last_reported_credit_limit = limit;
    link->last_reported_drain = draining;
    memset(&ev, 0, sizeof(ev));
    ev.kind = ECHOO_IO_CTRL_CREDIT_UPDATE;
    ev.conn_id = conn->conn_id;
    ev.link_id = link->link_id;
    ev.credit_limit = limit;
    ev.draining = draining;
    (void) submit_chunk_push_ctrl(w, &ev);
}

static void
io_collect_incoming_delivery(EchooIoWorker *w, EchooIoConn *conn,
                             EchooIoLink *link, pn_delivery_t *delivery)
{
    EchooIoPipeline *pipe = w->pipe;
    size_t pending;
    ssize_t received;
    size_t buffered;
    size_t max_msg = (size_t) pipe->cfg.max_message_bytes;
    size_t max_buf = (size_t) pipe->cfg.max_buffer_bytes;
    size_t saved_body;
    size_t body_offset;
    size_t body_size;
    EchooIoPubReq req;

    if (link->state != ECHOO_IO_LINK_OPEN || !pn_delivery_readable(delivery))
        return;
    if (pn_link_credit(link->link) < 0)
    {
        io_link_error(w, conn, link, "amqp:link:transfer-limit-exceeded", "Publisher exceeded granted credit");
        return;
    }
    if (pn_delivery_settled(delivery))
    {
        io_link_error(w, conn, link, "amqp:precondition-failed", "Pre-settled publishing is not supported");
        return;
    }
    if (pn_delivery_aborted(delivery))
    {
        link->incoming_size = 0;
        if (link->incoming_capacity > ECHOO_IO_INCOMING_REUSE_LIMIT)
            io_free_incoming(pipe, link);
        pn_delivery_settle(delivery);
        link->pub_refill_needed = true;
        conn->write_dirty = true;
        return;
    }

    pending = pn_delivery_pending(delivery);
    buffered = io_total_buffered_bytes(pipe);
    if (pending > max_msg - link->incoming_size ||
        pending > max_buf - io_min_size(buffered, max_buf))
    {
        io_free_incoming(pipe, link);
        io_link_error(w, conn, link, "amqp:resource-limit-exceeded", "Message or buffer limit exceeded");
        return;
    }

    /* Fast path: complete single-frame message read directly into staging arena. */
    if (link->incoming_size == 0 && !pn_delivery_partial(delivery))
    {
        unsigned char *dst;
        if (pending == 0)
        {
            pn_condition_t *condition = pn_disposition_condition(pn_delivery_local(delivery));
            pn_condition_set_name(condition, "amqp:decode-error");
            pn_condition_set_description(condition, "Invalid encoded AMQP message");
            pn_delivery_update(delivery, PN_REJECTED);
            pn_delivery_settle(delivery);
            link->pub_refill_needed = true;
            conn->write_dirty = true;
            return;
        }
        if (!submit_chunk_ensure_staging(w))
        {
            io_link_error(w, conn, link, "amqp:resource-limit-exceeded", "Batch allocation failed");
            return;
        }
        saved_body = w->staging->body_used;
        if (!submit_chunk_reserve_body(pipe, w->staging, pending, &body_offset))
        {
            io_link_error(w, conn, link, "amqp:resource-limit-exceeded", "Message allocation failed");
            return;
        }
        dst = w->staging->body_arena + body_offset;
        received = pn_link_recv(link->link, (char *) dst, pending);
        if (received < 0)
        {
            submit_chunk_rollback_body(pipe, w->staging, saved_body);
            io_link_error(w, conn, link, "amqp:internal-error", "Message read failed");
            return;
        }
        if ((size_t) received < pending)
        {
            size_t diff = pending - (size_t) received;
            w->staging->body_used = saved_body + (size_t) received;
            w->staging->body_accounted -= diff;
            io_atomic_sub_size(&pipe->inbound_bytes, diff);
        }
        body_size = (size_t) received;
        if (pn_delivery_partial(delivery) || pn_delivery_pending(delivery))
        {
            /* Rare short read: spill into link->incoming and wait for remainder. */
            if (link->incoming_capacity < body_size)
            {
                unsigned char *grown = realloc(link->incoming, body_size);
                if (!grown)
                {
                    submit_chunk_rollback_body(pipe, w->staging, saved_body);
                    io_link_error(w, conn, link, "amqp:resource-limit-exceeded", "Message allocation failed");
                    return;
                }
                if (link->incoming_capacity > 0)
                    io_atomic_sub_size(&pipe->inbound_bytes, link->incoming_capacity);
                link->incoming = grown;
                link->incoming_capacity = body_size;
                io_atomic_add_size(&pipe->inbound_bytes, link->incoming_capacity);
            }
            memcpy(link->incoming, w->staging->body_arena + body_offset, body_size);
            link->incoming_size = body_size;
            submit_chunk_rollback_body(pipe, w->staging, saved_body);
            return;
        }
        if (!echoo_message_valid(w->staging->body_arena + body_offset, body_size))
        {
            pn_condition_t *condition = pn_disposition_condition(pn_delivery_local(delivery));
            submit_chunk_rollback_body(pipe, w->staging, saved_body);
            pn_condition_set_name(condition, "amqp:decode-error");
            pn_condition_set_description(condition, "Invalid encoded AMQP message");
            pn_delivery_update(delivery, PN_REJECTED);
            pn_delivery_settle(delivery);
            link->pub_refill_needed = true;
            conn->write_dirty = true;
            return;
        }
        memset(&req, 0, sizeof(req));
        req.conn_id = conn->conn_id;
        req.link_id = link->link_id;
        req.pub_seq = ++link->next_pub_seq;
        req.body_offset = body_offset;
        req.body_size = body_size;
        if (!submit_chunk_intern_str(w->staging, link->queue, &req.queue_offset) ||
            !submit_chunk_intern_str(w->staging, conn->identity, &req.identity_offset) ||
            !io_link_push_pending_pub(link, req.pub_seq, delivery) ||
            !submit_chunk_push_pub(w, &req))
        {
            submit_chunk_rollback_body(pipe, w->staging, saved_body);
            io_link_error(w, conn, link, "amqp:resource-limit-exceeded", "Batch allocation failed");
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
            if (new_cap > max_msg)
                new_cap = needed;
            grown = realloc(link->incoming, new_cap);
            if (!grown)
            {
                io_link_error(w, conn, link, "amqp:resource-limit-exceeded", "Message allocation failed");
                return;
            }
            if (link->incoming_capacity > 0)
                io_atomic_sub_size(&pipe->inbound_bytes, link->incoming_capacity);
            link->incoming = grown;
            link->incoming_capacity = new_cap;
            io_atomic_add_size(&pipe->inbound_bytes, link->incoming_capacity);
        }
        received = pn_link_recv(link->link, (char *) link->incoming + link->incoming_size, pending);
        if (received < 0)
        {
            io_link_error(w, conn, link, "amqp:internal-error", "Message read failed");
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
        if (link->incoming_capacity > ECHOO_IO_INCOMING_REUSE_LIMIT)
            io_free_incoming(pipe, link);
        pn_delivery_settle(delivery);
        link->pub_refill_needed = true;
        conn->write_dirty = true;
        return;
    }

    if (!submit_chunk_ensure_staging(w))
    {
        io_link_error(w, conn, link, "amqp:resource-limit-exceeded", "Batch allocation failed");
        return;
    }
    saved_body = w->staging->body_used;
    if (!submit_chunk_reserve_body(pipe, w->staging, body_size, &body_offset))
    {
        io_link_error(w, conn, link, "amqp:resource-limit-exceeded", "Message allocation failed");
        return;
    }
    memcpy(w->staging->body_arena + body_offset, link->incoming, body_size);
    link->incoming_size = 0;
    if (link->incoming_capacity > ECHOO_IO_INCOMING_REUSE_LIMIT)
        io_free_incoming(pipe, link);

    memset(&req, 0, sizeof(req));
    req.conn_id = conn->conn_id;
    req.link_id = link->link_id;
    req.pub_seq = ++link->next_pub_seq;
    req.body_offset = body_offset;
    req.body_size = body_size;
    if (!submit_chunk_intern_str(w->staging, link->queue, &req.queue_offset) ||
        !submit_chunk_intern_str(w->staging, conn->identity, &req.identity_offset) ||
        !io_link_push_pending_pub(link, req.pub_seq, delivery) ||
        !submit_chunk_push_pub(w, &req))
    {
        submit_chunk_rollback_body(pipe, w->staging, saved_body);
        io_link_error(w, conn, link, "amqp:resource-limit-exceeded", "Batch allocation failed");
        return;
    }
    pn_link_advance(link->link);
}

static void
io_collect_settlement(EchooIoWorker *w, EchooIoConn *conn,
                      EchooIoLink *link, pn_delivery_t *delivery)
{
    EchooIoReceipt *r = (EchooIoReceipt *) pn_delivery_get_context(delivery);
    uint64_t state;
    uint8_t outcome;
    EchooIoSettleReq req;

    if (!r || r->settling || link->state != ECHOO_IO_LINK_OPEN || !pn_delivery_updated(delivery))
        return;

    state = pn_delivery_remote_state(delivery);
    switch (state)
    {
        case PN_ACCEPTED: outcome = 0; break; /* ECHOO_OUTCOME_ACCEPTED */
        case PN_RELEASED: outcome = 1; break; /* ECHOO_OUTCOME_RELEASED */
        case PN_REJECTED: outcome = 2; break; /* ECHOO_OUTCOME_REJECTED */
        case PN_MODIFIED: outcome = 3; break; /* ECHOO_OUTCOME_MODIFIED */
        case 0:
            if (pn_delivery_settled(delivery))
                io_link_error(w, conn, link, "amqp:precondition-failed", "Settlement requires an explicit outcome");
            pn_delivery_clear(delivery);
            return;
        default:
            io_link_error(w, conn, link, "amqp:not-implemented", "Transactional and non-terminal outcomes are not supported");
            return;
    }

    pn_delivery_clear(delivery);
    if (!submit_chunk_ensure_staging(w))
    {
        io_link_error(w, conn, link, "amqp:resource-limit-exceeded", "Settlement batch allocation failed");
        return;
    }
    memset(&req, 0, sizeof(req));
    req.conn_id = conn->conn_id;
    req.link_id = link->link_id;
    req.msg_id = r->msg_id;
    req.generation = r->generation;
    req.remote_state = state;
    req.owner = link->owner;
    req.outcome = outcome;
    if (!submit_chunk_intern_str(w->staging, link->queue, &req.queue_offset) ||
        !submit_chunk_intern_str(w->staging, conn->identity, &req.identity_offset) ||
        !submit_chunk_push_settle(w, &req))
    {
        io_link_error(w, conn, link, "amqp:resource-limit-exceeded", "Settlement batch allocation failed");
        return;
    }
    r->settling = true;
}

static void
io_begin_open_link(EchooIoWorker *w, EchooIoConn *conn, pn_link_t *pnlink)
{
    EchooIoPipeline *pipe = w->pipe;
    bool publishing = pn_link_is_receiver(pnlink);
    pn_terminus_t *remote = publishing ? pn_link_remote_target(pnlink) : pn_link_remote_source(pnlink);
    const char *queue = pn_terminus_get_address(remote);
    EchooIoLink *link;
    EchooIoCtrlEvent ev;

    if (conn->link_count >= pipe->cfg.max_links_per_conn || !io_valid_queue(queue) ||
        pn_terminus_is_dynamic(remote) || pn_terminus_get_type(remote) == PN_COORDINATOR ||
        pn_terminus_get_durability(remote) != PN_NONDURABLE ||
        pn_data_size(pn_terminus_filter(remote)) != 0 ||
        pn_terminus_get_distribution_mode(remote) == PN_DIST_MODE_COPY ||
        pn_link_remote_snd_settle_mode(pnlink) == PN_SND_SETTLED)
    {
        pn_condition_set_name(pn_link_condition(pnlink), "amqp:invalid-field");
        pn_condition_set_description(pn_link_condition(pnlink),
                                     "A named queue and unsettled delivery are required; link limit may also be reached");
        pn_link_close(pnlink);
        io_connection_error(conn, "amqp:invalid-field", "Attach rejected");
        return;
    }

    if (!submit_chunk_ensure_staging(w))
    {
        io_connection_error(conn, "amqp:resource-limit-exceeded", "Link allocation failed");
        return;
    }

    link = calloc(1, sizeof(*link));
    if (!link)
    {
        io_connection_error(conn, "amqp:resource-limit-exceeded", "Link allocation failed");
        return;
    }
    link->queue = strdup(queue);
    if (!link->queue)
    {
        free(link);
        io_connection_error(conn, "amqp:resource-limit-exceeded", "Link allocation failed");
        return;
    }
    /* Encode thread_idx in top 8 bits so link_id is globally unique across threads. */
    link->link_id = ((uint64_t) (w->thread_idx + 1) << 56) | (++w->next_link_seq);
    link->link = pnlink;
    link->publishing = publishing;
    link->state = ECHOO_IO_LINK_AUTH_PENDING;
    link->next = conn->links;
    conn->links = link;
    ++conn->link_count;
    pn_link_set_context(pnlink, link);

    memset(&ev, 0, sizeof(ev));
    ev.kind = ECHOO_IO_CTRL_AUTH_REQ;
    ev.conn_id = conn->conn_id;
    ev.link_id = link->link_id;
    ev.publishing = publishing;
    ev.remote_max_bytes = pn_link_remote_max_message_size(pnlink);
    if (!submit_chunk_intern_str(w->staging, queue, &ev.queue_offset) ||
        !submit_chunk_intern_str(w->staging, conn->identity, &ev.identity_offset) ||
        !submit_chunk_push_ctrl(w, &ev))
    {
        io_free_link(w, conn, link);
        io_connection_error(conn, "amqp:resource-limit-exceeded", "Auth request allocation failed");
        return;
    }
}

static void
io_process_event(EchooIoWorker *w, EchooIoConn *conn, pn_event_t *event)
{
    EchooIoPipeline *pipe = w->pipe;
    pn_link_t *pnlink = pn_event_link(event);
    EchooIoLink *link = pnlink ? (EchooIoLink *) pn_link_get_context(pnlink) : NULL;

    switch (pn_event_type(event))
    {
        case PN_CONNECTION_INIT:
            pn_connection_set_container(conn->driver.connection, "echoo_pgmq");
            break;

        case PN_CONNECTION_REMOTE_OPEN:
        {
            pn_ssl_t *ssl = pn_ssl(conn->driver.transport);
            const char *identity = pn_ssl_get_remote_subject_subfield(ssl, PN_SSL_CERT_SUBJECT_COMMON_NAME);
            if (!pn_transport_is_encrypted(conn->driver.transport) ||
                pn_ssl_get_ssf(ssl) < 128 || !io_valid_identity(identity))
            {
                io_connection_error(conn, "amqp:unauthorized-access",
                                    "Verified client certificate with a principal CN is required");
                break;
            }
            io_strlcpy(conn->identity, identity, sizeof(conn->identity));
            conn->authenticated = true;
            pn_connection_open(conn->driver.connection);
            conn->write_dirty = true;
            break;
        }

        case PN_SESSION_REMOTE_OPEN:
            if (!conn->authenticated || ++conn->session_count > ECHOO_IO_MAX_SESSIONS)
            {
                io_connection_error(conn, "amqp:resource-limit-exceeded",
                                    "Connection authentication or session limit failed");
                break;
            }
            pn_session_set_incoming_capacity(pn_event_session(event),
                                             io_min_size((size_t) pipe->cfg.max_buffer_bytes,
                                                         (size_t) ECHOO_IO_SESSION_INCOMING_CAP));
            pn_session_set_outgoing_window(pn_event_session(event), ECHOO_IO_SESSION_OUTGOING_WIN);
            pn_session_open(pn_event_session(event));
            conn->write_dirty = true;
            break;

        case PN_LINK_REMOTE_OPEN:
            if (conn->authenticated && !conn->closing_at)
                io_begin_open_link(w, conn, pnlink);
            break;

        case PN_LINK_FLOW:
            if (link && !link->publishing && link->state == ECHOO_IO_LINK_OPEN &&
                conn->authenticated && !conn->closing_at)
                io_report_consumer_credit(w, conn, link, false);
            break;

        case PN_DELIVERY:
            if (link && conn->authenticated && !conn->closing_at)
            {
                if (pn_link_is_receiver(pnlink))
                    io_collect_incoming_delivery(w, conn, link, pn_event_delivery(event));
                else
                    io_collect_settlement(w, conn, link, pn_event_delivery(event));
            }
            break;

        case PN_LINK_REMOTE_CLOSE:
        case PN_LINK_REMOTE_DETACH:
            pn_link_close(pnlink);
            conn->write_dirty = true;
            if (link)
            {
                io_emit_link_closed(w, conn->conn_id, link->link_id);
                io_free_link(w, conn, link);
            }
            pn_link_free(pnlink);
            break;

        case PN_SESSION_REMOTE_CLOSE:
        {
            pn_session_t *session = pn_event_session(event);
            EchooIoLink *item = conn->links;
            while (item)
            {
                EchooIoLink *next = item->next;
                if (item->link && pn_link_session(item->link) == session)
                {
                    io_emit_link_closed(w, conn->conn_id, item->link_id);
                    io_free_link(w, conn, item);
                }
                item = next;
            }
            pn_session_close(session);
            pn_session_free(session);
            if (conn->session_count > 0)
                --conn->session_count;
            conn->write_dirty = true;
            break;
        }

        case PN_CONNECTION_REMOTE_CLOSE:
            pn_connection_close(conn->driver.connection);
            conn->closing_at = io_now_ms();
            conn->write_dirty = true;
            break;

        case PN_TRANSPORT_ERROR:
            conn->failed = true;
            break;

        default:
            break;
    }
}

/* -------------------------------------------------------------------------
 * I/O Thread socket read / write & Proton event driver
 * ------------------------------------------------------------------------- */

static bool
io_flush_connection_write(EchooIoWorker *w, EchooIoConn *conn)
{
    size_t total_written = 0;
    while (total_written < (size_t) ECHOO_IO_WRITE_BUDGET_PER_TURN && !conn->failed)
    {
        pn_bytes_t buffer = pn_connection_driver_write_buffer(&conn->driver);
        int to_write;
        int written;
        if (!buffer.size)
            break;
        to_write = (int) io_min_size(buffer.size,
                                     (size_t) ECHOO_IO_WRITE_BUDGET_PER_TURN - total_written);
        if (to_write > ECHOO_IO_CHUNK_BYTES)
            to_write = ECHOO_IO_CHUNK_BYTES;
#ifdef _WIN32
        written = send((SOCKET) conn->socket_fd, buffer.start, to_write, 0);
#else
        written = (int) send(conn->socket_fd, buffer.start, (size_t) to_write, 0);
#endif
        if (written > 0)
        {
            pn_connection_driver_write_done(&conn->driver, (size_t) written);
            total_written += (size_t) written;
            if (written < to_write)
                break;
        }
        else if (written < 0)
        {
            if (!io_would_block())
                conn->failed = true;
            break;
        }
        else
        {
            break;
        }
    }
    conn->write_dirty = false;
    io_refresh_connection_outgoing(w, conn);
    return total_written >= (size_t) ECHOO_IO_WRITE_BUDGET_PER_TURN &&
           !conn->failed &&
           pn_connection_driver_write_buffer(&conn->driver).size > 0;
}

static bool
io_service_connection_read_and_events(EchooIoWorker *w, EchooIoConn *conn)
{
    size_t total_read = 0;
    int total_events = 0;
    int start_pubs = w->staging ? w->staging->pub_count : 0;
    int start_settles = w->staging ? w->staging->settle_count : 0;
    bool hit_budget = false;

    while (!conn->failed)
    {
        bool read_any = false;
        bool read_blocked = false;

        /* 1. Drain any pending Proton events first so read buffer opens up. */
        while (total_events < ECHOO_IO_EVENTS_PER_TURN && !conn->failed)
        {
            int cur_pubs = w->staging ? w->staging->pub_count : 0;
            int cur_settles = w->staging ? w->staging->settle_count : 0;
            pn_event_t *event;

            if ((cur_pubs - start_pubs) >= ECHOO_IO_CONN_MAX_PUBS_TURN ||
                (cur_settles - start_settles) >= ECHOO_IO_CONN_MAX_SETTLES_TURN)
            {
                hit_budget = true;
                break;
            }
            event = pn_connection_driver_next_event(&conn->driver);
            if (!event)
                break;
            ++total_events;
            io_process_event(w, conn, event);
        }

        if (hit_budget || total_events >= ECHOO_IO_EVENTS_PER_TURN || conn->failed)
        {
            if (!conn->failed && (hit_budget || pn_connection_driver_has_event(&conn->driver)))
                hit_budget = true;
            break;
        }

        /* 2. Read raw TLS ciphertext from socket into Proton driver. */
        while (total_read < (size_t) ECHOO_IO_READ_BUDGET_PER_TURN && !conn->failed)
        {
            pn_rwbytes_t buffer = pn_connection_driver_read_buffer(&conn->driver);
            int to_read;
            int n;
            if (!buffer.size)
                break;
            to_read = (int) io_min_size(buffer.size,
                                        (size_t) ECHOO_IO_READ_BUDGET_PER_TURN - total_read);
            if (to_read > ECHOO_IO_CHUNK_BYTES)
                to_read = ECHOO_IO_CHUNK_BYTES;
#ifdef _WIN32
            n = recv((SOCKET) conn->socket_fd, buffer.start, to_read, 0);
#else
            n = (int) recv(conn->socket_fd, buffer.start, (size_t) to_read, 0);
#endif
            if (n > 0)
            {
                pn_connection_driver_read_done(&conn->driver, (size_t) n);
                total_read += (size_t) n;
                read_any = true;
                if (n < to_read)
                {
                    read_blocked = true;
                    break;
                }
            }
            else if (n == 0)
            {
                pn_connection_driver_read_close(&conn->driver);
                read_blocked = true;
                break;
            }
            else
            {
                if (!io_would_block())
                    conn->failed = true;
                read_blocked = true;
                break;
            }
        }

        /* 3. Drive newly decrypted Proton events. */
        while (total_events < ECHOO_IO_EVENTS_PER_TURN && !conn->failed)
        {
            int cur_pubs = w->staging ? w->staging->pub_count : 0;
            int cur_settles = w->staging ? w->staging->settle_count : 0;
            pn_event_t *event;

            if ((cur_pubs - start_pubs) >= ECHOO_IO_CONN_MAX_PUBS_TURN ||
                (cur_settles - start_settles) >= ECHOO_IO_CONN_MAX_SETTLES_TURN)
            {
                hit_budget = true;
                break;
            }
            event = pn_connection_driver_next_event(&conn->driver);
            if (!event)
                break;
            ++total_events;
            io_process_event(w, conn, event);
        }

        if (total_read >= (size_t) ECHOO_IO_READ_BUDGET_PER_TURN)
        {
            hit_budget = true;
            break;
        }
        if (read_blocked || !read_any || hit_budget ||
            total_events >= ECHOO_IO_EVENTS_PER_TURN)
            break;
    }

    /* Refill credits for any aborted/invalid deliveries rejected locally. */
    if (!conn->failed)
    {
        EchooIoLink *link;
        for (link = conn->links; link; link = link->next)
            if (link->pub_refill_needed)
                io_refill_publish_credit(w, conn, link);
        if (conn->write_dirty || pn_connection_driver_write_buffer(&conn->driver).size > 0)
        {
            if (io_flush_connection_write(w, conn))
                hit_budget = true;
        }
    }

    conn->has_more_io = hit_budget && !conn->failed;
    return conn->has_more_io;
}

/* -------------------------------------------------------------------------
 * I/O Thread reply processing (PG -> I/O)
 * ------------------------------------------------------------------------- */

static void
io_send_claimed_delivery(EchooIoWorker *w, EchooIoConn *conn, EchooIoLink *link,
                         const EchooIoReplyItem *item, const unsigned char *body,
                         int64_t now)
{
    uint64_t remote_max;
    EchooIoReceipt *r;
    char tag[48];
    int tag_size;
    ssize_t sent;

    if (link->state != ECHOO_IO_LINK_OPEN || conn->failed)
        return;

    remote_max = pn_link_remote_max_message_size(link->link);
    if (item->size_exceeded || (remote_max && item->body_size > remote_max))
    {
        io_link_error(w, conn, link, "amqp:link:message-size-exceeded",
                      "Stored message exceeds receiver's maximum");
        return;
    }
    r = io_alloc_receipt(w);
    if (!r)
    {
        io_link_error(w, conn, link, "amqp:resource-limit-exceeded", "Receipt allocation failed");
        return;
    }
    tag_size = snprintf(tag, sizeof(tag), "%" PRId64 ":%" PRId64, item->msg_id, item->generation);
    r->delivery = pn_delivery(link->link, pn_dtag(tag, (size_t) tag_size));
    if (!r->delivery)
    {
        io_release_receipt(w, r);
        io_link_error(w, conn, link, "amqp:resource-limit-exceeded", "Delivery allocation failed");
        return;
    }
    r->msg_id = item->msg_id;
    r->generation = item->generation;
    r->deadline = now + (int64_t) w->pipe->cfg.visibility_seconds * 1000;
    io_link_append_receipt(link, r);
    pn_delivery_set_context(r->delivery, r);

    sent = pn_link_send(link->link, (const char *) body, item->body_size);
    if (sent < 0 || (size_t) sent != item->body_size)
    {
        io_link_error(w, conn, link, "amqp:internal-error", "Message transfer could not be buffered");
        return;
    }
    pn_link_advance(link->link);
    link->credit_base += 1;
    conn->write_dirty = true;
}

static void
io_process_reply_chunk(EchooIoWorker *w, EchooIoReplyChunk *chunk, int64_t now)
{
    EchooIoPipeline *pipe = w->pipe;
    int i;

    for (i = 0; i < chunk->item_count; ++i)
    {
        const EchooIoReplyItem *item = &chunk->items[i];
        EchooIoConn *conn = io_conn_lookup(w, item->conn_id);
        EchooIoLink *link = conn ? io_link_lookup(conn, item->link_id) : NULL;

        if (item->kind == ECHOO_IO_REPLY_CLAIM)
        {
            /* Always release global in-transit bytes even if conn closed. */
            if (item->body_size > 0)
            {
                io_atomic_sub_size(&pipe->in_transit_out_bytes, item->body_size);
                if (conn)
                    io_atomic_sub_size(&pipe->conn_slots[conn->budget_slot].in_transit_bytes,
                                       item->body_size);
            }
            if (conn && link && !conn->failed && link->state == ECHOO_IO_LINK_OPEN)
            {
                const unsigned char *body = chunk->body_arena + item->body_offset;
                io_send_claimed_delivery(w, conn, link, item, body, now);
            }
            continue;
        }

        if (!conn || !link)
            continue;

        switch (item->kind)
        {
            case ECHOO_IO_REPLY_AUTH:
            {
                pn_link_t *pnlink = link->link;
                if (link->state != ECHOO_IO_LINK_AUTH_PENDING)
                    break;
                if (!item->ok)
                {
                    pn_condition_set_name(pn_link_condition(pnlink), "amqp:unauthorized-access");
                    pn_condition_set_description(pn_link_condition(pnlink),
                                                 "Queue not available to this certificate principal");
                    pn_link_close(pnlink);
                    /* Detach EchooIoLink without pn_link_free so peer detach or
                     * driver_destroy frees Proton state safely (no double-free). */
                    io_free_link(w, conn, link);
                    io_connection_error(conn, "amqp:unauthorized-access", "Queue access denied");
                    break;
                }
                link->owner = item->owner;
                link->state = ECHOO_IO_LINK_OPEN;
                pn_terminus_copy(pn_link_source(pnlink), pn_link_remote_source(pnlink));
                pn_terminus_copy(pn_link_target(pnlink), pn_link_remote_target(pnlink));
                pn_link_set_snd_settle_mode(pnlink, PN_SND_UNSETTLED);
                pn_link_set_rcv_settle_mode(pnlink,
                                            link->publishing ? PN_RCV_FIRST : pn_link_remote_rcv_settle_mode(pnlink));
                pn_link_set_max_message_size(pnlink, (uint64_t) pipe->cfg.max_message_bytes);
                pn_link_open(pnlink);
                conn->write_dirty = true;
                if (link->publishing)
                {
                    link->dyn_credit_cap = io_max_publish_credit(pipe);
                    pn_link_flow(pnlink, link->dyn_credit_cap);
                }
                else if (pn_link_credit(pnlink) > 0 || pn_link_get_drain(pnlink))
                    io_report_consumer_credit(w, conn, link, true);
                break;
            }

            case ECHOO_IO_REPLY_SETTLE:
            {
                EchooIoReceipt *r = link->receipts;
                while (r)
                {
                    if (r->msg_id == item->msg_id && r->generation == item->generation)
                        break;
                    r = r->next;
                }
                if (!r)
                    break;
                if (item->ok)
                {
                    if (link->state == ECHOO_IO_LINK_OPEN && !conn->failed)
                    {
                        pn_delivery_update(r->delivery, item->remote_state);
                        pn_delivery_settle(r->delivery);
                        conn->write_dirty = true;
                    }
                    pn_delivery_set_context(r->delivery, NULL);
                    io_link_remove_receipt(link, r);
                    io_release_receipt(w, r);
                }
                else
                {
                    r->settling = false;
                    if (link->state == ECHOO_IO_LINK_OPEN && !conn->failed)
                        io_link_error(w, conn, link, "amqp:precondition-failed",
                                      "Receipt expired or settlement was not committed");
                }
                break;
            }

            case ECHOO_IO_REPLY_PUB:
            {
                pn_delivery_t *delivery = io_link_pop_pending_pub(link, item->pub_seq);
                if (!delivery)
                    break;
                if (link->state == ECHOO_IO_LINK_OPEN && !conn->failed)
                {
                    if (item->ok)
                    {
                        pn_delivery_update(delivery, PN_ACCEPTED);
                        if (item->pub_feedback == ECHOO_IO_PUB_FB_FUSED)
                            ++link->wave_fused;
                        else if (item->pub_feedback == ECHOO_IO_PUB_FB_UNFUSED)
                            ++link->wave_unfused;
                        else
                            ++link->wave_nocons;
                    }
                    else
                    {
                        pn_condition_t *condition = pn_disposition_condition(pn_delivery_local(delivery));
                        pn_condition_set_name(condition, "amqp:resource-limit-exceeded");
                        pn_condition_set_description(condition,
                                                     "Queue rejected the publish; retry after checking authorization and capacity");
                        pn_delivery_update(delivery, PN_REJECTED);
                    }
                    pn_delivery_settle(delivery);
                    link->pub_refill_needed = true;
                    conn->write_dirty = true;
                }
                break;
            }

            case ECHOO_IO_REPLY_DRAIN:
            {
                if (link->state == ECHOO_IO_LINK_OPEN && !conn->failed)
                {
                    int drained = 0;
                    EchooIoCtrlEvent ev;
                    if (pn_link_get_drain(link->link))
                    {
                        drained = pn_link_drained(link->link);
                        link->credit_base += drained;
                        conn->write_dirty = true;
                    }
                    link->last_reported_credit_limit = link->credit_base + (int64_t) pn_link_credit(link->link);
                    link->last_reported_drain = pn_link_get_drain(link->link);
                    memset(&ev, 0, sizeof(ev));
                    ev.kind = ECHOO_IO_CTRL_DRAIN_ACK;
                    ev.conn_id = conn->conn_id;
                    ev.link_id = link->link_id;
                    ev.drained_delta = drained;
                    ev.credit_limit = link->last_reported_credit_limit;
                    ev.draining = link->last_reported_drain;
                    (void) submit_chunk_push_ctrl(w, &ev);
                }
                break;
            }

            case ECHOO_IO_REPLY_LINK_ERROR:
            {
                if (link->state == ECHOO_IO_LINK_OPEN && !conn->failed)
                {
                    if (item->error_code == ECHOO_IO_LINK_ERR_LEASE_EXPIRED)
                        io_link_error(w, conn, link, "amqp:resource-limit-exceeded",
                                      "Delivery lease expired; reconnect to receive again");
                    else
                        io_link_error(w, conn, link, "amqp:internal-error", "Queue claim failed");
                }
                break;
            }

            default:
                break;
        }
    }
}

static void
worker_drain_accepts(EchooIoWorker *w, int64_t now)
{
    EchooIoPipeline *pipe = w->pipe;
    EchooIoAcceptNode *list = NULL;
    EchooIoAcceptNode *node;

    if (io_atomic_load_int(&w->accept_pending) == 0)
        return;

    io_mutex_lock(&w->accept_lock);
    list = w->accept_head;
    w->accept_head = NULL;
    w->accept_tail = NULL;
    io_atomic_store_int(&w->accept_pending, 0);
    io_mutex_unlock(&w->accept_lock);

    while ((node = list) != NULL)
    {
        EchooIoConn *conn;
        list = node->next;

        conn = calloc(1, sizeof(*conn));
        if (!conn)
        {
            EchooIoCtrlEvent ev;
            io_closesocket(node->socket_fd);
            memset(&ev, 0, sizeof(ev));
            ev.kind = ECHOO_IO_CTRL_CONN_CLOSED;
            ev.conn_id = node->conn_id;
            (void) submit_chunk_push_ctrl(w, &ev);
            io_atomic_add_int(&w->conn_count, -1);
            io_atomic_add_int(&pipe->active_connections, -1);
            free(node);
            continue;
        }
        conn->conn_id = node->conn_id;
        conn->budget_slot = node->budget_slot;
        conn->socket_fd = node->socket_fd;
        conn->created_at = now;

        if (pn_connection_driver_init(&conn->driver, NULL, NULL) != 0)
        {
            EchooIoCtrlEvent ev;
            io_closesocket(conn->socket_fd);
            free(conn);
            memset(&ev, 0, sizeof(ev));
            ev.kind = ECHOO_IO_CTRL_CONN_CLOSED;
            ev.conn_id = node->conn_id;
            (void) submit_chunk_push_ctrl(w, &ev);
            io_atomic_add_int(&w->conn_count, -1);
            io_atomic_add_int(&pipe->active_connections, -1);
            free(node);
            continue;
        }
        pn_transport_set_server(conn->driver.transport);
        pn_transport_require_encryption(conn->driver.transport, true);
        pn_transport_set_max_frame(conn->driver.transport, ECHOO_IO_FRAME_BYTES);
        pn_transport_set_channel_max(conn->driver.transport, ECHOO_IO_MAX_SESSIONS - 1);
        pn_transport_set_idle_timeout(conn->driver.transport, (pn_millis_t) pipe->cfg.idle_timeout_ms);
        pn_sasl_allowed_mechs(pn_sasl(conn->driver.transport), "ANONYMOUS EXTERNAL");
        pn_sasl_set_allow_insecure_mechs(pn_sasl(conn->driver.transport), false);
        if (pn_ssl_init(pn_ssl(conn->driver.transport), w->tls_domain, NULL) != 0)
        {
            EchooIoCtrlEvent ev;
            io_closesocket(conn->socket_fd);
            pn_connection_driver_destroy(&conn->driver);
            free(conn);
            memset(&ev, 0, sizeof(ev));
            ev.kind = ECHOO_IO_CTRL_CONN_CLOSED;
            ev.conn_id = node->conn_id;
            (void) submit_chunk_push_ctrl(w, &ev);
            io_atomic_add_int(&w->conn_count, -1);
            io_atomic_add_int(&pipe->active_connections, -1);
            free(node);
            continue;
        }
        conn->next = w->conns;
        w->conns = conn;
        io_conn_hash_insert(w, conn);
        conn->has_more_io = true; /* Drive PN_CONNECTION_INIT immediately. */
        free(node);
    }
}

static void
worker_drain_from_pg(EchooIoWorker *w, int64_t now)
{
    EchooIoReplyChunk *list = NULL;
    EchooIoReplyChunk *chunk;
    EchooIoConn *conn;

    if (io_atomic_load_int(&w->from_pg_pending) == 0)
        return;

    io_mutex_lock(&w->from_pg_lock);
    list = w->from_pg_head;
    w->from_pg_head = NULL;
    w->from_pg_tail = NULL;
    io_atomic_store_int(&w->from_pg_pending, 0);
    io_mutex_unlock(&w->from_pg_lock);

    while ((chunk = list) != NULL)
    {
        list = chunk->next;
        io_process_reply_chunk(w, chunk, now);
        reply_chunk_reset(chunk);

        io_mutex_lock(&w->from_pg_lock);
        if (w->reply_free_count < ECHOO_IO_CHUNK_POOL_MAX)
        {
            chunk->next = w->reply_free_head;
            w->reply_free_head = chunk;
            ++w->reply_free_count;
            chunk = NULL;
        }
        io_mutex_unlock(&w->from_pg_lock);
        if (chunk)
            reply_chunk_free(chunk);
    }

    /* Immediately refill credits and flush TLS output for all dirty connections! */
    for (conn = w->conns; conn; conn = conn->next)
    {
        EchooIoLink *link;
        if (conn->failed)
            continue;
        for (link = conn->links; link; link = link->next)
            if (link->pub_refill_needed)
                io_refill_publish_credit(w, conn, link);
        if (conn->write_dirty || pn_connection_driver_write_buffer(&conn->driver).size > 0)
        {
            if (io_flush_connection_write(w, conn))
                conn->has_more_io = true;
        }
    }
}

/* -------------------------------------------------------------------------
 * I/O Worker thread main loop (Linux epoll / Windows WSAPoll)
 * ------------------------------------------------------------------------- */

static int
worker_maintain_and_calc_timeout(EchooIoWorker *w, int64_t now)
{
    EchooIoPipeline *pipe = w->pipe;
    EchooIoConn **cursor = &w->conns;
    EchooIoConn *conn;
    int timeout_ms = -1;

    while ((conn = *cursor) != NULL)
    {
        pn_timestamp_t next_tick;
        EchooIoLink *link;

        /* Check lease expiry on consumer receipts. */
        if (!conn->failed && !conn->closing_at)
        {
            for (link = conn->links; link; link = link->next)
            {
                if (link->state == ECHOO_IO_LINK_OPEN && !link->publishing && link->receipts)
                {
                    if (now >= link->receipts->deadline)
                    {
                        io_link_error(w, conn, link, "amqp:resource-limit-exceeded",
                                      "Delivery lease expired; reconnect to receive again");
                    }
                    else
                    {
                        int64_t rem = link->receipts->deadline - now;
                        if (timeout_ms < 0 || rem < timeout_ms)
                            timeout_ms = (rem > INT_MAX) ? INT_MAX : (int) rem;
                    }
                }
            }
        }

        /* Tick Proton transport idle timers. */
        next_tick = pn_transport_tick(conn->driver.transport, now);
        if (next_tick > 0)
        {
            int64_t rem = next_tick - now;
            if (rem < 1)
                rem = 1;
            if (timeout_ms < 0 || rem < timeout_ms)
                timeout_ms = (rem > INT_MAX) ? INT_MAX : (int) rem;
        }

        if (!conn->authenticated)
        {
            int64_t rem = (conn->created_at + pipe->cfg.idle_timeout_ms) - now;
            if (rem <= 0)
                conn->failed = true;
            else if (timeout_ms < 0 || rem < timeout_ms)
                timeout_ms = (rem > INT_MAX) ? INT_MAX : (int) rem;
        }
        if (conn->closing_at)
        {
            int64_t rem = (conn->closing_at + ECHOO_IO_CLOSE_GRACE_MS) - now;
            if (rem <= 0)
                conn->failed = true;
            else if (timeout_ms < 0 || rem < timeout_ms)
                timeout_ms = (rem > INT_MAX) ? INT_MAX : (int) rem;
        }

        if (!conn->failed &&
            (conn->write_dirty || pn_connection_driver_write_buffer(&conn->driver).size > 0))
        {
            if (io_flush_connection_write(w, conn))
                conn->has_more_io = true;
        }

        if (conn->failed || pn_connection_driver_finished(&conn->driver))
        {
            *cursor = conn->next;
            io_free_connection(w, conn, true);
            continue;
        }

        if (conn->has_more_io || pn_connection_driver_has_event(&conn->driver))
            timeout_ms = 0;

#ifndef _WIN32
        {
            uint32_t want = EPOLLERR | EPOLLHUP;
            if (!pn_connection_driver_read_closed(&conn->driver) &&
                !pn_connection_driver_has_event(&conn->driver) &&
                pn_connection_driver_read_buffer(&conn->driver).size > 0)
                want |= EPOLLIN;
            if (pn_connection_driver_write_buffer(&conn->driver).size > 0)
                want |= EPOLLOUT;

            if (!conn->epoll_added || want != conn->epoll_events)
            {
                struct epoll_event ev;
                memset(&ev, 0, sizeof(ev));
                ev.events = want;
                ev.data.ptr = conn;
                if (!conn->epoll_added)
                {
                    if (epoll_ctl(w->epfd, EPOLL_CTL_ADD, conn->socket_fd, &ev) == 0)
                    {
                        conn->epoll_added = true;
                        conn->epoll_events = want;
                    }
                    else
                    {
                        conn->failed = true;
                        timeout_ms = 0;
                    }
                }
                else
                {
                    if (epoll_ctl(w->epfd, EPOLL_CTL_MOD, conn->socket_fd, &ev) == 0)
                    {
                        conn->epoll_events = want;
                    }
                    else
                    {
                        conn->failed = true;
                        timeout_ms = 0;
                    }
                }
            }
        }
#endif
        cursor = &conn->next;
    }

    return timeout_ms;
}

#ifdef _WIN32
static unsigned __stdcall
io_worker_main(void *arg)
{
    EchooIoWorker *w = (EchooIoWorker *) arg;
    EchooIoPipeline *pipe = w->pipe;
    WSAPOLLFD *pfds = NULL;
    EchooIoConn **pconns = NULL;
    int pcap = 0;

    while (!io_atomic_load_int(&pipe->stop_flag))
    {
        int64_t now = io_now_ms();
        int timeout_ms;
        int nfds = 1;
        EchooIoConn *conn;
        int rc, i;

        worker_drain_accepts(w, now);
        worker_drain_from_pg(w, now);

        /* Service connections that already have pending Proton events or budget continuation. */
        for (conn = w->conns; conn; conn = conn->next)
        {
            if (conn->has_more_io || pn_connection_driver_has_event(&conn->driver))
                io_service_connection_read_and_events(w, conn);
        }
        worker_flush_staging_to_pg(w);

        now = io_now_ms();
        timeout_ms = worker_maintain_and_calc_timeout(w, now);
        worker_flush_staging_to_pg(w);

        if (timeout_ms != 0)
        {
            io_wake_drain(&w->wake);
            io_atomic_store_int(&w->wake_signaled, 0);
            if (io_atomic_load_int(&pipe->stop_flag) ||
                io_atomic_load_int(&w->accept_pending) ||
                io_atomic_load_int(&w->from_pg_pending))
                timeout_ms = 0;
        }

        {
            int needed = 1;
            for (conn = w->conns; conn; conn = conn->next)
                ++needed;
            if (needed > pcap)
            {
                int new_cap = needed < 64 ? 64 : needed * 2;
                WSAPOLLFD *gp = realloc(pfds, sizeof(*gp) * (size_t) new_cap);
                EchooIoConn **gc = realloc(pconns, sizeof(*gc) * (size_t) new_cap);
                if (!gp || !gc)
                {
                    free(gp ? gp : pfds);
                    free(gc ? gc : pconns);
                    pfds = NULL;
                    pconns = NULL;
                    pcap = 0;
                    Sleep(1);
                    continue;
                }
                pfds = gp;
                pconns = gc;
                pcap = new_cap;
            }
        }

        pfds[0].fd = (SOCKET) w->wake.rd;
        pfds[0].events = POLLRDNORM;
        pfds[0].revents = 0;
        pconns[0] = NULL;

        for (conn = w->conns; conn; conn = conn->next)
        {
            SHORT ev = 0;
            if (!pn_connection_driver_read_closed(&conn->driver) &&
                !pn_connection_driver_has_event(&conn->driver) &&
                pn_connection_driver_read_buffer(&conn->driver).size > 0)
                ev |= POLLRDNORM;
            if (pn_connection_driver_write_buffer(&conn->driver).size > 0)
                ev |= POLLWRNORM;
            if (ev != 0)
            {
                pfds[nfds].fd = (SOCKET) conn->socket_fd;
                pfds[nfds].events = ev;
                pfds[nfds].revents = 0;
                pconns[nfds] = conn;
                ++nfds;
            }
        }

        rc = WSAPoll(pfds, (ULONG) nfds, timeout_ms);
        if (rc > 0)
        {
            now = io_now_ms();
            if (pfds[0].revents)
            {
                io_wake_drain(&w->wake);
                worker_drain_accepts(w, now);
                worker_drain_from_pg(w, now);
            }
            for (i = 1; i < nfds; ++i)
            {
                SHORT rev = pfds[i].revents;
                if (!rev)
                    continue;
                conn = pconns[i];
                if (rev & (POLLRDNORM | POLLHUP | POLLERR))
                    io_service_connection_read_and_events(w, conn);
                if ((rev & POLLWRNORM) && !conn->failed)
                {
                    if (io_flush_connection_write(w, conn))
                        conn->has_more_io = true;
                }
            }
            worker_flush_staging_to_pg(w);
        }
    }

    free(pfds);
    free(pconns);

    while (w->conns)
    {
        EchooIoConn *next = w->conns->next;
        io_free_connection(w, w->conns, false);
        w->conns = next;
    }
    if (w->staging)
    {
        submit_chunk_free(pipe, w->staging);
        w->staging = NULL;
    }
    io_drain_receipt_pool(w);
    if (w->tls_domain)
    {
        pn_ssl_domain_free(w->tls_domain);
        w->tls_domain = NULL;
    }
    return 0;
}
#else
static void *
io_worker_main(void *arg)
{
    EchooIoWorker *w = (EchooIoWorker *) arg;
    EchooIoPipeline *pipe = w->pipe;
    struct epoll_event events[ECHOO_IO_EPOLL_MAX_EVENTS];

    while (!io_atomic_load_int(&pipe->stop_flag))
    {
        int64_t now = io_now_ms();
        int timeout_ms;
        EchooIoConn *conn;
        int n, i;

        worker_drain_accepts(w, now);
        worker_drain_from_pg(w, now);

        for (conn = w->conns; conn; conn = conn->next)
        {
            if (conn->has_more_io || pn_connection_driver_has_event(&conn->driver))
                io_service_connection_read_and_events(w, conn);
        }
        worker_flush_staging_to_pg(w);

        now = io_now_ms();
        timeout_ms = worker_maintain_and_calc_timeout(w, now);
        worker_flush_staging_to_pg(w);

        /* Race-free Dekker wait arming before blocking in epoll_wait. */
        if (timeout_ms != 0)
        {
            io_wake_drain(&w->wake);
            io_atomic_store_int(&w->wake_signaled, 0);
            if (io_atomic_load_int(&pipe->stop_flag) ||
                io_atomic_load_int(&w->accept_pending) ||
                io_atomic_load_int(&w->from_pg_pending))
                timeout_ms = 0;
        }

        n = epoll_wait(w->epfd, events, ECHOO_IO_EPOLL_MAX_EVENTS, timeout_ms);
        if (n < 0)
        {
            if (errno == EINTR)
                continue;
            break;
        }

        if (n > 0)
        {
            bool wake_hit = false;
            now = io_now_ms();
            for (i = 0; i < n; ++i)
            {
                if (events[i].data.ptr == NULL)
                {
                    wake_hit = true;
                    break;
                }
            }
            if (wake_hit)
            {
                io_wake_drain(&w->wake);
                worker_drain_accepts(w, now);
                worker_drain_from_pg(w, now);
            }
            for (i = 0; i < n; ++i)
            {
                uint32_t ev = events[i].events;
                conn = (EchooIoConn *) events[i].data.ptr;
                if (!conn)
                    continue;
                if (ev & (EPOLLIN | EPOLLERR | EPOLLHUP))
                    io_service_connection_read_and_events(w, conn);
                if ((ev & EPOLLOUT) && !conn->failed)
                {
                    if (io_flush_connection_write(w, conn))
                        conn->has_more_io = true;
                }
            }
            worker_flush_staging_to_pg(w);
        }
    }

    while (w->conns)
    {
        EchooIoConn *next = w->conns->next;
        io_free_connection(w, w->conns, false);
        w->conns = next;
    }
    if (w->staging)
    {
        submit_chunk_free(pipe, w->staging);
        w->staging = NULL;
    }
    io_drain_receipt_pool(w);
    if (w->tls_domain)
    {
        pn_ssl_domain_free(w->tls_domain);
        w->tls_domain = NULL;
    }
    return NULL;
}
#endif

/* -------------------------------------------------------------------------
 * Public API (called strictly on PG main thread)
 * ------------------------------------------------------------------------- */

static pn_ssl_domain_t *
create_thread_tls_domain(const EchooIoConfig *cfg)
{
    pn_ssl_domain_t *dom = pn_ssl_domain(PN_SSL_MODE_SERVER);
    if (!dom ||
        pn_ssl_domain_set_credentials(dom, cfg->tls_certificate, cfg->tls_private_key, NULL) != 0 ||
        pn_ssl_domain_set_trusted_ca_db(dom, cfg->tls_ca_file) != 0 ||
        pn_ssl_domain_set_peer_authentication(dom, PN_SSL_VERIFY_PEER, cfg->tls_ca_file) != 0 ||
        pn_ssl_domain_set_protocols(dom, "TLSv1.2 TLSv1.3") != 0)
    {
        if (dom)
            pn_ssl_domain_free(dom);
        return NULL;
    }
    return dom;
}

EchooIoPipeline *
echoo_io_pipeline_start(const EchooIoConfig *cfg, char *errbuf, size_t errbuf_size)
{
    EchooIoPipeline *pipe;
    int t;
    int num_threads;
#ifndef _WIN32
    sigset_t all_signals, saved_signals;
#endif

    if (!cfg || !cfg->tls_certificate || !cfg->tls_certificate[0] ||
        !cfg->tls_private_key || !cfg->tls_private_key[0] ||
        !cfg->tls_ca_file || !cfg->tls_ca_file[0])
    {
        if (errbuf && errbuf_size)
            io_strlcpy(errbuf, "missing TLS certificate, private key or client CA", errbuf_size);
        return NULL;
    }

    pipe = calloc(1, sizeof(*pipe));
    if (!pipe)
    {
        if (errbuf && errbuf_size)
            io_strlcpy(errbuf, "out of memory allocating I/O pipeline", errbuf_size);
        return NULL;
    }
    pipe->cfg = *cfg;

    num_threads = cfg->num_threads > 0 ? cfg->num_threads : ECHOO_IO_DEFAULT_THREADS;
    if (num_threads > ECHOO_IO_MAX_THREADS)
        num_threads = ECHOO_IO_MAX_THREADS;
    if (cfg->max_connections > 0 && num_threads > cfg->max_connections)
        num_threads = cfg->max_connections;
    if (num_threads < 1)
        num_threads = 1;
    pipe->num_threads = num_threads;

    pipe->slot_count = cfg->max_connections * 2 + 64;
    pipe->conn_slots = calloc((size_t) pipe->slot_count, sizeof(*pipe->conn_slots));
    if (!pipe->conn_slots)
    {
        free(pipe);
        if (errbuf && errbuf_size)
            io_strlcpy(errbuf, "out of memory allocating connection budget slots", errbuf_size);
        return NULL;
    }

    if (!io_wake_init(&pipe->pg_wake))
    {
        free(pipe->conn_slots);
        free(pipe);
        if (errbuf && errbuf_size)
            io_strlcpy(errbuf, "failed to create PG wakeup descriptor", errbuf_size);
        return NULL;
    }

    for (t = 0; t < pipe->num_threads; ++t)
    {
        EchooIoWorker *w = &pipe->workers[t];
        w->pipe = pipe;
        w->thread_idx = t;
#ifndef _WIN32
        w->epfd = -1;
        w->wake.fd = -1;
#else
        w->wake.rd = ECHOO_INVALID_SOCKET;
        w->wake.wr = ECHOO_INVALID_SOCKET;
#endif
        io_mutex_init(&w->accept_lock);
        io_mutex_init(&w->to_pg_lock);
        io_mutex_init(&w->from_pg_lock);
    }

    for (t = 0; t < pipe->num_threads; ++t)
    {
        EchooIoWorker *w = &pipe->workers[t];

        w->tls_domain = create_thread_tls_domain(cfg);
        if (!w->tls_domain)
        {
            if (errbuf && errbuf_size)
                io_strlcpy(errbuf, "mandatory mutual TLS configuration failed", errbuf_size);
            echoo_io_pipeline_stop(pipe);
            return NULL;
        }
        if (!io_wake_init(&w->wake))
        {
            if (errbuf && errbuf_size)
                io_strlcpy(errbuf, "failed to create worker wakeup descriptor", errbuf_size);
            echoo_io_pipeline_stop(pipe);
            return NULL;
        }
#ifndef _WIN32
        w->epfd = epoll_create1(EPOLL_CLOEXEC);
        if (w->epfd < 0)
        {
            if (errbuf && errbuf_size)
                io_strlcpy(errbuf, "epoll_create1 failed", errbuf_size);
            echoo_io_pipeline_stop(pipe);
            return NULL;
        }
        {
            struct epoll_event ev;
            memset(&ev, 0, sizeof(ev));
            ev.events = EPOLLIN;
            ev.data.ptr = NULL;
            if (epoll_ctl(w->epfd, EPOLL_CTL_ADD, w->wake.fd, &ev) != 0)
            {
                if (errbuf && errbuf_size)
                    io_strlcpy(errbuf, "epoll_ctl add wake_fd failed", errbuf_size);
                echoo_io_pipeline_stop(pipe);
                return NULL;
            }
        }
#endif
    }

    /* Spawn all OS I/O threads after per-thread resources are ready.
     * POSIX threads inherit the creator's signal mask. Block every signal
     * while spawning so PostgreSQL's process-directed signals (SIGTERM, SIGHUP,
     * SIGUSR1, ...) are only ever handled on the backend's main thread, never
     * on an I/O thread that knows nothing about PostgreSQL state. */
#ifndef _WIN32
    sigfillset(&all_signals);
    pthread_sigmask(SIG_SETMASK, &all_signals, &saved_signals);
#endif
    for (t = 0; t < pipe->num_threads; ++t)
    {
        EchooIoWorker *w = &pipe->workers[t];
#ifdef _WIN32
        uintptr_t h = _beginthreadex(NULL, 0, io_worker_main, w, 0, NULL);
        if (h == 0)
        {
            if (errbuf && errbuf_size)
                io_strlcpy(errbuf, "_beginthreadex failed", errbuf_size);
            echoo_io_pipeline_stop(pipe);
            return NULL;
        }
        w->thread_handle = (HANDLE) h;
        w->thread_started = true;
#else
        if (pthread_create(&w->thread_handle, NULL, io_worker_main, w) != 0)
        {
            pthread_sigmask(SIG_SETMASK, &saved_signals, NULL);
            if (errbuf && errbuf_size)
                io_strlcpy(errbuf, "pthread_create failed", errbuf_size);
            echoo_io_pipeline_stop(pipe);
            return NULL;
        }
        w->thread_started = true;
#endif
    }
#ifndef _WIN32
    pthread_sigmask(SIG_SETMASK, &saved_signals, NULL);
#endif

    return pipe;
}

void
echoo_io_pipeline_stop(EchooIoPipeline *pipe)
{
    int t;
    if (!pipe)
        return;

    io_atomic_store_int(&pipe->stop_flag, 1);
    for (t = 0; t < pipe->num_threads; ++t)
    {
        EchooIoWorker *w = &pipe->workers[t];
        if (w->thread_started)
            worker_wake_io(w);
    }
    for (t = 0; t < pipe->num_threads; ++t)
    {
        EchooIoWorker *w = &pipe->workers[t];
        if (w->thread_started)
        {
#ifdef _WIN32
            WaitForSingleObject(w->thread_handle, INFINITE);
            CloseHandle(w->thread_handle);
            w->thread_handle = NULL;
#else
            pthread_join(w->thread_handle, NULL);
#endif
            w->thread_started = false;
        }
    }

    for (t = 0; t < pipe->num_threads; ++t)
    {
        EchooIoWorker *w = &pipe->workers[t];
        EchooIoAcceptNode *an;
        EchooIoSubmitChunk *sc;
        EchooIoReplyChunk *rc;

        while ((an = w->accept_head) != NULL)
        {
            w->accept_head = an->next;
            io_closesocket(an->socket_fd);
            free(an);
        }
        while ((sc = w->to_pg_head) != NULL)
        {
            w->to_pg_head = sc->next;
            submit_chunk_free(pipe, sc);
        }
        while ((sc = w->submit_free_head) != NULL)
        {
            w->submit_free_head = sc->next;
            submit_chunk_free(pipe, sc);
        }
        while ((rc = w->from_pg_head) != NULL)
        {
            w->from_pg_head = rc->next;
            reply_chunk_free(rc);
        }
        while ((rc = w->reply_free_head) != NULL)
        {
            w->reply_free_head = rc->next;
            reply_chunk_free(rc);
        }
        if (w->tls_domain)
        {
            pn_ssl_domain_free(w->tls_domain);
            w->tls_domain = NULL;
        }
#ifndef _WIN32
        if (w->epfd >= 0)
        {
            close(w->epfd);
            w->epfd = -1;
        }
#endif
        io_wake_destroy(&w->wake);
        io_mutex_destroy(&w->accept_lock);
        io_mutex_destroy(&w->to_pg_lock);
        io_mutex_destroy(&w->from_pg_lock);
    }

    io_wake_destroy(&pipe->pg_wake);
    free(pipe->conn_slots);
    free(pipe);
}

int
echoo_io_pipeline_thread_count(const EchooIoPipeline *pipe)
{
    return pipe ? pipe->num_threads : 0;
}

echoo_socket_t
echoo_io_pipeline_pg_wake_fd(const EchooIoPipeline *pipe)
{
#ifdef _WIN32
    return pipe->pg_wake.rd;
#else
    return pipe->pg_wake.fd;
#endif
}

bool
echoo_io_pipeline_prepare_pg_wait(EchooIoPipeline *pipe)
{
    io_wake_drain(&pipe->pg_wake);
    /* Dekker protocol: arm wake_signaled=0 BEFORE checking pending chunks. */
    io_atomic_store_int(&pipe->pg_wake_signaled, 0);
    return io_atomic_load_int(&pipe->pg_pending_chunks) > 0;
}

int
echoo_io_pipeline_active_connections(const EchooIoPipeline *pipe)
{
    return io_atomic_load_int(&pipe->active_connections);
}

int
echoo_io_pipeline_accept(EchooIoPipeline *pipe, echoo_socket_t socket_fd,
                         uint64_t conn_id, int budget_slot)
{
    int best_t = 0;
    int best_load = INT_MAX;
    int i;
    EchooIoWorker *w;
    EchooIoAcceptNode *node;

    node = malloc(sizeof(*node));
    if (!node)
        return -1;
    node->next = NULL;
    node->socket_fd = socket_fd;
    node->conn_id = conn_id;
    node->budget_slot = budget_slot;

    /* Pick least-loaded I/O thread with round-robin tie-breaking. */
    for (i = 0; i < pipe->num_threads; ++i)
    {
        int t = (int) ((pipe->rr_cursor + (unsigned int) i) % (unsigned int) pipe->num_threads);
        int load = io_atomic_load_int(&pipe->workers[t].conn_count);
        if (load < best_load)
        {
            best_load = load;
            best_t = t;
        }
    }
    pipe->rr_cursor = (unsigned int) ((best_t + 1) % pipe->num_threads);

    w = &pipe->workers[best_t];
    io_atomic_add_int(&pipe->active_connections, 1);
    io_atomic_add_int(&w->conn_count, 1);

    io_mutex_lock(&w->accept_lock);
    if (w->accept_tail)
        w->accept_tail->next = node;
    else
        w->accept_head = node;
    w->accept_tail = node;
    io_atomic_store_int(&w->accept_pending, 1);
    io_mutex_unlock(&w->accept_lock);

    worker_wake_io(w);
    return best_t;
}

int
echoo_io_pipeline_slot_count(const EchooIoPipeline *pipe)
{
    return pipe ? pipe->slot_count : 0;
}

void
echoo_io_pipeline_reset_conn_slot(EchooIoPipeline *pipe, int budget_slot)
{
    if (budget_slot >= 0 && budget_slot < pipe->slot_count)
    {
        io_atomic_store_size(&pipe->conn_slots[budget_slot].outgoing_bytes, 0);
        io_atomic_store_size(&pipe->conn_slots[budget_slot].in_transit_bytes, 0);
    }
}

size_t
echoo_io_pipeline_conn_outgoing_bytes(const EchooIoPipeline *pipe, int budget_slot)
{
    if (budget_slot < 0 || budget_slot >= pipe->slot_count)
        return 0;
    return io_atomic_load_size(&pipe->conn_slots[budget_slot].outgoing_bytes) +
           io_atomic_load_size(&pipe->conn_slots[budget_slot].in_transit_bytes);
}

size_t
echoo_io_pipeline_total_buffered_bytes(const EchooIoPipeline *pipe)
{
    return io_total_buffered_bytes(pipe);
}

void
echoo_io_pipeline_add_in_transit_out(EchooIoPipeline *pipe, int budget_slot, size_t bytes)
{
    if (bytes == 0)
        return;
    io_atomic_add_size(&pipe->in_transit_out_bytes, bytes);
    if (budget_slot >= 0 && budget_slot < pipe->slot_count)
        io_atomic_add_size(&pipe->conn_slots[budget_slot].in_transit_bytes, bytes);
}

EchooIoSubmitChunk *
echoo_io_pipeline_pop_submits(EchooIoPipeline *pipe, int thread_idx)
{
    EchooIoWorker *w = &pipe->workers[thread_idx];
    EchooIoSubmitChunk *list;
    EchooIoSubmitChunk *c;
    int popped = 0;

    io_mutex_lock(&w->to_pg_lock);
    list = w->to_pg_head;
    w->to_pg_head = NULL;
    w->to_pg_tail = NULL;
    io_mutex_unlock(&w->to_pg_lock);

    for (c = list; c; c = c->next)
        ++popped;
    if (popped > 0)
        io_atomic_add_int(&pipe->pg_pending_chunks, -popped);
    return list;
}

void
echoo_io_pipeline_recycle_submit(EchooIoPipeline *pipe, EchooIoSubmitChunk *chunk)
{
    EchooIoWorker *w;
    if (!chunk)
        return;
    w = &pipe->workers[chunk->thread_idx];
    submit_chunk_reset(pipe, chunk);

    io_mutex_lock(&w->to_pg_lock);
    if (w->submit_free_count < ECHOO_IO_CHUNK_POOL_MAX)
    {
        chunk->next = w->submit_free_head;
        w->submit_free_head = chunk;
        ++w->submit_free_count;
        chunk = NULL;
    }
    io_mutex_unlock(&w->to_pg_lock);

    if (chunk)
        submit_chunk_free(pipe, chunk);
}

EchooIoReplyChunk *
echoo_io_pipeline_acquire_reply(EchooIoPipeline *pipe, int thread_idx)
{
    EchooIoWorker *w = &pipe->workers[thread_idx];
    EchooIoReplyChunk *chunk = NULL;

    io_mutex_lock(&w->from_pg_lock);
    if (w->reply_free_head)
    {
        chunk = w->reply_free_head;
        w->reply_free_head = chunk->next;
        --w->reply_free_count;
        chunk->next = NULL;
    }
    io_mutex_unlock(&w->from_pg_lock);

    if (!chunk)
        chunk = reply_chunk_create(thread_idx);
    return chunk;
}

bool
echoo_io_reply_push(EchooIoReplyChunk *chunk, const EchooIoReplyItem *item,
                    const unsigned char *claim_body, size_t claim_body_size)
{
    EchooIoReplyItem copy = *item;
    if (claim_body && claim_body_size > 0)
    {
        size_t needed;
        if (claim_body_size > SIZE_MAX - chunk->body_used)
            return false;
        needed = chunk->body_used + claim_body_size;
        if (needed > chunk->body_cap)
        {
            size_t new_cap = chunk->body_cap ? chunk->body_cap : (256 * 1024);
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
            grown = realloc(chunk->body_arena, new_cap);
            if (!grown)
                return false;
            chunk->body_arena = grown;
            chunk->body_cap = new_cap;
        }
        copy.body_offset = chunk->body_used;
        copy.body_size = claim_body_size;
        memcpy(chunk->body_arena + chunk->body_used, claim_body, claim_body_size);
        chunk->body_used = needed;
    }
    if (chunk->item_count >= chunk->item_cap)
    {
        int new_cap = chunk->item_cap ? chunk->item_cap * 2 : 128;
        EchooIoReplyItem *grown = realloc(chunk->items, sizeof(*grown) * (size_t) new_cap);
        if (!grown)
            return false;
        chunk->items = grown;
        chunk->item_cap = new_cap;
    }
    chunk->items[chunk->item_count++] = copy;
    return true;
}

void
echoo_io_pipeline_send_reply(EchooIoPipeline *pipe, EchooIoReplyChunk *chunk)
{
    EchooIoWorker *w;
    if (!chunk)
        return;
    if (chunk->item_count == 0)
    {
        w = &pipe->workers[chunk->thread_idx];
        reply_chunk_reset(chunk);
        io_mutex_lock(&w->from_pg_lock);
        if (w->reply_free_count < ECHOO_IO_CHUNK_POOL_MAX)
        {
            chunk->next = w->reply_free_head;
            w->reply_free_head = chunk;
            ++w->reply_free_count;
            chunk = NULL;
        }
        io_mutex_unlock(&w->from_pg_lock);
        if (chunk)
            reply_chunk_free(chunk);
        return;
    }

    w = &pipe->workers[chunk->thread_idx];
    chunk->next = NULL;
    io_mutex_lock(&w->from_pg_lock);
    if (w->from_pg_tail)
        w->from_pg_tail->next = chunk;
    else
        w->from_pg_head = chunk;
    w->from_pg_tail = chunk;
    io_atomic_store_int(&w->from_pg_pending, 1);
    io_mutex_unlock(&w->from_pg_lock);

    worker_wake_io(w);
}
