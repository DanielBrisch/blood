// Turns tb_client's callback API into blocking calls.
//
// tb_client answers on its own thread. Each call here owns a heap request: the caller waits on it
// and the callback fills it. Whoever finishes last frees it, so a caller that times out can leave
// while the library still holds the batch.
#define _GNU_SOURCE
#include "tb_client.h"
#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

enum { ERR_BATCH = -100, ERR_CLOSED = -1, ERR_TIMEOUT = -2, ERR_MEMORY = -3, ERR_RESULT = -4 };

enum { LOG_INTERVAL_S = 30 };

// Without a callback, tb_client writes its errors and warnings to stderr, and while a server is
// down it repeats the same warning several times per second. This keeps the output and thins out
// only that warning. Clients log from their own threads.
static void on_log(TB_LOG_LEVEL level, const uint8_t *text, uint32_t size) {
    static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
    static time_t quiet_until;
    static uint64_t omitted;
    static const char repeated[] = "on_connect: error";

    if (level > TB_LOG_WARN) return;
    const char *name = level == TB_LOG_ERR ? "error" : "warning";
    if (level == TB_LOG_ERR || !memmem(text, size, repeated, sizeof repeated - 1)) {
        fprintf(stderr, "%s%.*s\n", name, (int)size, (const char *)text);
        return;
    }
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    pthread_mutex_lock(&lock);
    if (now.tv_sec < quiet_until) {
        omitted++;
    } else {
        char note[48] = "";
        if (omitted) snprintf(note, sizeof note, " (%llu similar omitted)", (unsigned long long)omitted);
        fprintf(stderr, "%s%.*s%s\n", name, (int)size, (const char *)text, note);
        quiet_until = now.tv_sec + LOG_INTERVAL_S;
        omitted = 0;
    }
    pthread_mutex_unlock(&lock);
}

// The callback is one per process. If the program has set its own, that one stays.
static void set_log(void) { tb_client_register_log_callback(on_log, false); }

typedef struct {
    tb_batch_t batch;
    pthread_mutex_t lock;
    pthread_cond_t ready;
    bool done;
    bool abandoned;
    uint8_t status;
    uint32_t result_size;
    uint8_t *result;
    uint8_t *data;
} request_t;

static void request_free(request_t *r) {
    pthread_cond_destroy(&r->ready);
    pthread_mutex_destroy(&r->lock);
    free(r->result);
    free(r->data);
    free(r);
}

static void on_completion(uintptr_t ctx, tb_batch_t *batch, uint64_t timestamp,
                          const uint8_t *result, uint32_t result_size) {
    (void)ctx;
    (void)timestamp;
    request_t *r = batch->user_data;
    pthread_mutex_lock(&r->lock);
    r->status = batch->status;
    if (batch->status == TB_BATCH_OK && result_size > 0) {
        r->result = malloc(result_size);
        if (r->result) {
            memcpy(r->result, result, result_size);
            r->result_size = result_size;
        } else {
            r->status = 0xFF;
        }
    }
    r->done = true;
    bool abandoned = r->abandoned;
    pthread_cond_signal(&r->ready);
    pthread_mutex_unlock(&r->lock);
    if (abandoned) request_free(r);
}

// Returns a handle, or 0 with the TB_INIT_STATUS in *status.
uint64_t blood_tb_open(uint64_t cluster, const uint8_t *address, size_t address_len, uint32_t *status) {
    static pthread_once_t log_once = PTHREAD_ONCE_INIT;
    pthread_once(&log_once, set_log);
    tb_client_t *client = calloc(1, sizeof *client);
    if (!client) {
        *status = TB_INIT_OUT_OF_MEMORY;
        return 0;
    }
    uint8_t cluster_id[16] = {0};
    memcpy(cluster_id, &cluster, sizeof cluster);
    TB_INIT_STATUS s = tb_client_init(client, cluster_id, (const char *)address,
                                      (uint32_t)address_len, 0, on_completion);
    *status = (uint32_t)s;
    if (s != TB_INIT_SUCCESS) {
        free(client);
        return 0;
    }
    return (uint64_t)(uintptr_t)client;
}

// The 32-byte handle is never freed: tb_client then answers "closed" to late calls instead of
// reading freed memory.
void blood_tb_close(uint64_t handle) {
    if (handle) tb_client_deinit((tb_client_t *)(uintptr_t)handle);
}

// Returns the number of results written to `out`, or a negative error.
static int64_t call(uint64_t handle, uint8_t operation, const void *in, size_t in_size, void *out,
                    size_t out_size, size_t result_item, uint32_t timeout_ms) {
    if (in_size == 0) return 0;
    if (!handle) return ERR_CLOSED;
    request_t *r = calloc(1, sizeof *r);
    if (!r) return ERR_MEMORY;
    // tb_client reads u128 fields, so the copy must be 16-byte aligned.
    r->data = aligned_alloc(16, (in_size + 15) & ~(size_t)15);
    if (!r->data) {
        free(r);
        return ERR_MEMORY;
    }
    memcpy(r->data, in, in_size);
    pthread_mutex_init(&r->lock, NULL);
    pthread_condattr_t attr;
    pthread_condattr_init(&attr);
    pthread_condattr_setclock(&attr, CLOCK_MONOTONIC);
    pthread_cond_init(&r->ready, &attr);
    pthread_condattr_destroy(&attr);
    r->batch.user_data = r;
    r->batch.data = r->data;
    r->batch.data_size = (uint32_t)in_size;
    r->batch.operation = operation;

    if (tb_client_submit((tb_client_t *)(uintptr_t)handle, &r->batch) != TB_CLIENT_SUCCESS) {
        request_free(r);
        return ERR_CLOSED;
    }

    struct timespec until;
    clock_gettime(CLOCK_MONOTONIC, &until);
    until.tv_sec += timeout_ms / 1000;
    until.tv_nsec += (long)(timeout_ms % 1000) * 1000000L;
    if (until.tv_nsec >= 1000000000L) {
        until.tv_sec += 1;
        until.tv_nsec -= 1000000000L;
    }
    pthread_mutex_lock(&r->lock);
    while (!r->done) {
        if (pthread_cond_timedwait(&r->ready, &r->lock, &until) == ETIMEDOUT && !r->done) {
            r->abandoned = true;
            pthread_mutex_unlock(&r->lock);
            return ERR_TIMEOUT;
        }
    }
    pthread_mutex_unlock(&r->lock);

    int64_t n;
    if (r->status == 0xFF) {
        n = ERR_MEMORY;
    } else if (r->status != TB_BATCH_OK) {
        n = ERR_BATCH - (int64_t)r->status;
    } else if (r->result_size > out_size || r->result_size % result_item != 0) {
        n = ERR_RESULT;
    } else {
        if (r->result_size) memcpy(out, r->result, r->result_size);
        n = (int64_t)(r->result_size / result_item);
    }
    request_free(r);
    return n;
}

#define BLOOD_TB_CALL(NAME, OPERATION, IN, OUT)                                                        \
    int64_t NAME(uint64_t h, const IN *in, size_t n, OUT *out, size_t cap, uint32_t timeout_ms) {  \
        return call(h, OPERATION, in, n * sizeof(IN), out, cap * sizeof(OUT), sizeof(OUT),         \
                    timeout_ms);                                                                   \
    }

BLOOD_TB_CALL(blood_tb_create_accounts, TB_OPERATION_CREATE_ACCOUNTS, tb_account_t, tb_create_account_result_t)
BLOOD_TB_CALL(blood_tb_create_transfers, TB_OPERATION_CREATE_TRANSFERS, tb_transfer_t, tb_create_transfer_result_t)
BLOOD_TB_CALL(blood_tb_lookup_accounts, TB_OPERATION_LOOKUP_ACCOUNTS, tb_uint128_t, tb_account_t)
BLOOD_TB_CALL(blood_tb_lookup_transfers, TB_OPERATION_LOOKUP_TRANSFERS, tb_uint128_t, tb_transfer_t)

_Static_assert(sizeof(tb_account_t) == 128, "account layout");
_Static_assert(sizeof(tb_transfer_t) == 128, "transfer layout");
_Static_assert(sizeof(tb_create_transfer_result_t) == 16, "result layout");
