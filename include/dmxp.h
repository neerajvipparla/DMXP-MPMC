/*
 * C interface to the DMXP shared-memory message queue (src/ffi.rs).
 *
 * Link with -ldmxp.
 *
 * Threads may share a handle, but no call may overlap the handle's free.
 * A function that fails records why; see dmxp_last_error().
 */
#ifndef DMXP_H
#define DMXP_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Result codes. Values never change. */
#define DMXP_SUCCESS                    0
#define DMXP_ERROR_NULL_POINTER        (-1)  /* a required argument was null */
#define DMXP_ERROR_INVALID_ARG         (-2)  /* includes: buffer too small */
#define DMXP_ERROR_CHANNEL_FULL        (-4)  /* try again once consumers catch up */
#define DMXP_ERROR_EMPTY               (-5)  /* no message (non-blocking calls) */
#define DMXP_ERROR_INTERNAL            (-6)
#define DMXP_ERROR_TIMEOUT             (-7)  /* no message (timed calls) */
#define DMXP_ERROR_MESSAGE_TOO_LARGE   (-8)  /* the message can never fit */
#define DMXP_ERROR_CORRUPT             (-9)  /* a message was lost; keep receiving */
#define DMXP_ERROR_DISCONNECTED        (-10) /* channel empty, no live producer */
#define DMXP_ERROR_INCOMPATIBLE_VERSION (-11)
#define DMXP_ERROR_OUT_OF_MEMORY       (-12) /* shared memory or table entries */
#define DMXP_ERROR_NOT_FOUND           (-13) /* no such region or channel (yet) */
#define DMXP_ERROR_BUSY                (-14) /* grow again once old messages are received */

typedef struct ProducerHandle ProducerHandle;
typedef struct ConsumerHandle ConsumerHandle;

typedef struct FFIMessageMeta {
    uint64_t message_id;
    uint64_t timestamp_ns;   /* since the Unix epoch */
    uint32_t channel_id;
    uint32_t message_type;
    uint32_t sender_pid;
    uint16_t sender_runtime;
    uint16_t flags;
    uint32_t payload_len;
} FFIMessageMeta;

/*
 * Copy the text of this thread's last failure into buf, truncated to fit and
 * null-terminated (buf may be null if len is 0). Returns the length of the whole
 * text without the terminator, as snprintf does; 0 if nothing has failed.
 * Success, DMXP_ERROR_EMPTY and DMXP_ERROR_TIMEOUT leave the text unchanged.
 */
size_t dmxp_last_error(char *buf, size_t len);

/*
 * The code of this thread's last failure, for functions that return NULL.
 * DMXP_SUCCESS if nothing has failed. Unchanged when dmxp_last_error's text is.
 */
int32_t dmxp_last_error_code(void);

/* The number of channels, or a negative error code. */
int32_t dmxp_channel_count(void);

/*
 * Write at most max_count channel IDs to out_buf (which may be null) and the
 * number of them to *out_count.
 */
int32_t dmxp_list_channels(uint32_t *out_buf, size_t max_count, size_t *out_count);

/*
 * Make sure that a channel has at least capacity slots (a power of two, at least 2),
 * while programs send and receive. Creates no region or channel. Writes the capacity
 * that the channel has afterwards to *capacity_out (which may be null), on success
 * only; a channel that is large enough is not changed. Returns DMXP_ERROR_BUSY if
 * messages from before the last growth are still unread or being received.
 */
int32_t dmxp_channel_grow(uint32_t channel_id, uint32_t capacity, uint32_t *capacity_out);

/* ---- Producer ---------------------------------------------------------- */

/*
 * Open a producer, creating the region and channel if needed. capacity is in
 * messages and must be a power of two. Returns NULL on failure:
 * see dmxp_last_error_code().
 */
ProducerHandle *dmxp_producer_new(uint32_t channel_id, uint32_t capacity);

/* Send one message. data may be NULL if len is 0. */
int32_t dmxp_producer_send(ProducerHandle *handle, const uint8_t *data, size_t len);

/* Send count messages, all or none. The arrays may be NULL if count is 0. */
int32_t dmxp_producer_send_batch(ProducerHandle *handle,
                                 const uint8_t *const *data_ptrs,
                                 const size_t *data_lens,
                                 size_t count);

/* NULL is allowed. */
void dmxp_producer_free(ProducerHandle *handle);

/* ---- Consumer ---------------------------------------------------------- */

/*
 * Open a consumer on an existing channel. Returns NULL on failure. The code is
 * DMXP_ERROR_NOT_FOUND if no producer has created the region or channel yet.
 */
ConsumerHandle *dmxp_consumer_new(uint32_t channel_id);

/*
 * Receive the next message.
 *
 *   timeout_ms  negative: wait as long as there is a producer (see below);
 *               0: don't wait; else milliseconds
 *   out_buf     receives the message
 *   out_len     in: size of out_buf; out: size of the message (required)
 *   out_meta    filled in on success; may be NULL
 *
 * If the message doesn't fit, returns DMXP_ERROR_INVALID_ARG with its size in
 * *out_len. The message is not lost: this handle holds it and a later receive
 * returns it. Passing out_buf == NULL asks for the size the same way (an empty
 * message is simply delivered). If threads share the handle, another thread may
 * take the held message first, so be ready to be told a new size.
 *
 * With a negative timeout, returns DMXP_ERROR_DISCONNECTED if the channel is
 * empty and no live process has had a producer for it for 5 seconds. The
 * handle stays usable: call again to keep waiting.
 */
int32_t dmxp_consumer_receive_ext(ConsumerHandle *handle,
                                  int32_t timeout_ms,
                                  uint8_t *out_buf,
                                  size_t *out_len,
                                  FFIMessageMeta *out_meta);

/* dmxp_consumer_receive_ext with a timeout of -1 or 0 and no metadata. */
int32_t dmxp_consumer_receive(ConsumerHandle *handle,
                              bool blocking,
                              uint8_t *out_buf,
                              size_t *out_len);

/* Like receive, but the message stays in place. Doesn't wait. */
int32_t dmxp_consumer_peek(ConsumerHandle *handle,
                           uint8_t *out_buf,
                           size_t *out_len,
                           FFIMessageMeta *out_meta);

/* dmxp_consumer_peek, waiting as dmxp_consumer_receive_ext does. */
int32_t dmxp_consumer_peek_timeout(ConsumerHandle *handle,
                                   int32_t timeout_ms,
                                   uint8_t *out_buf,
                                   size_t *out_len,
                                   FFIMessageMeta *out_meta);

/*
 * 1 if the channel is empty and no live process has a producer for it now, 0 if
 * not, or a negative error code. For callers that wait in short steps, to be able
 * to stop, but want to notice when the producers are gone. They may be restarting,
 * so give them a few seconds. Opens files: don't call it for every message.
 */
int32_t dmxp_consumer_disconnected(ConsumerHandle *handle);

/*
 * NULL is allowed. A message still held because no buffer was large enough is
 * discarded (dmxp_last_error() then says so), so receive it first.
 */
void dmxp_consumer_free(ConsumerHandle *handle);

/* ---- Whole regions ----------------------------------------------------- */

/*
 * Describe a region (NULL: DMXP_REGION, or the default) as a JSON object. Only looks:
 * it creates and changes nothing, and doesn't count as a program that uses the region.
 * Handles that the calling process has open do count.
 *
 * Copies the text to buf, truncated to fit and null-terminated (buf may be null if len
 * is 0). Returns the length of the whole text without the terminator, as snprintf does,
 * or a negative code: DMXP_ERROR_NOT_FOUND if there is no such region,
 * DMXP_ERROR_INCOMPATIBLE_VERSION if another version of DMXP made it. The text can be
 * longer on the next call, so repeat until the result is less than len.
 *
 * Later versions may add fields. These keep their names and meaning:
 *
 *   region            its name
 *   layout_version    of its memory
 *   size_bytes        fixed when it was created
 *   used_bytes        by tables and channels; null if a damaged channel hides it
 *   store             where messages over 921 bytes go; null if it can't be read:
 *     chunks, max_chunks  blocks of memory in use, and the limit (null: none)
 *     chunk_bytes         size of a block
 *     used_bytes          message bytes in those blocks, also of messages that were
 *                         received but whose block is not free yet
 *   store_error       why it can't be read, or null
 *   limits            { "used", "max" } for each of processes, threads, channels
 *   processes         those that have the region open:
 *     pid                 as the process sees it; may differ in another container
 *     state               "alive" (maybe paused), "dead" (not cleaned up yet), or
 *                         "unknown" (may be alive)
 *     started_at_ms       when it opened the region, since the Unix epoch
 *     sends_to, receives_from  channel numbers
 *   channels          in order of number:
 *     number, name        name is null if it has only a number
 *     state               "ok"; "interrupted" (a process died while growing it; the
 *                         next program that opens the region finishes that); "damaged".
 *                         Unless "ok", the next seven are null.
 *     capacity            in messages
 *     full                whether a sender has to wait now
 *     waiting             messages sent and not received yet
 *     waiting_from_before_growth  of those, how many must be received before the
 *                         channel can grow again
 *     sent                messages since the channel was created, including any being
 *                         sent now. 0: nothing was ever sent.
 *     lost                messages lost because a receiver died
 *     corrupt             messages skipped because they were damaged
 *     senders, receivers  pid of each process that isn't dead. Whether a channel had
 *                         senders before is not recorded; see "sent".
 */
int32_t dmxp_status_json(const char *region, char *buf, size_t len);

/*
 * Destroy a region and all its messages. The next program that opens it creates a new
 * one. Fails if a process that may be alive has it open, unless force is true; restart
 * such processes afterwards. Succeeds if there is no such region. A region of another
 * layout version can be reset too, but who uses it is not checked: stop those programs
 * first.
 */
int32_t dmxp_region_reset(const char *region, bool force);

#ifdef __cplusplus
}
#endif

#endif /* DMXP_H */
