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
#define DMXP_ERROR_CHANNEL_FULL        (-4)  /* no room in time; nothing was sent */
#define DMXP_ERROR_EMPTY               (-5)  /* no message (non-blocking calls) */
#define DMXP_ERROR_INTERNAL            (-6)
#define DMXP_ERROR_TIMEOUT             (-7)  /* no message (timed calls) */
#define DMXP_ERROR_MESSAGE_TOO_LARGE   (-8)  /* the message can never fit */
#define DMXP_ERROR_CORRUPT             (-9)  /* a message was lost; keep receiving */
#define DMXP_ERROR_DISCONNECTED        (-10) /* empty, no live producer: see dmxp_options */
#define DMXP_ERROR_INCOMPATIBLE_VERSION (-11)
#define DMXP_ERROR_OUT_OF_MEMORY       (-12) /* shared memory or table entries */
#define DMXP_ERROR_NOT_FOUND           (-13) /* no such region or channel */
#define DMXP_ERROR_BUSY                (-14) /* in use, or can't grow yet; see the text */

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

/* ---- Names and options -------------------------------------------------- */

/*
 * A channel is a string: its name, or its number from "0" to "255". A name has 1 to 64
 * bytes of UTF-8, no control characters and no white space at its ends. Opening a new
 * name gives it the highest free number. A channel that has a name can't be opened by
 * its number (DMXP_ERROR_INVALID_ARG, and the text says the name).
 *
 * A region is a string of 1 to 40 bytes of UTF-8. NULL means the one that the environment
 * variable DMXP_REGION names, or else the default one.
 *
 * The library copies the strings and the options that it is given.
 */

/* Settings for opening a channel. Zero means the default for every field but size. */
typedef struct dmxp_options {
    size_t      size;                /* sizeof(dmxp_options); another size is an error */
    const char *region;              /* NULL: see above */
    uint32_t    capacity;            /* at least so many messages, a power of two; a smaller
                                        channel grows. 0: 1,024 if the channel is new */
    int32_t     disconnect_after_ms; /* for consumers: see dmxp_consumer_receive_ext.
                                        0: never */
} dmxp_options;

/*
 * New fields will go at the end. A program that was compiled with an older header passes
 * a smaller size, and the fields that it doesn't have get their defaults.
 *
 *     dmxp_options options = { .size = sizeof options, .region = "myapp" };
 */

/* ---- Looking after channels ---------------------------------------------- */

/*
 * These create nothing, and return DMXP_ERROR_NOT_FOUND if the region or the channel
 * doesn't exist. A number also means a channel that has a name.
 */

/*
 * Make sure that a channel has at least capacity slots (a power of two, at least 2),
 * while programs send and receive. Writes the capacity that the channel has afterwards
 * to *capacity_out (which may be NULL), on success only; a channel that is large enough
 * is not changed. Returns DMXP_ERROR_BUSY if messages from before the last growth are
 * still unread or being received.
 */
int32_t dmxp_channel_grow(const char *region,
                          const char *channel,
                          uint32_t capacity,
                          uint32_t *capacity_out);

/*
 * Remove a channel, its name and its messages. Returns DMXP_ERROR_BUSY if a live process
 * has it open.
 */
int32_t dmxp_channel_remove(const char *region, const char *channel);

/* ---- Producer ---------------------------------------------------------- */

/*
 * Open a channel for sending, creating the region and the channel if needed. options may
 * be NULL. Returns NULL on failure: see dmxp_last_error_code().
 */
ProducerHandle *dmxp_producer_open(const char *channel, const dmxp_options *options);

/*
 * Send one message. data may be NULL if len is 0. If the channel is full, waits for room
 * up to 5 seconds, and then returns DMXP_ERROR_CHANNEL_FULL.
 */
int32_t dmxp_producer_send(ProducerHandle *handle, const uint8_t *data, size_t len);

/* The same with a limit in milliseconds. 0: never wait; negative: wait for ever. */
int32_t dmxp_producer_send_timeout(ProducerHandle *handle,
                                   const uint8_t *data,
                                   size_t len,
                                   int32_t timeout_ms);

/*
 * Send count messages, all or none, waiting for room as dmxp_producer_send does. The
 * arrays may be NULL if count is 0. More messages than the channel has slots are
 * refused at once, with DMXP_ERROR_INVALID_ARG.
 */
int32_t dmxp_producer_send_batch(ProducerHandle *handle,
                                 const uint8_t *const *data_ptrs,
                                 const size_t *data_lens,
                                 size_t count);

/* The same with a limit, as in dmxp_producer_send_timeout. */
int32_t dmxp_producer_send_batch_timeout(ProducerHandle *handle,
                                         const uint8_t *const *data_ptrs,
                                         const size_t *data_lens,
                                         size_t count,
                                         int32_t timeout_ms);

/* The channel's number, or a negative error code. */
int32_t dmxp_producer_channel_id(ProducerHandle *handle);

/* NULL is allowed. */
void dmxp_producer_free(ProducerHandle *handle);

/* ---- Consumer ---------------------------------------------------------- */

/*
 * Open a channel for receiving, creating the region and the channel if needed, so programs
 * can start in any order. options may be NULL. Returns NULL on failure: see
 * dmxp_last_error_code().
 */
ConsumerHandle *dmxp_consumer_open(const char *channel, const dmxp_options *options);

/* The channel's number, or a negative error code. */
int32_t dmxp_consumer_channel_id(ConsumerHandle *handle);

/*
 * Receive the next message.
 *
 *   timeout_ms  negative: wait for ever (but see below); 0: don't wait;
 *               else milliseconds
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
 * If the consumer was opened with disconnect_after_ms, a negative timeout ends with
 * DMXP_ERROR_DISCONNECTED once the channel is empty and no live process has had a
 * producer for it for so long. The handle stays usable: call again to keep waiting.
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

/*
 * dmxp_consumer_peek with a timeout as for dmxp_consumer_receive_ext. A negative one waits
 * for ever, also with disconnect_after_ms.
 */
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
 * Describe a region as a JSON object. Only looks: it creates and changes nothing, and
 * doesn't count as a program that uses the region.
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
 * one. Returns DMXP_ERROR_BUSY if a process that may be alive has it open, unless force
 * is true; restart such processes afterwards. Succeeds if there is no such region. A region of another
 * layout version can be reset too, but who uses it is not checked: stop those programs
 * first.
 */
int32_t dmxp_region_reset(const char *region, bool force);

#ifdef __cplusplus
}
#endif

#endif /* DMXP_H */
