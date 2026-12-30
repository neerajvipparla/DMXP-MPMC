/* Compiled against include/dmxp.h and run by tests/ffi.rs. */
#include "dmxp.h"

#include <stdio.h>
#include <string.h>

_Static_assert(sizeof(FFIMessageMeta) == 40, "meta size");
_Static_assert(offsetof(FFIMessageMeta, sender_runtime) == 28, "sender_runtime");
_Static_assert(offsetof(FFIMessageMeta, payload_len) == 32, "payload_len");

#define CHECK(cond)                                                      \
    do {                                                                 \
        if (!(cond)) {                                                   \
            char why[256];                                               \
            dmxp_last_error(why, sizeof why);                            \
            fprintf(stderr, "line %d: %s (%s)\n", __LINE__, #cond, why); \
            return 1;                                                    \
        }                                                                \
    } while (0)

int main(void) {
    const uint32_t channel = 200;
    uint8_t buf[4096], big[3000];
    size_t len, count;
    uint32_t ids[256];
    FFIMessageMeta meta;
    memset(big, 'x', sizeof big);

    CHECK(dmxp_consumer_new(channel + 1) == NULL);
    CHECK(dmxp_last_error(NULL, 0) > 0);
    CHECK(dmxp_last_error_code() == DMXP_ERROR_NOT_FOUND);

    ProducerHandle *p = dmxp_producer_new(channel, 16);
    CHECK(p != NULL);
    ConsumerHandle *c = dmxp_consumer_new(channel);
    CHECK(c != NULL);

    CHECK(dmxp_channel_count() >= 1);
    CHECK(dmxp_list_channels(ids, 256, &count) == DMXP_SUCCESS && count >= 1);

    len = sizeof buf;
    CHECK(dmxp_consumer_receive(c, false, buf, &len) == DMXP_ERROR_EMPTY);
    len = sizeof buf;
    CHECK(dmxp_consumer_receive_ext(c, 5, buf, &len, NULL) == DMXP_ERROR_TIMEOUT);

    const uint8_t *parts[2] = {(const uint8_t *)"one", big};
    const size_t lens[2] = {3, sizeof big};
    CHECK(dmxp_producer_send(p, (const uint8_t *)"zero", 4) == DMXP_SUCCESS);
    CHECK(dmxp_producer_send_batch(p, parts, lens, 2) == DMXP_SUCCESS);

    /* Growing keeps the three unread messages, which are received below. */
    uint32_t capacity = 0;
    CHECK(dmxp_channel_grow(channel + 1, 64, &capacity) == DMXP_ERROR_NOT_FOUND);
    CHECK(dmxp_channel_grow(channel, 64, &capacity) == DMXP_SUCCESS && capacity == 64);
    CHECK(dmxp_channel_grow(channel, 128, NULL) == DMXP_ERROR_BUSY);

    len = 1;
    CHECK(dmxp_consumer_receive(c, true, buf, &len) == DMXP_ERROR_INVALID_ARG && len == 4);
    len = sizeof buf;
    CHECK(dmxp_consumer_peek(c, buf, &len, &meta) == DMXP_SUCCESS);
    CHECK(len == 4 && memcmp(buf, "zero", 4) == 0 && meta.channel_id == channel);
    len = sizeof buf;
    CHECK(dmxp_consumer_peek_timeout(c, -1, buf, &len, NULL) == DMXP_SUCCESS);
    len = sizeof buf;
    CHECK(dmxp_consumer_receive(c, true, buf, &len) == DMXP_SUCCESS && len == 4);
    len = sizeof buf;
    CHECK(dmxp_consumer_receive_ext(c, -1, buf, &len, &meta) == DMXP_SUCCESS);
    CHECK(len == 3 && memcmp(buf, "one", 3) == 0 && meta.payload_len == 3);
    len = sizeof buf;
    CHECK(dmxp_consumer_receive_ext(c, 1000, buf, &len, &meta) == DMXP_SUCCESS);
    CHECK(len == sizeof big && memcmp(buf, big, len) == 0 && meta.payload_len == len);

    dmxp_producer_free(p);
    dmxp_consumer_free(c);
    return 0;
}
