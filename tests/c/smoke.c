/* Compiled against include/dmxp.h and run by tests/ffi.rs, in a region of its own. */
#include "dmxp.h"

#include <stdio.h>
#include <string.h>

_Static_assert(sizeof(FFIMessageMeta) == 40, "meta size");
_Static_assert(offsetof(FFIMessageMeta, sender_runtime) == 28, "sender_runtime");
_Static_assert(offsetof(FFIMessageMeta, payload_len) == 32, "payload_len");
_Static_assert(sizeof(dmxp_options) == 24, "options size");
_Static_assert(offsetof(dmxp_options, region) == 8, "region");
_Static_assert(offsetof(dmxp_options, capacity) == 16, "capacity");
_Static_assert(offsetof(dmxp_options, disconnect_after_ms) == 20, "disconnect_after_ms");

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
    const char *channel = "smoke";
    uint8_t buf[4096], big[3000];
    size_t len;
    FFIMessageMeta meta;
    memset(big, 'x', sizeof big);

    CHECK(dmxp_consumer_open("256", NULL) == NULL);
    CHECK(dmxp_last_error(NULL, 0) > 0);
    CHECK(dmxp_last_error_code() == DMXP_ERROR_INVALID_ARG);

    /* The consumer may come first. */
    dmxp_options waiting = {.size = sizeof waiting, .capacity = 16, .disconnect_after_ms = 200};
    ConsumerHandle *c = dmxp_consumer_open(channel, &waiting);
    CHECK(c != NULL);
    len = sizeof buf;
    CHECK(dmxp_consumer_receive_ext(c, -1, buf, &len, NULL) == DMXP_ERROR_DISCONNECTED);
    CHECK(dmxp_consumer_disconnected(c) == 1);

    ProducerHandle *p = dmxp_producer_open(channel, NULL);
    CHECK(p != NULL);
    const int32_t id = dmxp_producer_channel_id(p);
    CHECK(id >= 0 && id == dmxp_consumer_channel_id(c));
    char number[16];
    snprintf(number, sizeof number, "%d", (int)id);
    CHECK(dmxp_producer_open(number, NULL) == NULL);
    CHECK(dmxp_last_error_code() == DMXP_ERROR_INVALID_ARG);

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
    CHECK(dmxp_channel_grow(NULL, "missing", 64, &capacity) == DMXP_ERROR_NOT_FOUND);
    CHECK(dmxp_channel_grow(NULL, channel, 64, &capacity) == DMXP_SUCCESS && capacity == 64);
    CHECK(dmxp_channel_grow(NULL, number, 128, NULL) == DMXP_ERROR_BUSY);

    len = 1;
    CHECK(dmxp_consumer_receive(c, true, buf, &len) == DMXP_ERROR_INVALID_ARG && len == 4);
    len = sizeof buf;
    CHECK(dmxp_consumer_peek(c, buf, &len, &meta) == DMXP_SUCCESS);
    CHECK(len == 4 && memcmp(buf, "zero", 4) == 0 && meta.channel_id == (uint32_t)id);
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

    for (int i = 0; i < 64; i++)
        CHECK(dmxp_producer_send_timeout(p, NULL, 0, 0) == DMXP_SUCCESS);
    CHECK(dmxp_producer_send_timeout(p, NULL, 0, 0) == DMXP_ERROR_CHANNEL_FULL);
    CHECK(dmxp_producer_send_batch_timeout(p, parts, lens, 2, 20) == DMXP_ERROR_CHANNEL_FULL);

    char json[4096];
    const int32_t json_len = dmxp_status_json(NULL, json, sizeof json);
    CHECK(json_len > 0 && (size_t)json_len == strlen(json));
    CHECK(strstr(json, "\"name\":\"smoke\"") != NULL);
    CHECK(dmxp_status_json("smoke-missing", NULL, 0) == DMXP_ERROR_NOT_FOUND);
    CHECK(dmxp_region_reset(NULL, false) == DMXP_ERROR_BUSY);

    CHECK(dmxp_channel_remove(NULL, channel) == DMXP_ERROR_BUSY);
    dmxp_producer_free(p);
    dmxp_consumer_free(c);
    CHECK(dmxp_channel_remove(NULL, channel) == DMXP_SUCCESS);
    CHECK(dmxp_region_reset(NULL, false) == DMXP_SUCCESS);
    CHECK(dmxp_status_json(NULL, json, sizeof json) == DMXP_ERROR_NOT_FOUND);
    return 0;
}
