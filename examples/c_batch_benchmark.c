#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <time.h>
#include <string.h>

#include "../include/dmxp.h"

// --- Benchmark ---

int main() {
    dmxp_options options = {.size = sizeof options, .capacity = 1024 * 64};
    int TOTAL_MESSAGES = 1000000;
    int BATCH_SIZE = 32;
    int ITERATIONS = TOTAL_MESSAGES / BATCH_SIZE;

    printf("Starting C Batch Benchmark (Batch Size: %d)...\n", BATCH_SIZE);
    
    // 1. Setup Producer
    ProducerHandle* producer = dmxp_producer_open("c-benchmark", &options);
    if (!producer) { fprintf(stderr, "Failed to create producer\n"); return 1; }

    // 2. Setup Consumer
    ConsumerHandle* consumer = dmxp_consumer_open("c-benchmark", NULL);
    if (!consumer) { fprintf(stderr, "Failed to create consumer\n"); return 1; }

    // Prepare Batch
    const uint8_t* payloads[BATCH_SIZE];
    size_t lengths[BATCH_SIZE];
    uint8_t buffer_pool[BATCH_SIZE][32];

    for(int i=0; i<BATCH_SIZE; i++) {
        memset(buffer_pool[i], 'B', 32);
        payloads[i] = buffer_pool[i];
        lengths[i] = 32;
    }

    uint8_t rx_buf[128];
    size_t rx_len = 128;
    
    // Heat up
    dmxp_producer_send_batch(producer, payloads, lengths, BATCH_SIZE);
    for(int k=0; k<BATCH_SIZE; k++) {
        rx_len = 128;
        dmxp_consumer_receive_ext(consumer, 0, rx_buf, &rx_len, NULL);
    }

    // Measure
    struct timespec start, end;
    clock_gettime(CLOCK_MONOTONIC, &start);

    for (int i = 0; i < ITERATIONS; i++) {
        // Batch Send
        int res_send = dmxp_producer_send_batch(producer, payloads, lengths, BATCH_SIZE);
        if (res_send != DMXP_SUCCESS) { printf("Batch Send failed at %d: %d\n", i, res_send); break; }

        // Individual Receives (Consumer doesn't have batch receive yet)
        for(int k=0; k<BATCH_SIZE; k++) {
            rx_len = 128;
            int res_recv = dmxp_consumer_receive_ext(consumer, 0, rx_buf, &rx_len, NULL); 
            if (res_recv != DMXP_SUCCESS) { printf("Recv failed at %d sub %d, error %d\n", i, k, res_recv); break; }
        }
    }

    clock_gettime(CLOCK_MONOTONIC, &end);

    // Results
    double elapsed = (end.tv_sec - start.tv_sec) + (end.tv_nsec - start.tv_nsec) / 1e9;
    double msgs_per_sec = (double)(ITERATIONS * BATCH_SIZE) / elapsed;

    printf("\n--- Results ---\n");
    printf("Total Messages: %d\n", ITERATIONS * BATCH_SIZE);
    printf("Time: %.4f s\n", elapsed);
    printf("Throughput: %.2f Messages/sec\n", msgs_per_sec);
    
    dmxp_producer_free(producer);
    dmxp_consumer_free(consumer);
    return 0;
}
