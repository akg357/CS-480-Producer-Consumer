#ifndef PRODCON_SEMAPHORE_H
#define PRODCON_SEMAPHORE_H

// change these settings before recompiling each test.
#define PRODUCER_COUNT 3
#define CONSUMER_COUNT 2
#define BUFFER_CAPACITY 5

#define ALPHABET_SIZE 26

// the threads counts and buffer capacity must be positive.
#if PRODUCER_COUNT <= 0 || CONSUMER_COUNT <= 0 || BUFFER_CAPACITY <= 0
#error "Thread counts and buffer capacity must be positive."
#endif

// Initialize the resources, run the threads, and clean up.
int main(void);

// Generate all letters and place them in the buffer.
void *producer(void *arg);

// remove letters until all production and consumption are complete.
void *consumer(void *arg);

#endif