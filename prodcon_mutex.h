#ifndef PRODCON_MUTEX_H
#define PRODCON_MUTEX_H

// Change these settings before recompiling each test.
#define PRODUCER_COUNT 2
#define CONSUMER_COUNT 3
#define BUFFER_CAPACITY 1

#define ALPHABET_SIZE 26

// Thread counts and buffer capacity must be positive.
#if PRODUCER_COUNT <= 0 || CONSUMER_COUNT <= 0 || BUFFER_CAPACITY <= 0
#error "Thread counts and buffer capacity must be positive."
#endif

//initialize resources, run the threads, and clean up.
int main(void);

// Generate  the letters and place them in the buffer.
void *producer(void *arg);

// Remove letters until all production and consumption are complete.
void *consumer(void *arg);

#endif