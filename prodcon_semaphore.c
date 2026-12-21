#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <pthread.h>
#include <semaphore.h>
#include "prodcon_semaphore.h"

//all threads share this buffer and its positions.
char letter_buffer[BUFFER_CAPACITY];
int writeIndex = 0;
int readIndex = 0;
int letters_in_buffer = 0;

// these counters are protected by buffer_access.
int next_letter_index = 0;
int finished_producers = 0;

//count available slots and items.
// buffer_access allows one thread at a time to change shared data.
sem_t slots_available;
sem_t items_available;
sem_t buffer_access;

// Reserve 
//  slot and insert the next available letter.
void *producer(void *arg)
{
    int producer_number = *(int *)arg;

    char currentLetter;

    int i;

    while (1)
    {
        // Wait for space before acquiring exclusive buffer access.
        // Retry if a signal interrupts the wait.
        while (sem_wait(&slots_available) == -1)
        {
            if (errno != EINTR)
            {
                perror("Slot wait failed");

                exit(EXIT_FAILURE);
            }
        }

        // Protect the buffer and shared counters.
        while (sem_wait(&buffer_access) == -1)
        {
            if (errno != EINTR)

            {
                perror("Buffer wait failed");

                exit(EXIT_FAILURE);
            }
        }

        // Record completion once before this producer exits.
        if (next_letter_index == ALPHABET_SIZE)
        {
            finished_producers++;

            // The last producer wakes every consumer.
            // These extra posts are completion notices, not new letters.
            if (finished_producers == PRODUCER_COUNT)
            {
                for (i = 0; i < CONSUMER_COUNT; i++)
                {
                    sem_post(&items_available);
                }
            }

            sem_post(&buffer_access);

            // Return the slot reserved by this producer without using it.
            sem_post(&slots_available);
            return NULL;
        }

        // Select and insert the letter while holding exclusive access.
        currentLetter = 'a' + next_letter_index;
        letter_buffer[writeIndex] = currentLetter;

        next_letter_index++;
        letters_in_buffer++;
        writeIndex++;

        // Continue from the first slot after reaching the end.
        if (writeIndex == BUFFER_CAPACITY)
        {
            writeIndex = 0;
        }

        printf("Producer %d inserted %c\n",
               producer_number, currentLetter);

        // Release the buffer and announce the inserted item.
        sem_post(&buffer_access);
        sem_post(&items_available);
    }
}

// Removee buffered letters until production and consumption are complete.
void *consumer(void *arg)
{
    int consumer_number = *(int *)arg;
    char currentLetter;
    // while true 
    while (1)
    {
        // wait for an item or a completion notice without locking the buffer.
        while (sem_wait(&items_available) == -1)
        {
            if (errno != EINTR)
            {
                perror("Item wait failed");
                exit(EXIT_FAILURE);
            }
        }

        // acquire exclusive access before checking the buffer.
        while (sem_wait(&buffer_access) == -1)
        {
            if (errno != EINTR)
            {
                perror("Buffer wait failed");
                exit(EXIT_FAILURE);
            }
        }

        // Check for completion before attempting to remove a letter.
        if (letters_in_buffer == 0 &&
            finished_producers == PRODUCER_COUNT)
        {
            sem_post(&buffer_access);

            // No item was removed, so no free slot should be posted.
            return NULL;
        }

        //remove the oldest letter and update the buffer position.
        currentLetter = letter_buffer[readIndex];
        letters_in_buffer--;
        readIndex++;

        if (readIndex == BUFFER_CAPACITY)
        {
            readIndex = 0;
        }

        // Print before releasing access to preserve removal order.
        printf("Consumer %d removed %c\n",
               consumer_number, currentLetter);

        //return the emptied slot after releasing the buffer.
        sem_post(&buffer_access);
        sem_post(&slots_available);
    }
}

// initialize semaphores, start the threads, and release resources afterward.
int main(void)
{
    pthread_t producer_threads[PRODUCER_COUNT];
    pthread_t consumer_threads[CONSUMER_COUNT];

    int producer_numbers[PRODUCER_COUNT];
    int consumer_numbers[CONSUMER_COUNT];
    int status;
    int i;

    // every slot is initially available.
    // The zero argument specifies sharing between threads in this process.
    status = sem_init(&slots_available, 0, BUFFER_CAPACITY);

    if (status == -1)
    {
        perror("Slots semaphore initialization failed");
        return EXIT_FAILURE;
    }

    // No letters are buffered at startup.
    status = sem_init(&items_available, 0, 0);

    if (status == -1)

    {

        perror("Items semaphore initialization failed");

        sem_destroy(&slots_available);

        return EXIT_FAILURE;
    }

    // initialize binary access to allow one thread into the buffer.
    status = sem_init(&buffer_access, 0, 1);

    if (status == -1)
    {
        perror("Buffer semaphore initialization failed");

        sem_destroy(&items_available);

        sem_destroy(&slots_available);

        return EXIT_FAILURE;
    }

    printf("Producers: %d\n", PRODUCER_COUNT);
    printf("Consumers: %d\n", CONSUMER_COUNT);
    printf("Buffer size: %d\n", BUFFER_CAPACITY);

    // keep each thread's number in a separate array entry.
    for (i = 0; i < PRODUCER_COUNT; i++)

    
    {
        producer_numbers[i] = i + 1;
    }

    for (i = 0; i < CONSUMER_COUNT; i++)
    {
        consumer_numbers[i] = i + 1;
    }

    // Start producer threads.
    for (i = 0; i < PRODUCER_COUNT; i++)
    {
        status = pthread_create(&producer_threads[i], NULL,
                                producer, &producer_numbers[i]);

        if (status != 0)
        {
            fprintf(stderr, "Producer creation failed: %s\n",
                    strerror(status));
            exit(EXIT_FAILURE);
        }
    }

    // Start consumer threads.
    for (i = 0; i < CONSUMER_COUNT; i++)
    {
        status = pthread_create(&consumer_threads[i], NULL,
                                consumer, &consumer_numbers[i]);

        if (status != 0)
        {
            fprintf(stderr, "Consumer creation failed: %s\n",
                    strerror(status));
            exit(EXIT_FAILURE);
        }
    }

    // Wait for all producers to finish.
    for (i = 0; i < PRODUCER_COUNT; i++)
    {
        pthread_join(producer_threads[i], NULL);
    }

    // Wait for consumers to empty the buffer and exit.
    for (i = 0; i < CONSUMER_COUNT; i++)
    {
        pthread_join(consumer_threads[i], NULL);
    }

    // All threads have finished using the semaphores.
    sem_destroy(&slots_available);
    sem_destroy(&items_available);
    sem_destroy(&buffer_access);

    printf("All letters consumed. All threads finished.\n");

    return EXIT_SUCCESS;
}