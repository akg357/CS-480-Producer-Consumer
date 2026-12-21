#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include "prodcon_mutex.h"

// all of the  threads share this buffer and its positions.
char letter_buffer[BUFFER_CAPACITY];
int writeIndex = 0;
int readIndex = 0;
int letters_in_buffer = 0;



// letters selection and producer completion are protected by the mutex.
int next_letter_index = 0;
int finished_producers = 0;

pthread_mutex_t buffer_lock;
pthread_cond_t slot_available;

pthread_cond_t item_available;



//produce the next available letter until the alphabet is complete.
void *producer(void *arg)
{
    int producer_number = *(int *)arg;
    char currentLetter;


    while (1)


    {
        pthread_mutex_lock(&buffer_lock);

        // Wait while the buffer is full and letters remain.


        // The wait releases the mutex and reacquires it before returning.
        while (letters_in_buffer == BUFFER_CAPACITY &&
               next_letter_index < ALPHABET_SIZE)
        {
            pthread_cond_wait(&slot_available, &buffer_lock);
        }


        // record completion once before this producer exits.
        if (next_letter_index == ALPHABET_SIZE)
        {
            finished_producers++;

            // wke consumers so they can check whether to stop.
            if (finished_producers == PRODUCER_COUNT)
            {
                pthread_cond_broadcast(&item_available);
            }

            pthread_mutex_unlock(&buffer_lock);
            return NULL;
        }

        //select and insert the letter under the same lock.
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

        // Printing inside the lock preserves the insertion order.
        printf("Producer %d inserted %c\n",
               producer_number, currentLetter);

        pthread_cond_signal(&item_available);

        // Producers waiting for space must also wake after z is inserted.
        if (next_letter_index == ALPHABET_SIZE)
        {
            pthread_cond_broadcast(&slot_available);
        }

        pthread_mutex_unlock(&buffer_lock);
    }
}

// Remove buffered letters in the order they were inserted.
void *consumer(void *arg)
{
    int consumer_number = *(int *)arg;
    char currentLetter;

    while (1)
    {
        pthread_mutex_lock(&buffer_lock);

        // An empty buffer may still receive letters from producers.
        while (letters_in_buffer == 0 &&
               finished_producers < PRODUCER_COUNT)
        {
            pthread_cond_wait(&item_available, &buffer_lock);
        }

        // Stop only after production ends and the buffer is empty.
        if (letters_in_buffer == 0 &&
            finished_producers == PRODUCER_COUNT)
        {
            pthread_mutex_unlock(&buffer_lock);
            return NULL;
        }

        // Read the oldest letter and update the buffer position.
        currentLetter = letter_buffer[readIndex];
        letters_in_buffer--;
        readIndex++;

        if (readIndex == BUFFER_CAPACITY)
        {
            readIndex = 0;
        }

        // Keep removal messages in the actual order of operations.
        printf("Consumer %d removed %c\n",
               consumer_number, currentLetter);

        // A producer can use the slot that was just emptied.
        pthread_cond_signal(&slot_available);

        pthread_mutex_unlock(&buffer_lock);
    }
}

// Set up synchronization, start the threads, and wait for completion.
int main(void)
{
    pthread_t producer_threads[PRODUCER_COUNT];
    pthread_t consumer_threads[CONSUMER_COUNT];

    int producer_numbers[PRODUCER_COUNT];
    int consumer_numbers[CONSUMER_COUNT];
    int status;
    int i;

    // Initialize the mutex before starting any threads.
    status = pthread_mutex_init(&buffer_lock, NULL);

    if (status != 0)
    {
        fprintf(stderr, "Mutex initialization failed: %s\n",
                strerror(status));
        return EXIT_FAILURE;
    }

    // Producers wait on this condition when the buffer is full.
    status = pthread_cond_init(&slot_available, NULL);

    if (status != 0)
    {
        fprintf(stderr, "Slot condition initialization failed: %s\n",
                strerror(status));
        pthread_mutex_destroy(&buffer_lock);
        return EXIT_FAILURE;
    }

    // Consumers wait on this condition when the buffer is empty.
    status = pthread_cond_init(&item_available, NULL);

    if (status != 0)
    {
        fprintf(stderr, "Item condition initialization failed: %s\n",
                strerror(status));
        pthread_cond_destroy(&slot_available);
        pthread_mutex_destroy(&buffer_lock);
        return EXIT_FAILURE;
    }

    printf("Producers: %d\n", PRODUCER_COUNT);
    printf("Consumers: %d\n", CONSUMER_COUNT);
    printf("Buffer size: %d\n", BUFFER_CAPACITY);

    //giveseach thread a separate number that remains valid until joining.
    for (i = 0; i < PRODUCER_COUNT; i++)
    {


        producer_numbers[i] = i + 1;
    }

    for (i = 0; i < CONSUMER_COUNT; i++)
    {


        consumer_numbers[i] = i + 1;
    }


    //start producer threads.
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

    //wait for all producers to finish generating letters.
    for (i = 0; i < PRODUCER_COUNT; i++)
    {
        pthread_join(producer_threads[i], NULL);
    }

    // Con must finish removing any remaining letters.
    for (i = 0; i < CONSUMER_COUNT; i++)
    {
        pthread_join(consumer_threads[i], NULL);
    }

    //release resources after every thread has finished.
    pthread_cond_destroy(&slot_available);
    pthread_cond_destroy(&item_available);
    pthread_mutex_destroy(&buffer_lock);

    printf("All letters consumed. All threads finished.\n");

    return EXIT_SUCCESS;
}