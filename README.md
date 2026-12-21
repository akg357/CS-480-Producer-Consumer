# Producer/Consumer Synchronization

Producer and consumer threads in C share a circular buffer to pass the letters a to z. One version uses a mutex and condition variables, the other uses semaphores. Built for CS 480 (Operating Systems) at NAU.

## Run

```bash
gcc prodcon_mutex.c -o prodcon_mutex -pthread
gcc prodcon_semaphore.c -o prodcon_semaphore -pthread
./prodcon_mutex
./prodcon_semaphore
```

## Demo

[Watch the video demo](https://www.youtube.com/watch?v=7b4lCT3znt4)
