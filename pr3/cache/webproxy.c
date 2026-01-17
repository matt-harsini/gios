#include <errno.h>
#include <fcntl.h>
#include <getopt.h>
#include <limits.h>
#include <mqueue.h>
#include <printf.h>
#include <pthread.h>
#include <semaphore.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/signal.h>
#include <unistd.h>

#include "cache-student.h"
#include "gfserver.h"
#include "steque.h"

// Note that the -n and -z parameters are NOT used for Part 1

#define USAGE                                                                  \
  "usage:\n"                                                                   \
  "  webproxy [options]\n"                                                     \
  "options:\n"                                                                 \
  "  -n [segment_count]  Number of segments to use (Default: 8)\n"             \
  "  -p [listen_port]    Listen port (Default: 25462)\n"                       \
  "  -s [server]         The server to connect to (Default: GitHub test "      \
  "data)\n"                                                                    \
  "  -t [thread_count]   Num worker threads (Default: 8 Range: 200)\n"         \
  "  -z [segment_size]   The segment size (in bytes, Default: 5712).\n"        \
  "  -h                  Show this help message\n"

// Options
static struct option gLongOptions[] = {
    {"server", required_argument, NULL, 's'},
    {"segment-count", required_argument, NULL, 'n'},
    {"listen-port", required_argument, NULL, 'p'},
    {"thread-count", required_argument, NULL, 't'},
    {"segment-size", required_argument, NULL, 'z'},
    {"help", no_argument, NULL, 'h'},

    {"hidden", no_argument, NULL, 'i'}, // server side
    {NULL, 0, NULL, 0}};

// gfs
static gfserver_t gfs;
// handles cache
extern ssize_t handle_with_cache(gfcontext_t *ctx, char *path, void *arg);
struct shared_buffer *shbuf;
struct handle_arg *handle_arg;
int shared_memory;
steque_t queue;
size_t segsize = 5712;

static void _sig_handler(int signo) {
  if (signo == SIGTERM || signo == SIGINT) {
    while (!steque_isempty(&handle_arg->queue)) {
      struct segments *seg = steque_pop(&handle_arg->queue);
      if (seg) {
        if (seg->addr) {
          if (sem_destroy(&seg->addr->rsem) != 0 ||
              sem_destroy(&seg->addr->wsem) != 0 ||
              sem_destroy(&seg->addr->wsize) != 0 ||
              sem_destroy(&seg->addr->rsize) != 0) {
            perror("Error removing semaphores");
          }
          if (seg->addr->buf) {
            munmap(seg->addr->buf, segsize);
          }
          munmap(seg->addr, sizeof(struct shared_buffer));
        }
        shm_unlink(seg->name);
        free(seg);
      }
    }
    if (handle_arg != NULL) {
      free(handle_arg);
    }
    gfserver_stop(&gfs);
    exit(signo);
  }
}

int main(int argc, char **argv) {
  int option_char = 0;
  char *server = "https://raw.githubusercontent.com/gt-cs6200/image_data";
  unsigned int nsegments = 8;
  unsigned short port = 25462;
  unsigned short nworkerthreads = 8;

  // disable buffering on stdout so it prints immediately */
  setbuf(stdout, NULL);

  if (signal(SIGTERM, _sig_handler) == SIG_ERR) {
    fprintf(stderr, "Can't catch SIGTERM...exiting.\n");
    exit(SERVER_FAILURE);
  }

  if (signal(SIGINT, _sig_handler) == SIG_ERR) {
    fprintf(stderr, "Can't catch SIGINT...exiting.\n");
    exit(SERVER_FAILURE);
  }

  // Parse and set command line arguments */
  while ((option_char = getopt_long(argc, argv, "s:qht:xn:p:lz:", gLongOptions,
                                    NULL)) != -1) {
    switch (option_char) {
    default:
      fprintf(stderr, "%s", USAGE);
      exit(__LINE__);
    case 'h': // help
      fprintf(stdout, "%s", USAGE);
      exit(0);
      break;
    case 'p': // listen-port
      port = atoi(optarg);
      break;
    case 's': // file-path
      server = optarg;
      break;
    case 'n': // segment count
      nsegments = atoi(optarg);
      break;
    case 'z': // segment size
      segsize = atoi(optarg);
      break;
    case 't': // thread-count
      nworkerthreads = atoi(optarg);
      break;
    case 'i':
    // do not modify
    case 'O':
    case 'A':
    case 'N':
      // do not modify
    case 'k':
      break;
    }
  }

  if (server == NULL) {
    fprintf(stderr, "Invalid (null) server name\n");
    exit(__LINE__);
  }

  if (segsize < 824) {
    fprintf(stderr, "Invalid segment size\n");
    exit(__LINE__);
  }

  if (port > 65332) {
    fprintf(stderr, "Invalid port number\n");
    exit(__LINE__);
  }
  if ((nworkerthreads < 1) || (nworkerthreads > 200)) {
    fprintf(stderr, "Invalid number of worker threads\n");
    exit(__LINE__);
  }
  if (nsegments < 1) {
    fprintf(stderr, "Must have a positive number of segments\n");
    exit(__LINE__);
  }

  // Initialize shared memory set-up here
  steque_init(&queue);

  size_t page_size = getpagesize();

  // Calculate control structure size aligned to page boundary
  size_t control_size =
      (sizeof(struct shared_buffer) + page_size - 1) & ~(page_size - 1);

  // Calculate total size needed, ensuring it's a multiple of page size
  size_t total_size = control_size + segsize;
  size_t aligned_total_size = (total_size + page_size - 1) & ~(page_size - 1);

  // call in a loop till nsegments
  for (int i = 0; i < nsegments; i++) {
    struct segments *seg = malloc(sizeof(struct segments));
    sprintf(seg->name, "%s-%zu-%d-%d", SHARED_MEM, segsize, getpid(), i);

    shared_memory = shm_open(seg->name, O_CREAT | O_RDWR, 0777);

    if (shared_memory == -1) {
      perror("Error creating shared memory object");
      exit(EXIT_FAILURE);
    }

    if (ftruncate(shared_memory, aligned_total_size) == -1) {
      perror("Error calling ftruncate()");
      exit(EXIT_FAILURE);
    }

    seg->addr = mmap(NULL, sizeof(struct shared_buffer), PROT_READ | PROT_WRITE,
                     MAP_SHARED, shared_memory, 0);

    if (seg->addr == MAP_FAILED) {
      perror("Error calling mmap() for addr");
      exit(EXIT_FAILURE);
    }

    seg->addr->buf = mmap(NULL, segsize, PROT_READ | PROT_WRITE, MAP_SHARED,
                          shared_memory, control_size);

    if (seg->addr->buf == MAP_FAILED) {
      perror("Error calling mmap() for buf");
      exit(EXIT_FAILURE);
    }

    seg->addr->file_sz = 0;
    seg->addr->segsize = segsize;

    if (sem_init(&seg->addr->rsem, 1, 0) == -1) {
      perror("Error calling sem_init()");
      exit(EXIT_FAILURE);
    }

    if (sem_init(&seg->addr->wsem, 1, 1) == -1) {
      perror("Error calling sem_init()");
      exit(EXIT_FAILURE);
    }

    if (sem_init(&seg->addr->rsize, 1, 0) == -1) {
      perror("Error calling sem_init()");
      exit(EXIT_FAILURE);
    }

    if (sem_init(&seg->addr->wsize, 1, 0) == -1) {
      perror("Error calling sem_init()");
      exit(EXIT_FAILURE);
    }
    steque_enqueue(&queue, seg);
  }

  handle_arg = (struct handle_arg *)malloc(sizeof(struct handle_arg));
  handle_arg->mq = mq_open(MSG_Q, O_RDWR);

  while (handle_arg->mq == -1) {
    printf("Unable to initialize message queue, retrying...\n");
    sleep(1);
    handle_arg->mq = mq_open(MSG_Q, O_RDWR);
  }

  handle_arg->server = server;
  handle_arg->queue = queue;

  int status = pthread_mutex_init(&handle_arg->m, NULL);

  if (status == -1) {
    perror("Something went wrong trying to init mutex in webproxy.c");
  }

  pthread_cond_init(&handle_arg->c, NULL);

  if (status == -1) {
    perror("Something went wrong trying to init mutex in webproxy.c");
  }

  // Initialize server structure here
  gfserver_init(&gfs, nworkerthreads);

  // Set server options here
  gfserver_setopt(&gfs, GFS_PORT, port);
  gfserver_setopt(&gfs, GFS_WORKER_FUNC, handle_with_cache);
  gfserver_setopt(&gfs, GFS_MAXNPENDING, 187);

  // Set up arguments for worker here
  for (int i = 0; i < nworkerthreads; i++) {
    gfserver_setopt(&gfs, GFS_WORKER_ARG, i, handle_arg);
  }

  // Invoke the framework - this is an infinite loop and will not return
  printf("Running webproxy server.\n");
  gfserver_serve(&gfs);

  // line never reached
  return -1;
}
