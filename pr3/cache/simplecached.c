#include "cache-student.h"
#include "gfserver.h"
#include "shm_channel.h"
#include "simplecache.h"
#include "steque.h"
#include <curl/curl.h>
#include <errno.h>
#include <fcntl.h>
#include <getopt.h>
#include <limits.h>
#include <mqueue.h>
#include <printf.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/signal.h>
#include <unistd.h>

// CACHE_FAILURE
#if !defined(CACHE_FAILURE)
#define CACHE_FAILURE (-1)
#endif

#define MAX_CACHE_REQUEST_LEN 6100
#define MAX_SIMPLE_CACHE_QUEUE_SIZE 780
#define READ_BUF 2048
#define RECV_BUF 2048
#define GF_404 "FILE_NOT_FOUND"
#define GF_200 "FILE_FOUND"

unsigned long int cache_delay;
steque_t queue;
pthread_mutex_t m = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t c = PTHREAD_COND_INITIALIZER;
mqd_t mq;
int shared_memory;
void *shbuf;
struct shared_buffer *seg;
typedef struct request {
  char *path;
} request;
struct mq_attr attr;

static void _sig_handler(int signo) {
  if (signo == SIGTERM || signo == SIGINT) {
    // This is where your IPC clean up should occur
    simplecache_destroy();
    mq_close(mq);
    mq_unlink(MSG_Q);
    close(shared_memory);
    steque_destroy(&queue);
    exit(signo);
  }
}

#define USAGE                                                                  \
  "usage:\n"                                                                   \
  "  simplecached [options]\n"                                                 \
  "options:\n"                                                                 \
  "  -c [cachedir]       Path to static files (Default: ./)\n"                 \
  "  -t [thread_count]   Thread count for work queue (Default is 10, Range "   \
  "is 1-175)\n"                                                                \
  "  -d [delay]          Delay in simplecache_get (Default is 0, Range is "    \
  "0-25000 (microseconds)\n "                                                  \
  "  -h                  Show this help message\n"

// OPTIONS
static struct option gLongOptions[] = {
    {"cachedir", required_argument, NULL, 'c'},
    {"nthreads", required_argument, NULL, 't'},
    {"help", no_argument, NULL, 'h'},
    {"hidden", no_argument, NULL, 'i'},      /* server side */
    {"delay", required_argument, NULL, 'd'}, // delay.
    {NULL, 0, NULL, 0}};

void Usage() { fprintf(stdout, "%s", USAGE); }

void *handle(void *arg) {
  request *req = NULL;
  char recv_buf[RECV_BUF];
  char segsize_recv_buf[RECV_BUF];
  struct stat st;
  int bytes_read;

  while (1) {
    printf("Before lock\n");
    pthread_mutex_lock(&m);
    printf("After lock\n");
    while (steque_isempty(&queue)) {
      printf("Here in steque is empty\n");
      pthread_cond_wait(&c, &m);
    }
    if (!steque_isempty(&queue)) {
      req = (request *)steque_pop(&queue);
    }
    pthread_mutex_unlock(&m);
    printf("After unlock\n");

    if (req == NULL) {
      fprintf(stderr, "Unable to get request object\n");
      exit(EXIT_FAILURE);
    }

    strcpy(recv_buf, req->path);

    char *shared_mem = strtok(recv_buf, " ");
    strcpy(segsize_recv_buf, shared_mem);

    char *path = strtok(NULL, " ");

    shared_memory = shm_open(shared_mem, O_RDWR, 0777);

    if (shared_memory == -1) {
      perror("Error calling shm_open()");
      exit(EXIT_FAILURE);
    }

    strtok(segsize_recv_buf, "-");
    char *str_segsize = strtok(NULL, "-");

    printf("Segsize: %s\n", str_segsize);

    char *endptr;
    int num_segsize = strtol(str_segsize, &endptr, 10);
    size_t page_size = getpagesize();

    // Calculate control structure size aligned to page boundary
    size_t control_size =
        (sizeof(struct shared_buffer) + page_size - 1) & ~(page_size - 1);

    // set to segment size in webrpoxy.c
    seg = mmap(NULL, sizeof(struct shared_buffer), PROT_READ | PROT_WRITE,
               MAP_SHARED, shared_memory, 0);

    if (seg == MAP_FAILED) {
      perror("Error calling mmap() for seg");
      exit(EXIT_FAILURE);
    }

    shbuf = mmap(NULL, num_segsize, PROT_READ | PROT_WRITE, MAP_SHARED,
                 shared_memory, control_size);

    if (shbuf == MAP_FAILED) {
      perror("Error calling mmap() for shbuf");
      exit(EXIT_FAILURE);
    }

    int fd = simplecache_get(path);
    printf("Path: %s\n", path);

    if (fd == -1) {
      printf("Here in if fd == -1\n");
      seg->file_sz = 0;
      free(req);
      if (sem_post(&seg->rsize) == -1) {
        perror("Error calling sem_post() in simple_cached.c.");
        exit(EXIT_FAILURE);
      }

      printf("Here after rsem post\n");

      if (sem_wait(&seg->wsize) == -1) {
        perror("Error calling sem_post() in simple_cached.c.");
        exit(EXIT_FAILURE);
      }

      printf("Here after wsem wait\n");
      continue;
    }

    fstat(fd, &st);
    seg->file_sz = st.st_size;
    if (sem_post(&seg->rsize) == -1) {
      perror("Error calling sem_post() in simple_cached.c.");
      exit(EXIT_FAILURE);
    }

    if (sem_wait(&seg->wsize) == -1) {
      perror("Error calling sem_post() in simple_cached.c.");
      exit(EXIT_FAILURE);
    }

    int offset = 0;
    while ((bytes_read = pread(fd, shbuf, num_segsize, offset)) != 0) {
      if (sem_wait(&seg->wsem) == -1) {
        perror("Error calling sem_post() in simple_cached.c.");
        exit(EXIT_FAILURE);
      }
      if (bytes_read == -1) {
        perror("Error calling pread().");
      }

      offset += bytes_read;
      seg->read_len = bytes_read;

      printf("Bytes read: %d\nOffset: %d\n", bytes_read, offset);
      if (sem_post(&seg->rsem) == -1) {
        perror("Error calling sem_post() in simple_cached.c.");
        exit(EXIT_FAILURE);
      }
    }

    if (sem_wait(&seg->wsem) == -1) {
      perror("Error calling sem_wait() in simple_cached.c.");
      exit(EXIT_FAILURE);
    }

    seg->read_len = 0;
    seg->file_sz = 0;
    free(req);
  }
}

int main(int argc, char **argv) {
  int nthreads = 10;
  char *cachedir = "locals.txt";
  char option_char;

  /* disable buffering to stdout */
  setbuf(stdout, NULL);

  while ((option_char = getopt_long(argc, argv, "d:ic:hlt:x", gLongOptions,
                                    NULL)) != -1) {
    switch (option_char) {
    default:
      Usage();
      exit(1);
    case 't': // thread-count
      nthreads = atoi(optarg);
      break;
    case 'h': // help
      Usage();
      exit(0);
      break;
    case 'c': // cache directory
      cachedir = optarg;
      break;
    case 'd':
      cache_delay = (unsigned long int)atoi(optarg);
      break;
    case 'i': // server side usage
    case 'o': // do not modify
    case 'a': // experimental
      break;
    }
  }

  if (cache_delay > 2500000) {
    fprintf(stderr, "Cache delay must be less than 25000 (us)\n");
    exit(__LINE__);
  }

  if ((nthreads > 175) || (nthreads < 1)) {
    fprintf(stderr, "Invalid number of threads must be in between 1-200\n");
    exit(__LINE__);
  }

  if (SIG_ERR == signal(SIGINT, _sig_handler)) {
    fprintf(stderr, "Unable to catch SIGINT...exiting.\n");
    exit(CACHE_FAILURE);
  }

  if (SIG_ERR == signal(SIGTERM, _sig_handler)) {
    fprintf(stderr, "Unable to catch SIGTERM...exiting.\n");
    exit(CACHE_FAILURE);
  }

  /*Initialize cache*/
  simplecache_init(cachedir);

  // Cache should go here
  char buf[MAX_MSG_SIZE + 1];
  memset(buf, 0, sizeof(buf));

  pthread_t worker_threads[nthreads];
  steque_init(&queue);
  int status = pthread_mutex_init(&m, NULL);

  if (status == -1) {
    perror("Error initializing mutex");
    exit(EXIT_FAILURE);
  }

  attr.mq_flags = 0;
  attr.mq_maxmsg = MAX_MSG;
  attr.mq_msgsize = MAX_MSG_SIZE;
  attr.mq_curmsgs = 0;

  mq = mq_open(MSG_Q, O_CREAT | O_RDWR, 0777, &attr);

  if (mq == -1) {
    perror("Error calling mq_open()");
    exit(EXIT_FAILURE);
  }

  printf("Simple cached server is now running\n");

  for (int i = 0; i < nthreads; i++) {
    status = pthread_create(&worker_threads[i], NULL, handle, NULL);
    if (status == -1) {
      perror("Error calling pthread_create()");
      exit(EXIT_FAILURE);
    }
  }

  while (1) {
    ssize_t bytes_read = 0;
    bytes_read = mq_receive(mq, buf, MAX_MSG_SIZE, NULL);
    while (bytes_read == -1) {
      perror("Bytes_read is -1, retrying");
      printf("Listening to requests...\n");
      bytes_read = mq_receive(mq, buf, MAX_MSG_SIZE, NULL);
      sleep(5);
    }
    buf[bytes_read] = '\0';
    request *req = (request *)malloc(sizeof(request));
    req->path = buf;
    steque_enqueue(&queue, req);
    int status = pthread_cond_signal(&c);
    printf("Signaled new request!\n");
    if (status != 0) {
      perror("Error calling signal");
    }
  }

  // Line never reached
  return -1;
}