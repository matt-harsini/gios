#include "cache-student.h"
#include "gfserver.h"
#include "shm_channel.h"
#include "simplecache.h"
#include <curl/curl.h>
#include <errno.h>
#include <fcntl.h>
#include <getopt.h>
#include <limits.h>
#include <mqueue.h>
#include <printf.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/signal.h>
#include <unistd.h>

// CACHE_FAILURE
#if !defined(CACHE_FAILURE)
#define CACHE_FAILURE (-1)
#endif

#define MAX_CACHE_REQUEST_LEN 6100
#define MAX_SIMPLE_CACHE_QUEUE_SIZE 780

#define MAX_MSG 10
#define MAX_MSG_SIZE 8192

#define SLEEP_WAIT 5

unsigned long int cache_delay;

static void _sig_handler(int signo) {
  if (signo == SIGTERM || signo == SIGINT) {
    // This is where your IPC clean up should occur
    exit(signo);
  }
}

mqd_t mq;

#define USAGE                                                                  \
  "usage:\n"                                                                   \
  "  simplecached [options]\n"                                                 \
  "options:\n"                                                                 \
  "  -c [cachedir]       Path to static files (Default: ./)\n"                 \
  "  -t [thread_count]   Thread count for work queue (Default is 10, Range "   \
  "is 1-175)\n"                                                                \
  "  -d [delay]          Delay in simplecache_get (Default is 0, Range is "    \
  "0-2500000 (microseconds)\n "                                                \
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
  char message[MAX_MSG_SIZE];
  while (1) {
    mq_receive(mq, message, MAX_MSG_SIZE, NULL);
    printf("message received: %s\n", message);

    int fd = shm_open(message, O_RDWR, 0777);

    CHECK(fd != -1, "shm_open");

    struct shared_buf *buf =
        (struct shared_buf *)mmap(NULL, sizeof(struct shared_buf),
                                  PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);

    CHECK(buf != MAP_FAILED, "mmap");

    printf("buf->path: %s\n", buf->path);
    int file_found = simplecache_get(buf->path);

    if (file_found == -1) {
      buf->file_sz = 0;
      CHECK(sem_post(&buf->rsem) != -1, "sem_post");
      continue;
    }

    struct stat st;

    CHECK(fstat(file_found, &st) != -1, "fstat");

    buf->file_sz = st.st_size;

    CHECK(sem_post(&buf->rsem) != -1, "sem_post");

    ssize_t bytes_read = 0;
    int offset = 0;
    char file_contents[1024] = {0};

    while ((bytes_read = pread(file_found, file_contents, sizeof(file_contents),
                               offset)) > 0) {
      sem_wait(&buf->wsem);

      CHECK(bytes_read != -1, "pread");

      memcpy(buf->buf, file_contents, bytes_read);
      offset += bytes_read;
      buf->bytes_read = bytes_read;
	  printf("bytes_read: %lu\n", bytes_read);

      memset(file_contents, 0, sizeof(file_contents));
      sem_post(&buf->rsem);
    }
    sem_wait(&buf->wsem);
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
    fprintf(stderr, "Cache delay must be less than 2500000 (us)\n");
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
  printf("Simple cached server is now running\n");

  pthread_t worker_threads[nthreads];

  struct mq_attr attr;

  attr.mq_flags = 0;
  attr.mq_maxmsg = MAX_MSG;
  attr.mq_msgsize = MAX_MSG_SIZE;
  attr.mq_curmsgs = 0;

  mq = mq_open("/command_channel", O_CREAT | O_RDWR, 0777, &attr);

  CHECK(mq != -1, "mq_open");

  for (int i = 0; i < nthreads; i++) {
    int status = pthread_create(&worker_threads[i], NULL, handle, NULL);

    CHECK(status != -1, "pthread_create");
  }

  for (int i = 0; i < nthreads; i++) {
    pthread_join(worker_threads[i], NULL);
  }

  // Line never reached
  return -1;
}
