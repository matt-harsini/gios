#include "cache-student.h"
#include "shm_channel.h"
#include "simplecache.h"
#include "steque.h"
#include <bits/pthreadtypes.h>
#include <curl/curl.h>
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
#include <sys/mman.h>
#include <sys/signal.h>
#include <sys/stat.h>
#include <sys/types.h>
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
mqd_t mq;

steque_t request_queue;
struct request {
  char path[MAX_MSG_SIZE];
};

static void _sig_handler(int signo) {
  if (signo == SIGTERM || signo == SIGINT) {
    // This is where your IPC clean up should occur
    mq_unlink(COMMAND_CHAN);
    exit(signo);
  }
}

void *handle(void *arg) {
  char message[MAX_MSG_SIZE];
  while (1) {
    mq_receive(mq, message, MAX_MSG_SIZE, NULL);

    int info_fd = shm_open(message, O_RDWR, 0777);

    if (info_fd == -1) {
      handle_error("Error calling shm_open()", __FILE__, __LINE__);
    }

    struct stat info_st;
    fstat(info_fd, &info_st);

    struct info *info = (struct info *)mmap(
        NULL, info_st.st_size, PROT_READ | PROT_WRITE, MAP_SHARED, info_fd, 0);

    if (info == MAP_FAILED) {
      handle_error("Error calling mmap()", __FILE__, __LINE__);
    }

    int file_found = simplecache_get(info->path);

    if (file_found == -1) {
      info->file_sz = 0;
      if (sem_post(&info->rsem) == -1) {
        handle_error("Error calling sem_post()", __FILE__, __LINE__);
      }
      continue;
    }

    struct stat st;

    if (fstat(file_found, &st) == -1) {
      handle_error("Error calling fstat()", __FILE__, __LINE__);
    }

    info->file_sz = st.st_size;

    if (sem_post(&info->rsem) == -1) {
      handle_error("Error calling sem_post()", __FILE__, __LINE__);
    }

    ssize_t bytes_read = 0;
    int offset = 0;

    char file_contents[info_st.st_size - sizeof(struct info)];

    while ((bytes_read = pread(file_found, file_contents, sizeof(file_contents),
                               offset)) > 0) {
      sem_wait(&info->wsem);
      if (bytes_read == -1) {
        perror("Error calling pread().");
      }

      memcpy(info->buf, file_contents, bytes_read);
      offset += bytes_read;
      info->bytes_read = bytes_read;

      sem_post(&info->rsem);
    }
    sem_wait(&info->wsem);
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
  steque_init(&request_queue);

  pthread_t worker_threads[nthreads];

  struct mq_attr attr;

  attr.mq_flags = 0;
  attr.mq_maxmsg = MAX_MSG;
  attr.mq_msgsize = MAX_MSG_SIZE;
  attr.mq_curmsgs = 0;

  mq = mq_open(COMMAND_CHAN, O_CREAT | O_RDWR, 0777, &attr);

  if (mq == -1) {
    handle_error("Error calling mq_open()", __FILE__, __LINE__);
  }

  for (int i = 0; i < nthreads; i++) {
    int status = pthread_create(&worker_threads[i], NULL, handle, NULL);

    if (status == -1) {
      handle_error("Error calling pthread_create()", __FILE__, __LINE__);
    }
  }

  for (int i = 0; i < nthreads; i++) {
    pthread_join(worker_threads[i], NULL);
  }

  // Line never reached
  return -1;
}
