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
#include <unistd.h>

#include "cache-student.h"
#include "gfserver.h"
#include "shm_channel.h"
#include "steque.h"

// Note that the -n and -z parameters are NOT used for Part 1
#define SLEEP_WAIT 1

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

// global vars
steque_t segment_queue;

// gfs
static gfserver_t gfs;
// handles cache
extern ssize_t handle_with_cache(gfcontext_t *ctx, char *path, void *arg);

static void _sig_handler(int signo) {
  if (signo == SIGTERM || signo == SIGINT) {
    // cleanup could go here
    while (!steque_isempty(&segment_queue)) {
      struct segment *seg = (struct segment *)steque_pop(&segment_queue);
      free(seg);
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
  size_t segsize = 5712;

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

  /* Initialize shared memory set-up here

  // Initialize server structure here
  */
  printf("Webproxy is now running on port %d\n", port);

  steque_init(&segment_queue);
  mqd_t mq = mq_open(COMMAND_CHAN, O_RDWR);

  sem_unlink("/segment_sem");
  sem_t *segment_sem = sem_open("/segment_sem", O_CREAT, 0777, 1);

  if (segment_sem == SEM_FAILED) {
    perror("sem_open");
  }

  while (mq == -1) {
    mq = mq_open(COMMAND_CHAN, O_RDWR);
    printf("Cannot connect to message queue, retrying...\n");
    sleep(SLEEP_WAIT);
  }

  for (int i = 0; i < nsegments; i++) {
    char info_name[MAX_NAME_SZ] = {0};

    struct segment *segment = malloc(sizeof(struct segment));

    if (segment == NULL) {
      handle_error("Unable to allocate memory", __FILE__, __LINE__);
    }

    sprintf(info_name, "%s-%d-%d", DATA_CHAN, getpid(), i);

    shm_unlink(info_name);

    int fd = shm_open(info_name, O_CREAT | O_RDWR, 0777);

    if (fd == -1) {
      handle_error("Unable to create shared memory object", __FILE__, __LINE__);
    }

    if (ftruncate(fd, sizeof(struct info) + segsize) == -1) {
      handle_error("Error setting size of shared memory object", __FILE__,
                   __LINE__);
    }

    segment->info = mmap(NULL, sizeof(struct info) + segsize,
                         PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);

    if (segment->info == MAP_FAILED) {
      handle_error("Error calling mmap() for buffer", __FILE__, __LINE__);
    }

    segment->info->file_sz = 0;
    segment->info->bytes_read = 0;

    segment->info->segsize = segsize;

    sem_init(&segment->info->rsem, 1, 0);
    sem_init(&segment->info->wsem, 1, 1);

    sprintf(segment->info->info_name, "%s", info_name);

    steque_enqueue(&segment_queue, segment);
  }

  struct worker_arg *worker_arg =
      (struct worker_arg *)malloc(sizeof(struct worker_arg));

  worker_arg->mq = mq;
  worker_arg->segment_queue = &segment_queue;

  int status = pthread_mutex_init(&worker_arg->m, NULL);

  if (status == -1) {
    handle_error("Error calling pthread_mutex_init()", __FILE__, __LINE__);
  }

  status = pthread_cond_init(&worker_arg->c, NULL);

  if (status == -1) {
    handle_error("Error calling pthread_cond_init()", __FILE__, __LINE__);
  }

  gfserver_init(&gfs, nworkerthreads);

  // Set server options here
  gfserver_setopt(&gfs, GFS_PORT, port);
  gfserver_setopt(&gfs, GFS_WORKER_FUNC, handle_with_cache);
  gfserver_setopt(&gfs, GFS_MAXNPENDING, 187);

  // Set up arguments for worker here
  for (int i = 0; i < nworkerthreads; i++) {
    gfserver_setopt(&gfs, GFS_WORKER_ARG, i, worker_arg);
  }

  // Invokethe framework - this is an infinite loop and will not return
  gfserver_serve(&gfs);

  // line never reached
  return -1;
}