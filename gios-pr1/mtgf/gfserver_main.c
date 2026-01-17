#include "gfserver-student.h"
#include "gfserver.h"
#include "steque.h"

#define USAGE                                                                  \
  "usage:\n"                                                                   \
  "  gfserver_main [options]\n"                                                \
  "options:\n"                                                                 \
  "  -m [content_file]   Content file mapping keys to content files "          \
  "(Default: content.txt\n"                                                    \
  "  -p [listen_port]    Listen port (Default: 17394)\n"                       \
  "  -h                  Show this help message.\n"                            \
  "  -t [nthreads]       Number of threads (Default: 16)\n"                    \
  "  -d [delay]          Delay in content_get, default 0, range 0-5000000 "    \
  "(microseconds)\n "

/* OPTIONS DESCRIPTOR ====================================================== */
static struct option gLongOptions[] = {
    {"delay", required_argument, NULL, 'd'},
    {"port", required_argument, NULL, 'p'},
    {"nthreads", required_argument, NULL, 't'},
    {"content", required_argument, NULL, 'm'},
    {"help", no_argument, NULL, 'h'},
    {NULL, 0, NULL, 0}};

extern unsigned long int content_delay;
pthread_mutex_t m = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t c = PTHREAD_COND_INITIALIZER;
steque_t queue;

extern gfh_error_t gfs_handler(gfcontext_t **ctx, const char *path, void *arg);

static void _sig_handler(int signo) {
  if ((SIGINT == signo) || (SIGTERM == signo)) {
    exit(signo);
  }
}

void *poll(void *arg) {
  while (1) {
    char buffer[2048];
    ssize_t bytes_read = 0;
    struct stat st;
    request *req;

    pthread_mutex_lock(&m);
    while (steque_isempty(&queue)) {
      pthread_cond_wait(&c, &m);
    }
    if (!steque_isempty(&queue)) {
      req = (request *)steque_pop(&queue);
    }
    pthread_mutex_unlock(&m);

    int fd = content_get((req)->path);
    if (fd == -1) {
      printf("File not found\n");
      gfs_sendheader(&((req)->ctx), GF_FILE_NOT_FOUND, 0);
      return NULL;
    } else {
      fstat(fd, &st);
      gfs_sendheader(&((req)->ctx), GF_OK, st.st_size);
    }

    int offset = 0;
    int total_sent = 0;
    ssize_t bytes_sent = 0;
    while ((bytes_read = pread(fd, buffer, sizeof(buffer), offset)) != 0) {
      if (bytes_read == -1) {
        perror("Unable to read from file");
        exit(EXIT_FAILURE);
      }
      offset += bytes_read;
      printf("Bytes read: %zu\n", bytes_read);
      while (total_sent < bytes_read) {
        bytes_sent = gfs_send(&((req)->ctx), buffer + total_sent,
                              bytes_read - total_sent);
        printf("Bytes sent: %zu\n", bytes_sent);
        if (bytes_sent == -1) {
          printf("Something went wrong");
          exit(EXIT_FAILURE);
        }
        total_sent += bytes_sent;
      }
      total_sent = 0;
    }
    if (req != NULL) {
      free(req);
    }
  }
}

/* Main ========================================================= */
int main(int argc, char **argv) {
  char *content_map = "content.txt";
  int option_char = 0;
  gfserver_t *gfs = NULL;
  int nthreads = 14;
  unsigned short port = 17394;

  setbuf(stdout, NULL);

  if (SIG_ERR == signal(SIGINT, _sig_handler)) {
    fprintf(stderr, "Can't catch SIGINT...exiting.\n");
    exit(EXIT_FAILURE);
  }

  if (SIG_ERR == signal(SIGTERM, _sig_handler)) {
    fprintf(stderr, "Can't catch SIGTERM...exiting.\n");
    exit(EXIT_FAILURE);
  }

  // Parse and set command line arguments
  while ((option_char = getopt_long(argc, argv, "p:d:rhm:t:", gLongOptions,
                                    NULL)) != -1) {
    switch (option_char) {
    case 'h': /* help */
      fprintf(stdout, "%s", USAGE);
      exit(0);
      break;
    case 'd': /* delay */
      content_delay = (unsigned long int)atoi(optarg);
      break;
    case 'p': /* listen-port */
      port = atoi(optarg);
      break;
    case 'm': /* file-path */
      content_map = optarg;
      break;
    case 't': /* nthreads */
      nthreads = atoi(optarg);
      break;
    default:
      fprintf(stderr, "%s", USAGE);
      exit(1);
    }
  }

  /* not useful, but it ensures the initial code builds without warnings */
  if (nthreads < 1) {
    nthreads = 1;
  }

  if (content_delay > 5000000) {
    fprintf(stderr, "Content delay must be less than 5000000 (microseconds)\n");
    exit(__LINE__);
  }

  content_init(content_map);

  /* Initialize thread management */
  int status = 0;
  pthread_t worker_threads[nthreads];
  steque_init(&queue);
  status = pthread_mutex_init(&m, NULL);
  if (status == -1) {
    perror("Error initializing mutex");
    exit(EXIT_FAILURE);
  }

  for (int i = 0; i < nthreads; i++) {
    status = pthread_create(&worker_threads[i], NULL, poll, NULL);
    if (status == -1) {
      perror("Error initializing worker threads");
    }
  }

  /*Initializing server*/
  gfs = gfserver_create();

  // Setting options
  gfserver_set_port(&gfs, port);
  gfserver_set_maxpending(&gfs, 24);
  gfserver_set_handler(&gfs, gfs_handler);
  gfserver_set_handlerarg(&gfs, NULL); // doesn't have to be NULL!

  /*Loops forever*/
  gfserver_serve(&gfs);
}
