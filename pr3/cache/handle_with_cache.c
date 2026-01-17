#include "cache-student.h"
#include "gfserver.h"
#include "steque.h"
#include <bits/pthreadtypes.h>
#include <mqueue.h>
#include <pthread.h>

#define BUFSIZE (834)
#define SEND_BUF 2048
#define RECV_BUF 2048

ssize_t handle_with_cache(gfcontext_t *ctx, const char *path, void *arg) {
  ssize_t write_len;
  char send_buffer[SEND_BUF];
  int status = 0;
  struct segments *seg;
  struct handle_arg *handle_arg = (struct handle_arg *)arg;

  pthread_mutex_lock(&handle_arg->m);
  while (steque_isempty(&handle_arg->queue)) {
    pthread_cond_wait(&handle_arg->c, &handle_arg->m);
  }
  seg = (struct segments *)steque_pop(&handle_arg->queue);
  pthread_mutex_unlock(&handle_arg->m);

  if (!seg) {
    return gfs_sendheader(ctx, GF_ERROR, 0);
  }

  sprintf(send_buffer, "%s %s", seg->name, path);

  status = mq_send(handle_arg->mq, send_buffer, sizeof(send_buffer) + 1, 0);

  if (status == -1) {
    perror("Error calling mq_send in handle_with_cache.c");
    exit(EXIT_FAILURE);
  }

  int file_sz;

  if (sem_wait(&seg->addr->rsize) == -1) {
    perror("Error calling sem_wait() in handle_with_cache.c.");
    exit(EXIT_FAILURE);
  }


  file_sz = seg->addr->file_sz;
  printf("File_sz: %d\n", file_sz);


  if (sem_post(&seg->addr->wsize) == -1) {
    perror("Error calling sem_wait() in handle_with_cache.c.");
    exit(EXIT_FAILURE);
  }

  if (file_sz == 0) {
    printf("GF_NOT_FOUND\n");
    steque_enqueue(&handle_arg->queue, seg);
    pthread_cond_broadcast(&handle_arg->c);
    return gfs_sendheader(ctx, GF_FILE_NOT_FOUND, 0);
  } else {
    printf("GF_OK\n");
    gfs_sendheader(ctx, GF_OK, seg->addr->file_sz);
  }

  int bytes_transferred = 0;

  while (bytes_transferred < seg->addr->file_sz) {
    if (sem_wait(&seg->addr->rsem) == -1) {
      perror("Error calling sem_wait() in handle_with_cache.c.");
      exit(EXIT_FAILURE);
    }

    write_len = gfs_send(ctx, seg->addr->buf, seg->addr->read_len);
    if (seg->addr->read_len < 0) {
      fprintf(stderr,
              "Read_len is less than 0 in handle_with_cache.c. Read_len: %d",
              seg->addr->read_len);
      exit(EXIT_FAILURE);
    }

    if (write_len != seg->addr->read_len) {
      fprintf(stderr,
              "Write_len is not equal to read_len in handle_with_cache.c. "
              "Write_len: %zu, read_len: %d\n",
              write_len, seg->addr->read_len);
      exit(EXIT_FAILURE);
    }

    bytes_transferred += write_len;
    printf("Bytes_transferred: %d\n", bytes_transferred);

    if (sem_post(&seg->addr->wsem) == -1) {
      perror("Error calling sem_wait() in handle_with_cache.c.");
      exit(EXIT_FAILURE);
    }
  }

  if (sem_post(&seg->addr->wsem) == -1) {
    perror("Error calling sem_wait() in handle_with_cache.c.");
    exit(EXIT_FAILURE);
  }

  pthread_mutex_lock(&handle_arg->m);
  steque_enqueue(&handle_arg->queue, seg);
  pthread_mutex_unlock(&handle_arg->m);
  pthread_cond_broadcast(&handle_arg->c);

  return bytes_transferred;
}
