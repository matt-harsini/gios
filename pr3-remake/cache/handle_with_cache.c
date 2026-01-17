#include "cache-student.h"
#include "gfserver.h"
#include "steque.h"
#include <pthread.h>
#include <semaphore.h>
#include <stdio.h>
#include <string.h>
#include <sys/types.h>

#define BUFSIZE (834)

/*
 __.__
Replace with your implementation
 __.__
*/

ssize_t handle_with_cache(gfcontext_t *ctx, const char *path, void *arg) {
  struct worker_arg *worker_arg = (struct worker_arg *)arg;
  struct segment *seg;

  int status;

  // pthread_mutex_lock(&worker_arg->m);

  // while (steque_isempty(worker_arg->segment_queue)) {
  //   pthread_cond_wait(&worker_arg->c, &worker_arg->m);
  // }

  // if (!steque_isempty(worker_arg->segment_queue)) {
  //   seg = steque_pop(worker_arg->segment_queue);
  // }

  // pthread_mutex_unlock(&worker_arg->m);

  sem_t *segment_sem = sem_open("/segment_sem", 0);

  sem_wait(segment_sem);

  while (steque_isempty(worker_arg->segment_queue) == 1) {
    sem_post(segment_sem);
    sleep(1);
    sem_wait(segment_sem);
  }

  seg = steque_pop(worker_arg->segment_queue);
  sprintf(seg->info->path, path, strlen(path) + 1);

  sem_post(segment_sem);

  // trigger simplecache to run when sending message via msg queue
  status = mq_send(worker_arg->mq, seg->info->info_name,
                   strlen(seg->info->info_name) + 1, 0);

  if (status == -1) {
    handle_error("Unable to send message with mq_send()", __FILE__, __LINE__);
  }

  memset(seg->info->buf, 0, seg->info->segsize);
  sem_wait(&seg->info->rsem);

  if (seg->info->file_sz == 0) {
    steque_enqueue(worker_arg->segment_queue, seg);
    return gfs_sendheader(ctx, GF_FILE_NOT_FOUND, 0);
  }

  gfs_sendheader(ctx, GF_OK, seg->info->file_sz);

  size_t bytes_transferred = 0;

  while (bytes_transferred < seg->info->file_sz) {
    sem_wait(&seg->info->rsem);

    ssize_t sent = gfs_send(ctx, seg->info->buf, seg->info->bytes_read);

    if (sent != seg->info->bytes_read) {
      fprintf(stderr, "Send error: %zd != %d\n", sent, seg->info->bytes_read);
      break;
    }

    bytes_transferred += seg->info->bytes_read;
    memset(seg->info->buf, 0, seg->info->segsize);

    sem_post(&seg->info->wsem);
  }
  sem_post(&seg->info->wsem);

  steque_enqueue(worker_arg->segment_queue, seg);

  return bytes_transferred;
}