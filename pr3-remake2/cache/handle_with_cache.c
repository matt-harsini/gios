#include "cache-student.h"
#include "gfserver.h"
#include "steque.h"
#include <mqueue.h>
#include <semaphore.h>
#include <string.h>
#include <sys/mman.h>

#define BUFSIZE (834)

/*
 __.__
Replace with your implementation
 __.__
*/

ssize_t handle_with_cache(gfcontext_t *ctx, const char *path, void *arg) {
  sem_t *segment_sem = sem_open("/segment_sem", 0);
  CHECK(segment_sem != SEM_FAILED, "sem_open");
  //   fprintf(stderr, "Debug: Successfully opened segment_sem.\n");

  steque_t *segment_queue = (steque_t *)arg;

  CHECK(sem_wait(segment_sem) != -1, "sem_wait");
  //   fprintf(stderr, "Debug: Successfully waited on segment_sem.\n");

  while (steque_isempty(segment_queue) == 1) {
    CHECK(sem_post(segment_sem) != -1, "sem_post");
    // fprintf(stderr, "Debug: segment_queue is empty, waiting.\n");
    sleep(1);
    CHECK(sem_wait(segment_sem) != -1, "sem_wait");
  }

  struct shared_buf *buf = steque_pop(segment_queue);
  CHECK(buf != NULL, "steque_pop");
  //   fprintf(stderr, "Debug: Successfully popped from segment_queue.\n");

  CHECK(sem_post(segment_sem) != -1, "sem_post");
  //   fprintf(stderr, "Debug: Successfully posted to segment_sem.\n");

  mqd_t mq = mq_open("/command_channel", O_RDWR | O_CREAT, 0777, NULL);
  CHECK(mq != -1, "mq_open");
  //   fprintf(stderr, "Debug: Successfully opened message queue.\n");

  sprintf(buf->path, "%s", path);

  int status = mq_send(mq, buf->name, strlen(buf->name), 0);
  CHECK(status != -1, "mq_send");
  //   fprintf(stderr, "Debug: Successfully sent message via mq_send.\n");

  CHECK(sem_wait(&buf->rsem) != -1, "sem_wait");
  //   fprintf(stderr, "Debug: Successfully waited on buf->rsem.\n");

  if (buf->file_sz == 0) {
    steque_push(segment_queue, buf);
    return gfs_sendheader(ctx, GF_FILE_NOT_FOUND, 0);
  }

  gfs_sendheader(ctx, GF_OK, 0);

  size_t bytes_transferred = 0;
  char buffer[1024] = {0};
  while (bytes_transferred < buf->file_sz) {
    CHECK(sem_wait(&buf->rsem) != -1, "sem_wait");
    // fprintf(stderr, "Debug: Successfully waited on buf->rsem in loop.\n");

    memcpy(buffer, buf->buf, buf->bytes_read);
    ssize_t sent = gfs_send(ctx, buffer, buf->bytes_read);
    printf("Sent: %lu\n", sent);

    if (sent != buf->bytes_read) {
      //   fprintf(stderr, "Send error: %zd != %d\n", sent, buf->bytes_read);
      break;
    }

    bytes_transferred += buf->bytes_read;

    memset(buffer, 0, sizeof(buffer));

    CHECK(sem_post(&buf->wsem) != -1, "sem_post");
    // fprintf(stderr, "Debug: Successfully posted to buf->wsem in loop.\n");
  }
  CHECK(sem_post(&buf->wsem) != -1, "sem_post");
  //   fprintf(stderr, "Debug: Successfully posted to buf->wsem after loop.\n");

  steque_push(segment_queue, buf);
  //   fprintf(stderr, "Debug: Successfully enqueued buf to segment_queue.\n");

  return bytes_transferred;
}
