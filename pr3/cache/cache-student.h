/*
 *  To be used by students
 */
#ifndef __CACHE_STUDENT_H__842

#define __CACHE_STUDENT_H__842
#define BUF_SIZE 2048 
#define MAX_MSG_SIZE 8192
#define MAX_MSG 10
#define SHARED_MEM "/shared_memory"
#define MSG_Q "/commandchan"

#include "steque.h"
#include <fcntl.h> /* For O_* constants */
#include <mqueue.h>
#include <semaphore.h>
#include <sys/mman.h>
#include <sys/stat.h> /* For mode constants */
#include <pthread.h>

struct handle_arg {
  mqd_t mq;
  char *server;
  steque_t queue;
  pthread_mutex_t m;
  pthread_cond_t c;
};

// probs dont need buf in struct, declare buf elsewhere to read in file contents
// with segsize in webproxy.c
struct shared_buffer {
  int file_sz;
  int read_len;
  int segsize;
  sem_t rsem;
  sem_t wsem;
  sem_t rsize;
  sem_t wsize;
  void* buf;
};

struct segments {
  int nsegments;
  struct shared_buffer *addr;
  char name[128];
};

#endif // __CACHE_STUDENT_H__842