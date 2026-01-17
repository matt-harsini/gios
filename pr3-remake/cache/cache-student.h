/*
 *  To be used by students
 */
#ifndef __CACHE_STUDENT_H__842

#define __CACHE_STUDENT_H__842

#include "shm_channel.h"
#include "steque.h"
#include <bits/pthreadtypes.h>
#include <fcntl.h>
#include <mqueue.h>
#include <pthread.h>
#include <semaphore.h>
#include <sys/mman.h>

#define DATA_CHAN "/data_chan"
#define COMMAND_CHAN "/command_chan"
#define MAX_REQ_LEN 6100
#define MAX_SEM_LEN 64 
#define MAX_NAME_SZ 64

struct segment {
  struct info *info;
};

struct worker_arg {
  steque_t *segment_queue;
  mqd_t mq;
  pthread_mutex_t m;
  pthread_cond_t c;
};

struct info {
  char path[MAX_REQ_LEN];
  char info_name[MAX_NAME_SZ];
  sem_t rsem;
  sem_t wsem;
  int file_sz;
  int bytes_read;
  int segsize;
  char buf[];
};

#endif // __CACHE_STUDENT_H__842