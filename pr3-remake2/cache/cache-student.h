#ifndef __CACHE_STUDENT_H__842
#define __CACHE_STUDENT_H__842

#include "steque.h"
#include <semaphore.h>

#define CHECK(condition, message)                                              \
  do {                                                                         \
    if (!(condition)) {                                                        \
      printf("%s:%d\n", __FILE__, __LINE__);                                   \
      perror(message);                                                         \
    }                                                                          \
  } while (0)

struct shared_buf {
  char buf[1024];
  char name[64];
  char path[6100];
  sem_t wsem;
  sem_t rsem;
  int file_sz;
  int bytes_read;
  int segsize;
};

#endif