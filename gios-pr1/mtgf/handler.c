#include "content.h"
#include "gfserver-student.h"
#include "gfserver.h"
#include "workload.h"
#include <string.h>

//
//  The purpose of this function is to handle a get request
//
//  The ctx is a pointer to the "context" operation and it contains connection
//  state The path is the path being retrieved The arg allows the registration
//  of context that is passed into this routine. Note: you don't need to use
//  arg. The test code uses it in some cases, but
//        not in others.
//

gfh_error_t gfs_handler(gfcontext_t **ctx, const char *path, void *arg) {
  // not yet implemented.
  extern steque_t queue;
  extern pthread_cond_t c;
  if (*ctx == NULL || ctx == NULL) {
    printf("Inside gfh_failire in gfs_handler");
    return gfh_failure;
  }
  request *req = (request *)malloc(sizeof(request));
  *req = (struct request){.ctx = *ctx, .path = path};
  steque_enqueue(&queue, req);
  pthread_cond_signal(&c);
  *ctx = NULL;
  return gfh_success;
}