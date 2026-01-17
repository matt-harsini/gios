// In case you want to implement the shared memory IPC as a library
// This is optional but may help with code reuse
//
#include "shm_channel.h"

void handle_error(char *message, const char *file, int line) {
  fprintf(stderr, "Runtime error occured at %s:%d\n", file, line);
  perror(message);
}
