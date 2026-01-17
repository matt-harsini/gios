#include <stdlib.h>
#include <ctype.h>
#include "gfclient-student.h"

#define PORTNO 32
#define MAX_LEN 4096
#define SCHEME_METHOD 12

// Modify this file to implement the interface specified in
// gfclient.h.

typedef struct gfcrequest_t
{
  int sockfd;
  char port[PORTNO];
  const char *server;
  const char *path;
  void (*headerfunc)(void *, size_t, void *);
  void (*writefunc)(void *, size_t, void *);
  void *headerarg;
  void *writearg;
  size_t bytes_received;
  size_t filelen;
  gfstatus_t status;
} gfcrequest_t;

int marker_not_present(char *buffer, int *end)
{
  int ctr = 0;
  int ptr = 0;
  char *header_marker = "\r\n\r\n";

  for (ptr = SCHEME_METHOD; ptr < MAX_LEN + SCHEME_METHOD; ptr++)
  {
    if ((int)buffer[ptr] == (int)header_marker[ctr] && ctr != 4)
    {
      ctr += 1;
    }
    else if (ctr == 4)
    {
      break;
    }
  }

  if (ctr != 4)
  {
    return 1;
  }
  else
  {
    *end = ptr;
  }

  return 0;
}

// optional function for cleaup processing.
void gfc_cleanup(gfcrequest_t **gfr)
{
  close((*gfr)->sockfd);
  free(*gfr);
  *gfr = NULL;
}

size_t gfc_get_filelen(gfcrequest_t **gfr)
{
  return (*gfr)->filelen;
}

gfstatus_t gfc_get_status(gfcrequest_t **gfr)
{
  return (*gfr)->status;
}

gfcrequest_t *gfc_create()
{
  gfcrequest_t *request = (gfcrequest_t *)malloc(sizeof(gfcrequest_t));
  if (request == NULL)
  {
    perror("Error allocating request struct");
    return NULL;
  }
  request->bytes_received = 0;
  request->filelen = 0;
  request->headerfunc = NULL;
  return request;
}

size_t gfc_get_bytesreceived(gfcrequest_t **gfr)
{
  return (*gfr)->bytes_received;
}

void gfc_global_init() {}

void gfc_global_cleanup() {}

int gfc_perform(gfcrequest_t **gfr)
{
  int status, sockfd;
  struct addrinfo hints, *servinfo, *p;
  char request_header[MAX_LEN + SCHEME_METHOD + 1];
  char received_header[MAX_LEN + SCHEME_METHOD + 1];

  memset(request_header, 0, sizeof request_header);
  memset(received_header, 0, sizeof received_header);
  memset(&hints, 0, sizeof hints);
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_flags = AI_PASSIVE;

  if ((status = getaddrinfo(NULL, (*gfr)->port, &hints, &servinfo)) != 0)
  {
    // fprintf(stderr, "getaddrinfo error: %s\n", gai_strerror(status));
    exit(1);
  }

  // from Beej's guide
  for (p = servinfo; p != NULL; p = p->ai_next)
  {
    if ((sockfd = socket(p->ai_family, p->ai_socktype, p->ai_protocol)) == -1)
    {
      perror("Error calling socket\n");
      close(sockfd);
      continue;
    }

    if (connect(sockfd, p->ai_addr, p->ai_addrlen) == -1)
    {
      close(sockfd);
      perror("Error calling connect\n");
      continue;
    }
    break;
  }

  (*gfr)->sockfd = sockfd;
  freeaddrinfo(servinfo);

  if (p == NULL)
  {
    // fprintf(stderr, "Client failed to connect\n");
    close(sockfd);
    exit(EXIT_FAILURE);
  }

  sprintf(request_header, "GETFILE GET %s\r\n\r\n", (*gfr)->path);

  int total = 0;
  int n = 0;
  while (total < strlen(request_header))
  {
    n = send(sockfd, request_header + total, strlen(request_header) - total, 0);
    if (n == -1)
    {
      perror("Error calling send");
      close(sockfd);
      return -1;
    }
    total += n;
  }

  int received_bytes = -1;
  total = 0;
  int end = 0;

  while (marker_not_present(received_header, &end) && total < MAX_LEN + SCHEME_METHOD)
  {
    received_bytes = recv(sockfd, received_header + total, 1, 0);
    if (received_bytes == -1)
    {
      perror("Error calling send");
      close(sockfd);
      return -1;
    }
    if (received_bytes == 0)
    {
      printf("Server prematurely closed connection\n");
      (*gfr)->status = GF_INVALID;
      close(sockfd);
      return -1;
    }
    total += received_bytes;
  }

  if (marker_not_present(received_header, &end))
  {
    printf("Client not able to parse end of header marker\n");
    close(sockfd);
    return -1;
  }

  printf("end: %d\n", end);
  received_header[end] = '\0';
  printf("Received header from server: %s", received_header);

  char *chunks;
  chunks = strtok(received_header, " ");
  // printf("Chunk one: %s\n", chunks);

  if (strcmp(chunks, "GETFILE") != 0)
  {
    // printf("Client received a malformed response from the server\n");
    (*gfr)->status = GF_INVALID;
    close(sockfd);
    return -1;
  }

  chunks = strtok(NULL, " ");
  // printf("Chunk two: %s\n", chunks);

  if (strcmp(chunks, "FILE_NOT_FOUND\r\n\r\n") == 0)
  {
    (*gfr)->status = GF_FILE_NOT_FOUND;
    // printf("Client received a FILE_NOT_FOUND response from the server\n");
    close(sockfd);
    return 0;
  }

  if (strcmp(chunks, "ERROR\r\n\r\n") == 0)
  {
    (*gfr)->status = GF_ERROR;
    // printf("Client received a ERROR response from the server\n");
    close(sockfd);
    return 0;
  }

  if (strcmp(chunks, "INVALID\r\n\r\n") == 0)
  {
    (*gfr)->status = GF_INVALID;
    // printf("Client received a INVALID response from the server\n");
    close(sockfd);
    return -1;
  }

  if (strcmp(chunks, "OK") == 0)
  {
    (*gfr)->status = GF_OK;
    // printf("Client received an OK response from the server\n");
  }

  chunks = strtok(NULL, " ");
  // printf("Chunk three: %s\n", chunks);
  long int len = strtol(chunks, NULL, 10);
  (*gfr)->filelen = len;

  if ((*gfr)->headerfunc != NULL)
  {
    (*gfr)->headerfunc(received_header, strlen(received_header), (*gfr)->headerarg);
  }

  total = 0;
  char file_body[2048];
  memset(file_body, 0, sizeof file_body);
  received_bytes = -1;

  while (total < len)
  {
    received_bytes = recv(sockfd, file_body, sizeof file_body, 0);
    if (received_bytes == -1)
    {
      perror("Error calling recv");
      close(sockfd);
      return -1;
    }
    if (received_bytes == 0)
    {
      printf("Server prematurely closed connection\n");
      close(sockfd);
      return -1;
    }
    total += received_bytes;
    (*gfr)->writefunc(file_body, received_bytes, (*gfr)->writearg);
  }

  printf("Received total: %d\n", total);

  (*gfr)->bytes_received = total;
  printf("In struct: %d\n", (*gfr)->bytes_received);
  close(sockfd);
  return 0;
}

void gfc_set_headerarg(gfcrequest_t **gfr, void *headerarg)
{
  (*gfr)->headerarg = headerarg;
}

void gfc_set_port(gfcrequest_t **gfr, unsigned short port)
{
  memset((*gfr)->port, 0, PORTNO);
  sprintf((*gfr)->port, "%d", port);
}

void gfc_set_headerfunc(gfcrequest_t **gfr, void (*headerfunc)(void *, size_t, void *))
{
  (*gfr)->headerfunc = headerfunc;
}

void gfc_set_server(gfcrequest_t **gfr, const char *server)
{
  (*gfr)->server = server;
}

void gfc_set_writearg(gfcrequest_t **gfr, void *writearg)
{
  (*gfr)->writearg = writearg;
}

void gfc_set_path(gfcrequest_t **gfr, const char *path)
{
  (*gfr)->path = path;
}

void gfc_set_writefunc(gfcrequest_t **gfr, void (*writefunc)(void *, size_t, void *))
{
  (*gfr)->writefunc = writefunc;
}

const char *gfc_strstatus(gfstatus_t status)
{
  const char *strstatus = "UNKNOWN";
  switch (status)
  {
  case GF_OK:
  {
    strstatus = "OK";
  }
  break;

  case GF_FILE_NOT_FOUND:
  {
    strstatus = "FILE_NOT_FOUND";
  }
  break;

  case GF_INVALID:
  {
    strstatus = "INVALID";
  }
  break;

  case GF_ERROR:
  {
    strstatus = "ERROR";
  }
  break;
  }
  return strstatus;
}
