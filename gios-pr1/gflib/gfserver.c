#include "gfserver-student.h"
#define BUFSIZE 2048
#define BACKLOG 10
#define MAX_REQ 4096
#define SCHEME_METHOD 12
#define RESPONSE_HEADER 256
#define PORTNO 32

// Modify this file to implement the interface specified in
// gfserver.h.

typedef struct gfserver_t
{
    char *port;
    void *arg;
    int max_npending;
    gfh_error_t (*handler)(gfcontext_t **, const char *, void *);
} gfserver_t;

typedef struct gfcontext_t
{
    int connfd;
    char request_header[MAX_REQ + SCHEME_METHOD];
    char path[MAX_REQ + 1];
    int valid;
    int file;
    int status;
} gf_context_t;

int marker_not_present(gfcontext_t **ctx)
{
    int start = 0;
    char *header_marker = "\r\n\r\n";
    int ptr = 0;

    for (ptr = SCHEME_METHOD; ptr < MAX_REQ + SCHEME_METHOD; ptr++)
    {
        if ((int)(*ctx)->request_header[ptr] == (int)*header_marker)
        {
            start = ptr;
            printf("marker_not_present: Start of header marker found!\n");
            break;
        }
    }

    if (start == 0)
    {
        return 1;
    }
    return 0;
}

void verify_header(gfcontext_t **ctx)
{
    char *scheme_method = "GETFILE GET ";
    char *header_marker = "\r\n\r\n";

    for (int i = 0; i < SCHEME_METHOD; i++)
    {
        if (scheme_method[i] != (*ctx)->request_header[i])
        {
            (*ctx)->status = GF_INVALID;
            memset((*ctx)->request_header, 0, sizeof((*ctx)->request_header));
            return;
        }
    }

    int ctr = 0;
    int start = 0;
    printf("Scheme and method success: %s\n", (*ctx)->request_header);

    for (int i = SCHEME_METHOD; i < MAX_REQ; i++)
    {
        if ((int)(*ctx)->request_header[i] == (int)*header_marker)
        {
            start = i;
            printf("verify_header: Start of header marker found!\n");
            break;
        }
        else
        {
            (*ctx)->path[ctr] = (*ctx)->request_header[i];
            ctr++;
        }
    }

    (*ctx)->path[start] = '\0';

    if ((*ctx)->path[0] != '/')
    {
        printf("Malformed header, request path must start with /");
        (*ctx)->status = GF_INVALID;
        memset((*ctx)->request_header, 0, sizeof((*ctx)->request_header));
        return;
    }

    printf("Path: %s\n", (*ctx)->path);
    ctr = 1;

    for (int i = start + 1; i < start + 4 && i < MAX_REQ; i++)
    {
        if ((int)header_marker[ctr] != (int)(*ctx)->request_header[i])
        {
            printf("HEADER MARKER INVALID\n");
            printf("Correct header marker: %c\n", header_marker[ctr]);
            printf("Client header marker: %c\n", (*ctx)->request_header[i]);
            (*ctx)->status = GF_INVALID;
            memset((*ctx)->request_header, 0, sizeof((*ctx)->request_header));
            return;
        }
        ctr++;
    }

    char next_char = (int)(*ctx)->request_header[start + 5];

    if (next_char != 0 && next_char <= 127)
    {
        printf("Malformed header, character present after header marker.\n");
        (*ctx)->status = GF_INVALID;
        memset((*ctx)->request_header, 0, sizeof((*ctx)->request_header));
        return;
    }

    printf("Header marker success: %s\n", (*ctx)->path);
}

void gfs_abort(gfcontext_t **ctx)
{
    close((*ctx)->connfd);
    free(*ctx);
}

ssize_t gfs_send(gfcontext_t **ctx, const void *data, size_t len)
{
    char buffer[len + 2];
    memset(buffer, 0, sizeof buffer);
    memcpy(&buffer, data, len);
    buffer[len + 1] = '\0';

    int total = 0;
    int n = 0;

    while (total < len)
    {
        n = send((*ctx)->connfd, buffer + total, len - total, 0);
        if (n == -1)
        {
            perror("Error calling send\n");
            return -1;
        }
        total += n;
    }
    return total;
}

ssize_t gfs_sendheader(gfcontext_t **ctx, gfstatus_t status, size_t file_len)
{
    printf("gfs_sendheader called! File_len: %zu\n", file_len);
    char response_header[RESPONSE_HEADER];
    memset(&response_header, 0, sizeof response_header);

    if (status == GF_ERROR)
    {
        sprintf(response_header, "GETFILE ERROR\r\n\r\n");
    }
    else if (status == GF_INVALID)
    {
        sprintf(response_header, "GETFILE INVALID\r\n\r\n");
    }
    else if (status == GF_FILE_NOT_FOUND)
    {
        sprintf(response_header, "GETFILE FILE_NOT_FOUND\r\n\r\n");
    }
    else
    {
        sprintf(response_header, "GETFILE OK %zu\r\n\r\n", file_len);
    }

    int total = 0;
    int n = 0;
    while (total < strlen(response_header))
    {
        n = send((*ctx)->connfd, response_header + total, strlen(response_header) - total, 0);
        if (n == -1)
        {
            perror("Error calling send");
            return -1;
            break;
        }
        total += n;
    }

    printf("Sent to response header to client: %s\n", response_header);
    // fprintf(stdout, "handler called: gfs_sendheader(%d, %lu)\n", status, file_len);
    return 1;
}

gfserver_t *gfserver_create()
{
    gfserver_t *handle = (gfserver_t *)malloc(sizeof(gfserver_t));
    return handle;
}

void gfserver_set_port(gfserver_t **gfs, unsigned short port)
{
    char portno[PORTNO];
    sprintf(portno, "%d", port);
    (*gfs)->port = portno;
}

void gfserver_set_maxpending(gfserver_t **gfs, int max_npending)
{
    (*gfs)->max_npending = max_npending;
}

void gfserver_set_handlerarg(gfserver_t **gfs, void *arg)
{
    (*gfs)->arg = arg;
}

void gfserver_set_handler(gfserver_t **gfs, gfh_error_t (*handler)(gfcontext_t **, const char *, void *))
{
    (*gfs)->handler = handler;
}

void gfserver_serve(gfserver_t **gfs)
{
    int yes = 1;
    int status, sockfd, connfd, received_bytes;
    struct addrinfo hints, *servinfo, *p;
    struct sockaddr_storage their_addr;
    socklen_t sin_size;

    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;

    if ((status = getaddrinfo(NULL, (*gfs)->port, &hints, &servinfo)) != 0)
    {
        fprintf(stderr, "getaddrinfo error: %s\n", gai_strerror(status));
        exit(1);
    }

    // from Beej's guide
    for (p = servinfo; p != NULL; p = p->ai_next)
    {
        if ((sockfd = socket(p->ai_family, p->ai_socktype, p->ai_protocol)) == -1)
        {
            perror("Error calling socket\n");
            continue;
        }

        if (setsockopt(sockfd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(int)) == -1)
        {
            perror("Error calling setsockopt\n");
            exit(EXIT_FAILURE);
        }

        if (bind(sockfd, p->ai_addr, p->ai_addrlen) == -1)
        {
            close(sockfd);
            perror("Error calling bind\n");
            continue;
        }
        break;
    }

    freeaddrinfo(servinfo);

    if (p == NULL)
    {
        fprintf(stderr, "Server: failed to call bind\n");
        exit(EXIT_FAILURE);
    }

    if (listen(sockfd, (*gfs)->max_npending) == -1)
    {
        perror("Error calling listen\n");
        exit(EXIT_FAILURE);
    }

    printf("Server listening in port %s\n", (*gfs)->port);

    while (1)
    {
        gfcontext_t *ctx = (gfcontext_t *)malloc(sizeof(gfcontext_t));
        memset(&(ctx->request_header), 0, sizeof(ctx->request_header));
        memset(&(ctx->path), 0, sizeof(ctx->path));

        sin_size = sizeof(their_addr);
        connfd = accept(sockfd, (struct sockaddr *)&their_addr, &sin_size);
        if (connfd == -1)
        {
            perror("Error calling accept\n");
            continue;
        }

        int total = 0;
        while (marker_not_present(&ctx) && total < MAX_REQ + SCHEME_METHOD && received_bytes != 0)
        {
            received_bytes = recv(connfd, ctx->request_header + total, sizeof(ctx->request_header) - total, 0);
            if (received_bytes == -1)
            {
                perror("Error calling recv\n");
                exit(EXIT_FAILURE);
            }
            printf("Received bytes %d\n", received_bytes);
            printf("Received buffer %s\n", ctx->request_header);
            total += received_bytes;
        }

        ctx->connfd = connfd;
        verify_header(&ctx);

        if (ctx->status == GF_INVALID)
        {
            printf("GF_INVALID\n");
            gfs_sendheader(&ctx, ctx->status, 0);
            free(ctx);
        }
        else if (ctx->status == GF_ERROR)
        {
            printf("GF_ERROR\n");
            gfs_sendheader(&ctx, ctx->status, 0);
            free(ctx);
        }
        else if (ctx->status == GF_FILE_NOT_FOUND)
        {
            printf("GF_FILE_NOT_FOUND\n");
            printf("Request header: %s\n", ctx->request_header);
            printf("Request header: %s\n", ctx->path);
            gfs_sendheader(&ctx, ctx->status, 0);
            free(ctx);
        }
        else
        {
            printf("CONTEXT_PATH: %s\n", ctx->path);
            (*gfs)->handler(&ctx, ctx->path, (*gfs)->arg);
        }
    }

    close(connfd);
    close(sockfd);
}