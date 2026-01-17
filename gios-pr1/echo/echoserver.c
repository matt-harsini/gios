#include <unistd.h>
#include <stdlib.h>
#include <string.h>
#include <netdb.h>
#include <errno.h>
#include <netinet/in.h>
#include <sys/types.h>
#include <getopt.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <stdio.h>
#include <errno.h>
#include <stdbool.h>

#define BUFSIZE 16

#define USAGE                                                          \
    "usage:\n"                                                         \
    "  echoserver [options]\n"                                         \
    "options:\n"                                                       \
    "  -m                  Maximum pending connections (default: 5)\n" \
    "  -p                  Port (Default: 48384)\n"                    \
    "  -h                  Show this help message\n"

/* OPTIONS DESCRIPTOR ====================================================== */
static struct option gLongOptions[] = {
    {"port", required_argument, NULL, 'p'},
    {"maxnpending", required_argument, NULL, 'm'},
    {"help", no_argument, NULL, 'h'},
    {NULL, 0, NULL, 0}};

int main(int argc, char **argv)
{
    int portno = 48384; /* port to listen on */
    int option_char;
    int maxnpending = 5;

    // Parse and set command line arguments
    while ((option_char = getopt_long(argc, argv, "p:m:hx", gLongOptions, NULL)) != -1)
    {
        switch (option_char)
        {
        case 'm': // server
            maxnpending = atoi(optarg);
            break;
        case 'p': // listen-port
            portno = atoi(optarg);
            break;
        case 'h': // help
            fprintf(stdout, "%s ", USAGE);
            exit(0);
            break;
        default:
            fprintf(stderr, "%s ", USAGE);
            exit(1);
        }
    }

    setbuf(stdout, NULL); // disable buffering

    if ((portno < 1025) || (portno > 65535))
    {
        fprintf(stderr, "%s @ %d: invalid port number (%d)\n", __FILE__, __LINE__, portno);
        exit(1);
    }
    if (maxnpending < 1)
    {
        fprintf(stderr, "%s @ %d: invalid pending count (%d)\n", __FILE__, __LINE__, maxnpending);
        exit(1);
    }

    /* Socket Code Here */
    char port[50];
    memset(&port, 0, sizeof port);
    sprintf(port, "%d", portno);

    struct sockaddr_storage their_addr;
    socklen_t addr_size;
    struct addrinfo hints, *res;
    int sockfd, new_fd, status, err;
    int reuse = 1;
    char buffer[BUFSIZE];

    memset(&buffer, 0, sizeof buffer);
    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_UNSPEC; 
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE; 

    if ((status = getaddrinfo(NULL, port, &hints, &res)) != 0)
    {
        fprintf(stderr, "getaddrinfo error: %s\n", gai_strerror(status));
        exit(1);
    }

    sockfd = socket(res->ai_family, res->ai_socktype, res->ai_protocol);

    if (sockfd == -1)
    {
        printf("here in socket\n");
        printf("Error code: %d\n%s\n", errno, strerror(errno));
        exit(1);
    }

    if (setsockopt(sockfd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(int)) == -1)
    {
        perror("setsockopt");
        exit(1);
    }

    err = bind(sockfd, res->ai_addr, res->ai_addrlen);

    if (err == -1)
    {
        printf("here in bind\n");
        printf("Error code: %d\n%s\n", errno, strerror(errno));
        exit(1);
    }

    freeaddrinfo(res);

    err = listen(sockfd, maxnpending);

    if (err == -1)
    {
        printf("here in listen\n");
        printf("Error code: %d\n%s\n", errno, strerror(errno));
        exit(1);
    }

    addr_size = sizeof their_addr;

    while (true)
    {
        new_fd = accept(sockfd, (struct sockaddr *)&their_addr, &addr_size);

        if (new_fd == -1)
        {
            printf("here in accept\n");
            printf("Error code: %d\n%s\n", errno, strerror(errno));
            exit(1);
        }

        recv(new_fd, buffer, BUFSIZE, 0);
        send(new_fd, buffer, BUFSIZE, 0);
    }

    close(sockfd);
    close(new_fd);
}
