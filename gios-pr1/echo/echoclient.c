#include <stdlib.h>
#include <stdio.h>
#include <unistd.h>
#include <sys/types.h>
#include <string.h>
#include <sys/socket.h>
#include <netdb.h>
#include <errno.h>
#include <getopt.h>
#include <netinet/in.h>

/* Be prepared accept a response of this length */
#define BUFSIZE 512

#define USAGE                                                                         \
    "usage:\n"                                                                        \
    "  echoclient [options]\n"                                                        \
    "options:\n"                                                                      \
    "  -m                  Message to send to server (Default: \"Hello Spring!!\")\n" \
    "  -s                  Server (Default: localhost)\n"                             \
    "  -p                  Port (Default: 48384)\n"                                   \
    "  -h                  Show this help message\n"

/* OPTIONS DESCRIPTOR ====================================================== */
static struct option gLongOptions[] = {
    {"message", required_argument, NULL, 'm'},
    {"port", required_argument, NULL, 'p'},
    {"server", required_argument, NULL, 's'},
    {"help", no_argument, NULL, 'h'},
    {NULL, 0, NULL, 0}};

/* Main ========================================================= */
int main(int argc, char **argv)
{
    int option_char = 0;
    char *message = "Hello Fall!!";
    char *hostname = "localhost";
    unsigned short portno = 48384;

    // Parse and set command line arguments
    while ((option_char = getopt_long(argc, argv, "s:p:m:hx", gLongOptions, NULL)) != -1)
    {
        switch (option_char)
        {
        case 'p': // listen-port
            portno = atoi(optarg);
            break;
        case 's': // server
            hostname = optarg;
            break;
        case 'm': // message
            message = optarg;
            break;
        case 'h': // help
            fprintf(stdout, "%s", USAGE);
            exit(0);
            break;
        default:
            fprintf(stderr, "%s", USAGE);
            exit(1);
        }
    }

    setbuf(stdout, NULL); // disable buffering

    if ((portno < 1025) || (portno > 65535))
    {
        fprintf(stderr, "%s @ %d: invalid port number (%d)\n", __FILE__, __LINE__, portno);
        exit(1);
    }

    if (NULL == message)
    {
        fprintf(stderr, "%s @ %d: invalid message\n", __FILE__, __LINE__);
        exit(1);
    }

    if (NULL == hostname)
    {
        fprintf(stderr, "%s @ %d: invalid host name\n", __FILE__, __LINE__);
        exit(1);
    }

    /* Socket Code Here */
    char port[50];
    memset(&port, 0, sizeof(port));
    sprintf(port, "%d", portno);

    struct addrinfo hints, *res;
    int status, sockfd, err;
    char buffer[16];

    memset(&buffer, 0, sizeof(buffer));
    memset(&hints, 0, sizeof(hints));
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
        printf("Error code: %d\n%s\n", errno, strerror(errno));
        exit(1);
    }

    err = connect(sockfd, res->ai_addr, res->ai_addrlen);

    if (err == -1)
    {
        printf("Error code: %d\n%s\n", errno, strerror(errno));
        exit(1);
    }

    freeaddrinfo(res);

    send(sockfd, message, strlen(message), 0);
    recv(sockfd, buffer, strlen(message), 0);
    printf("%s", buffer);
    close(sockfd);
}