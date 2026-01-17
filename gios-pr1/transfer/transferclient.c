#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <sys/types.h>
#include <netinet/in.h>
#include <getopt.h>
#include <netdb.h>
#include <string.h>
#include <errno.h>
#include <sys/socket.h>
#include <fcntl.h>

#define BUFSIZE 2048

#define USAGE                                                  \
    "usage:\n"                                                 \
    "  transferclient [options]\n"                             \
    "options:\n"                                               \
    "  -o                  Output file (Default cs6200.txt)\n" \
    "  -p                  Port (Default: 38484)\n"            \
    "  -h                  Show this help message\n"           \
    "  -s                  Server (Default: localhost)\n"

/* OPTIONS DESCRIPTOR ====================================================== */
static struct option gLongOptions[] = {
    {"output", required_argument, NULL, 'o'},
    {"server", required_argument, NULL, 's'},
    {"port", required_argument, NULL, 'p'},
    {"help", no_argument, NULL, 'h'},
    {NULL, 0, NULL, 0}};

/* Main ========================================================= */
int main(int argc, char **argv)
{
    char *hostname = "localhost";
    int option_char = 0;
    unsigned short portno = 38481;
    char *filename = "file.txt";

    setbuf(stdout, NULL);

    // Parse and set command line arguments
    while ((option_char = getopt_long(argc, argv, "s:p:o:hx", gLongOptions, NULL)) != -1)
    {
        switch (option_char)
        {
        case 's': // server
            hostname = optarg;
            break;
        case 'p': // listen-port
            portno = atoi(optarg);
            break;
        case 'h': // help
            fprintf(stdout, "%s", USAGE);
            exit(0);
            break;
        case 'o': // filename
            filename = optarg;
            break;
        default:
            fprintf(stderr, "%s", USAGE);
            exit(1);
        }
    }

    if (NULL == hostname)
    {
        fprintf(stderr, "%s @ %d: invalid host name\n", __FILE__, __LINE__);
        exit(1);
    }

    if (NULL == filename)
    {
        fprintf(stderr, "%s @ %d: invalid filename\n", __FILE__, __LINE__);
        exit(1);
    }

    if ((portno < 1025) || (portno > 65535))
    {
        fprintf(stderr, "%s @ %d: invalid port number (%d)\n", __FILE__, __LINE__, portno);
        exit(1);
    }

    /* Socket Code Here */
    char buffer[BUFSIZE];
    char port[32];
    int status, sockfd, received, file;
    struct addrinfo hints, *servinfo, *p;

    memset(&port, 0, sizeof port);
    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;

    sprintf(port, "%d", portno);

    if ((status = getaddrinfo(NULL, port, &hints, &servinfo)) != 0)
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

        if (connect(sockfd, p->ai_addr, p->ai_addrlen) == -1)
        {
            close(sockfd);
            perror("Error calling connect\n");
            continue;
        }

        break;
    }

    freeaddrinfo(servinfo);

    if (p == NULL)
    {
        fprintf(stderr, "Client failed to connect\n");
        exit(EXIT_FAILURE);
    }

    if ((file = open(filename, O_RDWR | O_CREAT, 0644)) == -1)
    {
        perror("Error calling open\n");
        exit(EXIT_FAILURE);
    }

    while (1)
    {
        if ((received = recv(sockfd, buffer, sizeof buffer, 0)) == -1)
        {
            perror("Error calling recv\n");
            exit(EXIT_FAILURE);
        }

        if (received == 0)
        {
            printf("Server closed connection\n");
            break;
        }

        printf("Received bytes: %d\n", received);

        int total = 0;
        int n;

        while (total < received)
        {
            n = write(file, buffer + total, received);
            printf("Wrote bytes: %d\n", n);
            if (n == -1)
            {
                perror("Error calling write");
                break;
            }
            total += n;
        }
        memset(&buffer, 0, sizeof buffer);
    }
    close(sockfd);
}