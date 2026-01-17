#include <unistd.h>
#include <stdlib.h>
#include <string.h>
#include <getopt.h>
#include <netdb.h>
#include <errno.h>
#include <stdio.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <fcntl.h>

#define BUFSIZE 2048
#define BACKLOG 10

#define USAGE                                              \
    "usage:\n"                                             \
    "  transferserver [options]\n"                         \
    "options:\n"                                           \
    "  -p                  Port (Default: 38484)\n"        \
    "  -f                  Filename (Default: 6200.txt)\n" \
    "  -h                  Show this help message\n"

/* OPTIONS DESCRIPTOR ====================================================== */
static struct option gLongOptions[] = {
    {"filename", required_argument, NULL, 'f'},
    {"help", no_argument, NULL, 'h'},
    {"port", required_argument, NULL, 'p'},
    {NULL, 0, NULL, 0}};

int main(int argc, char **argv)
{
    int option_char;
    int portno = 38481;            /* port to listen on */
    char *filename = "cs6200.txt"; /* file to transfer */

    setbuf(stdout, NULL); // disable buffering

    // Parse and set command line arguments
    while ((option_char = getopt_long(argc, argv, "p:hf:x", gLongOptions, NULL)) != -1)
    {
        switch (option_char)
        {
        case 'f': // file to transfer
            filename = optarg;
            break;
        case 'p': // listen-port
            portno = atoi(optarg);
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

    if ((portno < 1025) || (portno > 65535))
    {
        fprintf(stderr, "%s @ %d: invalid port number (%d)\n", __FILE__, __LINE__, portno);
        exit(1);
    }

    if (NULL == filename)
    {
        fprintf(stderr, "%s @ %d: invalid filename\n", __FILE__, __LINE__);
        exit(1);
    }

    /* Socket Code Here */
    char buffer[BUFSIZE];
    char port[32];
    int yes = 1;
    int status, sockfd, connfd, file, read_bytes;
    struct addrinfo hints, *servinfo, *p;
    struct sockaddr_storage their_addr;
    socklen_t sin_size;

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

    if (listen(sockfd, BACKLOG) == -1)
    {
        perror("Error calling listen\n");
        exit(EXIT_FAILURE);
    }

    while (1)
    {
        connfd = accept(sockfd, (struct sockaddr *)&their_addr, &sin_size);
        if (connfd == -1)
        {
            perror("Error calling accept\n");
            continue;
        }

        if ((file = open(filename, S_IRUSR)) == -1)
        {
            perror("Error calling open\n");
            exit(EXIT_FAILURE);
        }

        int iter = 0;
        while ((read_bytes = read(file, buffer, sizeof buffer)) != 0)
        {
            iter += 1;
            printf("\nITER ITER ITER HERE:%d\n", iter);
            for(int i = 0; i < 2048; i++) {
                printf("%c", buffer[i]);
            }
            // printf("Read bytes: %d\n", read_bytes);
            if (read_bytes == -1)
            {
                perror("Error calling read\n");
                exit(EXIT_FAILURE);
            }
            int total = 0;
            int n;
            while (total < read_bytes)
            {
                n = send(connfd, buffer + total, read_bytes, 0);
                // printf("Sent bytes: %d\n", n);
                if (n == -1)
                {
                    perror("Error calling send");
                    break;
                }
                total += n;
            }
            // memset(&buffer, 0, sizeof buffer);
        }
        close(connfd);
    }
    close(sockfd);
}