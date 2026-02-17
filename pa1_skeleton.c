/*
# Copyright 2025 University of Kentucky
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# SPDX-License-Identifier: Apache-2.0
*/

/*
Please specify the group members here

# Student #1: Tyler Thurman
# Student #2:
# Student #3:

*/

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <pthread.h>
#include <errno.h>

#define MAX_EVENTS 64
#define MESSAGE_SIZE 16
#define DEFAULT_CLIENT_THREADS 4

char *server_ip = "127.0.0.1";
int server_port = 12345;
int num_client_threads = DEFAULT_CLIENT_THREADS;
int num_requests = 1000000;

typedef struct {
    int epoll_fd;
    int socket_fd;
    long long total_rtt;
    long total_messages;
    float request_rate;
    int thread_id;
} client_thread_data_t;

void *client_thread_func(void *arg) {
    client_thread_data_t *data = (client_thread_data_t *)arg;
    struct epoll_event event, events[MAX_EVENTS];
    char send_buf[MESSAGE_SIZE] = "ABCDEFGHIJKMLNOP";
    char recv_buf[MESSAGE_SIZE];
    struct timeval start, end;

    // Create epoll instance
    int epfd = epoll_create1(0);
    if (epfd < 0) {
        perror("epoll_create1 failed");
        pthread_exit(NULL);
    }
    data->epoll_fd = epfd;

    // Add socket to epoll
    event.events = EPOLLIN | EPOLLOUT;
    event.data.fd = data->socket_fd;
    if (epoll_ctl(epfd, EPOLL_CTL_ADD, data->socket_fd, &event) < 0) {
        perror("epoll_ctl failed");
        close(epfd);
        pthread_exit(NULL);
    }

    long long total_rtt_us = 0;

    // Send and receive num_requests messages
    for (int i = 0; i < num_requests; i++) {
        int sent = 0;
        int received = 0;

        // Wait for socket
        while (sent != 1 || received != 1) {
            int nfds = epoll_wait(epfd, events, MAX_EVENTS, -1);
            if (nfds < 0) {
                perror("epoll_wait failed");
                break;
            }

            for (int j = 0; j < nfds; j++) {
                if (events[j].data.fd == data->socket_fd) {
                    // EPOLLOUT
                    if (sent != 1 && (events[j].events & EPOLLOUT)) {
                        gettimeofday(&start, NULL);
                        ssize_t bytes_sent = send(data->socket_fd, send_buf, MESSAGE_SIZE, 0);
                        if (bytes_sent < 0) {
                            perror("send failed");
                            break;
                        }
                        sent = 1;
                    }

                    // EPOLLIN
                    if (sent == 1 && (events[j].events & EPOLLIN)) {
                        ssize_t bytes_received = recv(data->socket_fd, recv_buf, MESSAGE_SIZE, 0);
                        if (bytes_received <= 0) {
                            if (bytes_received < 0) {
                                perror("recv failed");
                            }
                            break;
                        }
                        gettimeofday(&end, NULL);
                        
                        // RTT in microseconds
                        long rtt_us = (end.tv_sec - start.tv_sec) * 1000000L +
                                     (end.tv_usec - start.tv_usec);
                        total_rtt_us += rtt_us;
                        received = 1;
                    }
                }
            }
        }
    }

    // statistics
    double total_time_sec = total_rtt_us / 1000000.0;
    double request_rate = num_requests / total_time_sec;

    printf("Thread %d: avg RTT = %.3f ms, request rate = %.2f req/sec\n",
           data->thread_id,
           (total_rtt_us / 1000.0) / num_requests,
           request_rate);

    // Store results in thread data
    data->total_rtt = total_rtt_us;
    data->total_messages = num_requests;
    data->request_rate = request_rate;

    // Clean up epoll
    close(epfd);
    return NULL;
}

void run_client() {
    pthread_t threads[num_client_threads];
    client_thread_data_t thread_data[num_client_threads];
    struct sockaddr_in server_addr;

    // Initialize server address
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(server_port);
    if (inet_pton(AF_INET, server_ip, &server_addr.sin_addr) <= 0) {
        perror("inet_pton failed");
        return;
    }

    // establish connections
    for (int i = 0; i < num_client_threads; i++) {
        // TCP socket
        int sockfd = socket(AF_INET, SOCK_STREAM, 0);
        if (sockfd < 0) {
            perror("socket creation failed");
            continue;
        }

        // Connect to server
        if (connect(sockfd, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0) {
            perror("connect failed");
            close(sockfd);
            continue;
        }

        // thread data
        thread_data[i].socket_fd = sockfd;
        thread_data[i].thread_id = i;
        thread_data[i].total_rtt = 0;
        thread_data[i].total_messages = 0;
        thread_data[i].request_rate = 0.0f;

        // client thread
        if (pthread_create(&threads[i], NULL, client_thread_func, &thread_data[i]) != 0) {
            perror("pthread_create failed");
            close(sockfd);
            continue;
        }
    }

    // Wait for all threads to complete
    long long total_rtt = 0;
    long total_messages = 0;
    float total_request_rate = 0.0f;

    for (int i = 0; i < num_client_threads; i++) {
        pthread_join(threads[i], NULL);
        total_rtt += thread_data[i].total_rtt;
        total_messages += thread_data[i].total_messages;
        total_request_rate += thread_data[i].request_rate;
        
        // Close
        close(thread_data[i].socket_fd);
    }

    // Print overall statistics
    printf("\nOverall Statistics\n");
    printf("Average RTT: %.3f ms\n", (total_rtt / 1000.0) / total_messages);
    printf("Total Request Rate: %.2f req/sec\n", total_request_rate);
}

void run_server() {
    int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) {
        perror("socket creation failed");
        return;
    }


    int opt = 1;
    if (setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        perror("setsockopt failed");
        close(listen_fd);
        return;
    }

    // Create epoll
    int epfd = epoll_create1(0);
    if (epfd < 0) {
        perror("epoll_create1 failed");
        close(listen_fd);
        return;
    }

    // Bind address
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = inet_addr(server_ip);
    addr.sin_port = htons(server_port);

    if (bind(listen_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind failed");
        close(listen_fd);
        close(epfd);
        return;
    }

    // Listen for connections
    if (listen(listen_fd, 128) < 0) {
        perror("listen failed");
        close(listen_fd);
        close(epfd);
        return;
    }

    printf("Server listening on %s:%d\n", server_ip, server_port);

    // listening socket to epoll
    struct epoll_event event, events[MAX_EVENTS];
    event.events = EPOLLIN;
    event.data.fd = listen_fd;
    if (epoll_ctl(epfd, EPOLL_CTL_ADD, listen_fd, &event) < 0) {
        perror("epoll_ctl failed");
        close(listen_fd);
        close(epfd);
        return;
    }

    // Main loop
    while (1) {
        int nfds = epoll_wait(epfd, events, MAX_EVENTS, -1);
        if (nfds < 0) {
            perror("epoll_wait failed");
            break;
        }

        for (int i = 0; i < nfds; i++) {
            if (events[i].data.fd == listen_fd) {
                // Accept new connection
                int client_fd = accept(listen_fd, NULL, NULL);
                if (client_fd < 0) {
                    perror("accept failed");
                    continue;
                }

                // add client socket to epoll
                struct epoll_event cevent;
                cevent.events = EPOLLIN;
                cevent.data.fd = client_fd;
                if (epoll_ctl(epfd, EPOLL_CTL_ADD, client_fd, &cevent) < 0) {
                    perror("epoll_ctl failed for client");
                    close(client_fd);
                }
            } else {
                // handle client data
                char buf[MESSAGE_SIZE];
                int fd = events[i].data.fd;
                ssize_t n = recv(fd, buf, MESSAGE_SIZE, 0);
                
                if (n <= 0) {
                    // closed or error
                    if (n < 0) {
                        perror("recv failed");
                    }
                    epoll_ctl(epfd, EPOLL_CTL_DEL, fd, NULL);
                    close(fd);
                } else {
                    // Message back to client
                    ssize_t sent = send(fd, buf, n, 0);
                    if (sent < 0) {
                        perror("send failed");
                        epoll_ctl(epfd, EPOLL_CTL_DEL, fd, NULL);
                        close(fd);
                    }
                }
            }
        }
    }

    // Cleanup stuff
    close(listen_fd);
    close(epfd);
}

int main(int argc, char *argv[]) {
    if (argc > 1 && strcmp(argv[1], "server") == 0) {
        if (argc > 2) server_ip = argv[2];
        if (argc > 3) server_port = atoi(argv[3]);

        run_server();
    } else if (argc > 1 && strcmp(argv[1], "client") == 0) {
        if (argc > 2) server_ip = argv[2];
        if (argc > 3) server_port = atoi(argv[3]);
        if (argc > 4) num_client_threads = atoi(argv[4]);
        if (argc > 5) num_requests = atoi(argv[5]);

        run_client();
    } else {
        printf("Usage: %s <server|client> [server_ip server_port num_client_threads num_requests]\n", argv[0]);
    }

    return 0;
}
