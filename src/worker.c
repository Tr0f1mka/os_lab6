#include <zmq.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <stdlib.h>
#include <pthread.h>

static int g_node_id = 0;
static void *g_pub = NULL;
static volatile int g_interval = 1000; /* ms */

void *heartbeat_thread(void *arg) {
    while (1) {
        char msg[32];
        snprintf(msg, sizeof(msg), "HB:%d", g_node_id);
        zmq_send(g_pub, msg, strlen(msg), 0);
        usleep(g_interval * 1000); /* ms -> us */
    }
    return NULL;
}

int main(int argc, char *argv[]) {
    if (argc < 4) {
        printf("Usage: %s <id> <port> <interval_ms>\n", argv[0]);
        return 1;
    }
    g_node_id = atoi(argv[1]);
    int port = atoi(argv[2]);
    g_interval = atoi(argv[3]);

    void *context = zmq_ctx_new();

    void *rep_socket = zmq_socket(context, ZMQ_REP);
    char bind_addr[64];
    snprintf(bind_addr, sizeof(bind_addr), "tcp://*:%d", port);
    if (zmq_bind(rep_socket, bind_addr) != 0) {
        fprintf(stderr, "Worker %d: bind failed on %s\n", g_node_id, bind_addr);
        return 1;
    }

    g_pub = zmq_socket(context, ZMQ_PUB);
    zmq_connect(g_pub, "tcp://localhost:5555");

    pthread_t hb_thread;
    pthread_create(&hb_thread, NULL, heartbeat_thread, NULL);

    printf("Worker %d started on port %d (PID: %d)\n",
           g_node_id, port, getpid());

    while (1) {
        zmq_msg_t request;
        zmq_msg_init(&request);
        if (zmq_msg_recv(&request, rep_socket, 0) < 0) {
            zmq_msg_close(&request);
            continue;
        }

        /* Копируем в NUL-terminated буфер, чтобы не зависеть от того,
           кладёт ли отправитель NUL. */
        size_t len = zmq_msg_size(&request);
        char *cmd = malloc(len + 1);
        memcpy(cmd, zmq_msg_data(&request), len);
        cmd[len] = '\0';
        zmq_msg_close(&request);

        char response[1024] = {0};

        if (strncmp(cmd, "exec ", 5) == 0) {
            char *text = cmd + 5;
            char *pattern = strchr(text, ' ');
            if (pattern) {
                *pattern = '\0';
                pattern++;

                char result[512] = {0};
                char *p = text;
                int found = 0;
                size_t plen = strlen(pattern);
                if (plen == 0) {
                    snprintf(response, sizeof(response),
                             "Error:%d: Invalid params", g_node_id);
                } else {
                    while ((p = strstr(p, pattern)) != NULL) {
                        int pos = (int)(p - text);
                        if (found > 0) strcat(result, ";");
                        char pos_str[16];
                        snprintf(pos_str, sizeof(pos_str), "%d", pos);
                        strcat(result, pos_str);
                        found++;
                        p += 1; /* допускаем перекрывающиеся вхождения */
                    }
                    if (found == 0) strcpy(result, "-1");
                    snprintf(response, sizeof(response),
                             "Ok:%d: %s", g_node_id, result);
                }
            } else {
                snprintf(response, sizeof(response),
                         "Error:%d: Invalid params", g_node_id);
            }
        }
        else if (strncmp(cmd, "interval ", 9) == 0) {
            int v = atoi(cmd + 9);
            if (v > 0) {
                g_interval = v;
                snprintf(response, sizeof(response), "Ok");
            } else {
                snprintf(response, sizeof(response),
                         "Error:%d: Invalid params", g_node_id);
            }
        }
        else {
            snprintf(response, sizeof(response),
                     "Error:%d: Unknown command", g_node_id);
        }

        free(cmd);
        zmq_send(rep_socket, response, strlen(response), 0);
    }

    zmq_close(rep_socket);
    zmq_close(g_pub);
    zmq_ctx_destroy(context);
    return 0;
}