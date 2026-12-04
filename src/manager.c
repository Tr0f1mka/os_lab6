#include <zmq.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <stdlib.h>
#include <pthread.h>
#include <signal.h>
#include <sys/wait.h>
#include <time.h>

#define MAX_NODES 100
#define BASE_PORT 6000

typedef struct {
    int id;
    pid_t pid;
    int port;
    int available;
    long long last_heartbeat_ms;
} NodeInfo;

NodeInfo nodes[MAX_NODES];
int node_count = 0;
pthread_mutex_t nodes_mutex = PTHREAD_MUTEX_INITIALIZER;

static int heartbeat_interval = 1000;
static pthread_mutex_t hb_interval_mutex = PTHREAD_MUTEX_INITIALIZER;

static long long now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000LL + ts.tv_nsec / 1000000LL;
}

static int get_hb_interval(void) {
    pthread_mutex_lock(&hb_interval_mutex);
    int v = heartbeat_interval;
    pthread_mutex_unlock(&hb_interval_mutex);
    return v;
}

static int g_stop = 0;

void *heartbeat_listener(void *arg) {
    void *ctx = zmq_ctx_new();
    void *sub = zmq_socket(ctx, ZMQ_SUB);
    zmq_bind(sub, "tcp://*:5555");
    zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);

	zmq_pollitem_t items[] = { { sub, 0, ZMQ_POLLIN, 0 } };

    while (!g_stop) {
		int rc = zmq_poll(items, 1, 200);
        if (rc < 0) break;
        if (rc == 0) continue;
		if (items[0].revents & ZMQ_POLLIN) {
            char msg[64];
            int n = zmq_recv(sub, msg, sizeof(msg) - 1, ZMQ_DONTWAIT);
			if (n > 0) {
				msg[n] = '\0';
				int id;
				if (sscanf(msg, "HB:%d", &id) == 1) {
					pthread_mutex_lock(&nodes_mutex);
					for (int i = 0; i < node_count; i++) {
						if (nodes[i].id == id) {
							nodes[i].last_heartbeat_ms = now_ms();
							nodes[i].available = 1;
							break;
						}
					}
					pthread_mutex_unlock(&nodes_mutex);
				}
			}
		}
    }
	zmq_close(sub);
    zmq_ctx_destroy(ctx);
    return NULL;
}

void *watchdog(void *arg) {
    while (!g_stop) {
        int interval = get_hb_interval();
        usleep(interval * 500);
        long long now = now_ms();
        long long timeout = 4LL * interval;
        pthread_mutex_lock(&nodes_mutex);
        for (int i = 0; i < node_count; i++) {
            if (nodes[i].available &&
                (now - nodes[i].last_heartbeat_ms) > timeout) {
                nodes[i].available = 0;
                printf("\nHeartbit: node %d is unavailable now\n> ", nodes[i].id);
                fflush(stdout);
            }
        }
        pthread_mutex_unlock(&nodes_mutex);
    }
    return NULL;
}

int find_node(int id) {
    for (int i = 0; i < node_count; i++)
        if (nodes[i].id == id) return i;
    return -1;
}

int send_to_worker(int idx, const char *payload, char *reply, size_t rsz) {
    void *ctx = zmq_ctx_new();
    void *req = zmq_socket(ctx, ZMQ_REQ);
    int linger = 0;
    zmq_setsockopt(req, ZMQ_LINGER, &linger, sizeof(linger));

    char addr[64];
    snprintf(addr, sizeof(addr), "tcp://localhost:%d", nodes[idx].port);
    zmq_connect(req, addr);

    int rc = -1;
    if (zmq_send(req, payload, strlen(payload), 0) >= 0) {
        int n = zmq_recv(req, reply, rsz - 1, 0);
        if (n >= 0) {
            reply[n] = '\0';
            rc = 0;
        }
    }
    zmq_close(req);
    zmq_ctx_destroy(ctx);
    return rc;
}

static void cleanup_workers(void) {
    pthread_mutex_lock(&nodes_mutex);
    for (int i = 0; i < node_count; i++) {
        if (nodes[i].pid > 0) {
            kill(nodes[i].pid, SIGKILL);
            waitpid(nodes[i].pid, NULL, 0);
        }
    }
    node_count = 0;
    pthread_mutex_unlock(&nodes_mutex);
}

static void on_term(int sig) {
    (void)sig;
	g_stop = 1;
    cleanup_workers();
    _exit(0);
}

int main(void) {
	signal(SIGINT, on_term);
	signal(SIGTERM, on_term);
    pthread_t hb, wd;
    pthread_create(&hb, NULL, heartbeat_listener, NULL);
    pthread_create(&wd, NULL, watchdog, NULL);

    printf("Manager started. Type commands (Ctrl+D to quit).\n");

    char line[4096];
    while (1) {
        printf("> ");
        fflush(stdout);
        if (!fgets(line, sizeof(line), stdin)) break;
        line[strcspn(line, "\n")] = 0;
        if (line[0] == '\0') continue;

        if (strncmp(line, "create ", 7) == 0) {
            int id;
            if (sscanf(line + 7, "%d", &id) != 1) {
                printf("Error: bad args\n");
                continue;
            }
            pthread_mutex_lock(&nodes_mutex);
            if (find_node(id) >= 0) {
                pthread_mutex_unlock(&nodes_mutex);
                printf("Error: Already exists\n");
                continue;
            }
            int port = BASE_PORT + id;
            pid_t pid = fork();
            if (pid == 0) {
                char id_s[16], port_s[16], int_s[16];
                snprintf(id_s, sizeof(id_s), "%d", id);
                snprintf(port_s, sizeof(port_s), "%d", port);
                snprintf(int_s, sizeof(int_s), "%d", get_hb_interval());
                execl("./worker", "worker", id_s, port_s, int_s, NULL);
                _exit(1);
            }
            nodes[node_count].id = id;
            nodes[node_count].pid = pid;
            nodes[node_count].port = port;
            nodes[node_count].available = 0;
            nodes[node_count].last_heartbeat_ms = 0;
            node_count++;
            pthread_mutex_unlock(&nodes_mutex);
            printf("Ok: %d\n", pid);
        }

        else if (strncmp(line, "ping ", 5) == 0) {
            int id;
            if (sscanf(line + 5, "%d", &id) != 1) {
                printf("Error: bad args\n");
                continue;
            }
            pthread_mutex_lock(&nodes_mutex);
            int idx = find_node(id);
            int avail = (idx >= 0) ? nodes[idx].available : 0;
            pthread_mutex_unlock(&nodes_mutex);

            if (idx < 0) {
                printf("Error:%d: Not found\n", id);
            } else if (!avail) {
                printf("Error:%d: Node is unavailable\n", id);
            } else {
                printf("Ok:%d\n", id);
            }
        }

        else if (strncmp(line, "remove ", 7) == 0) {
            int id;
            if (sscanf(line + 7, "%d", &id) != 1) {
                printf("Error: bad args\n");
                continue;
            }
            pthread_mutex_lock(&nodes_mutex);
            int idx = find_node(id);
            if (idx < 0) {
                pthread_mutex_unlock(&nodes_mutex);
                printf("Error: Not found\n");
                continue;
            }
            kill(nodes[idx].pid, SIGKILL);
            waitpid(nodes[idx].pid, NULL, 0);
            for (int i = idx; i < node_count - 1; i++)
                nodes[i] = nodes[i + 1];
            node_count--;
            pthread_mutex_unlock(&nodes_mutex);
            printf("Ok\n");
        }

        else if (strncmp(line, "exec ", 5) == 0) {
            int id;
            if (sscanf(line + 5, "%d", &id) != 1) {
                printf("Error: bad args\n");
                continue;
            }

            pthread_mutex_lock(&nodes_mutex);
            int idx = find_node(id);
            int avail = (idx >= 0) ? nodes[idx].available : 0;
            pthread_mutex_unlock(&nodes_mutex);

            if (idx < 0) {
                printf("Error:%d: Not found\n", id);
                continue;
            }
            if (!avail) {
                printf("Error:%d: Node is unavailable\n", id);
                continue;
            }

            char text[4096], pattern[256];
            printf("text: "); fflush(stdout);
            if (!fgets(text, sizeof(text), stdin)) break;
            text[strcspn(text, "\n")] = 0;
            printf("pattern: "); fflush(stdout);
            if (!fgets(pattern, sizeof(pattern), stdin)) break;
            pattern[strcspn(pattern, "\n")] = 0;

            char payload[8192];
            snprintf(payload, sizeof(payload), "exec %s %s", text, pattern);

            char reply[8192];
            if (send_to_worker(idx, payload, reply, sizeof(reply)) == 0)
                printf("%s\n", reply);
            else
                printf("Error:%d: No response\n", id);
        }

        else if (strncmp(line, "heartbit ", 9) == 0) {
            int t;
            if (sscanf(line + 9, "%d", &t) == 1 && t > 0) {
                pthread_mutex_lock(&hb_interval_mutex);
                heartbeat_interval = t;
                pthread_mutex_unlock(&hb_interval_mutex);

                pthread_mutex_lock(&nodes_mutex);
                for (int i = 0; i < node_count; i++) {
                    char rep[64];
                    char pl[64];
                    snprintf(pl, sizeof(pl), "interval %d", t);
                    send_to_worker(i, pl, rep, sizeof(rep));
                }
                pthread_mutex_unlock(&nodes_mutex);
                printf("Ok\n");
            } else {
                printf("Error: bad args\n");
            }
        }

        else {
            printf("Error: Unknown command\n");
        }
    }

	g_stop = 1;
    pthread_join(hb, NULL);
    pthread_join(wd, NULL);
	cleanup_workers();
    return 0;
}