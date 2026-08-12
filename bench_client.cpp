// ============================================================================
// bench_client.cpp — headless client for load testing and latency measurement.
//
// Unlike ./client it takes no keyboard input, so you can start dozens of them
// at once. Each instance registers (harmless if the user already exists), logs
// in, sends N broadcasts at a fixed rate, then logs out.
//
// Every broadcast it *receives* from another client is timed end-to-end using
// the timestamp in the message header, and written to latency_log.txt — the
// same file the interactive client uses, so the two are directly comparable.
//
// Usage:
//   ./bench_client <username> <password> <num_messages> <interval_ms> [server_ip]
//
// Exit codes: 0 = ok, 1 = connect failed, 2 = login failed
// ============================================================================

#include <arpa/inet.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
#include <csignal>
#include "protocol.h"

static int  sock_fd = -1;
static char server_ip[64] = "127.0.0.1";
static volatile bool keep_running = true;

// Counters reported on exit so the driver script can check for message loss.
static volatile long msgs_sent = 0;
static volatile long msgs_received = 0;
static volatile long acks_received = 0;

static uint64_t now_us() {
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return (uint64_t)tv.tv_sec * 1000000ULL + (uint64_t)tv.tv_usec;
}

// One shared append-mode file across all bench clients. Each record is a single
// short line written with a single fprintf, so interleaving is not a problem in
// practice; the driver script only ever reads it after everything has exited.
static FILE *latency_file = NULL;
static void log_latency(long long us) {
    if (!latency_file) latency_file = fopen("latency_log.txt", "a");
    if (latency_file) { fprintf(latency_file, "%lld\n", us); fflush(latency_file); }
}

// ---------------------------------------------------------------------------
// Receiver thread: drains the socket and times inbound broadcasts.
// ---------------------------------------------------------------------------
static void *receiver(void *arg) {
    (void)arg;
    MsgHeader head;
    while (recv_all(sock_fd, &head, sizeof(MsgHeader)) == 1) {
        if (head.payload_len == 0) {
            if (head.type == MSG_SUCCESS || head.type == MSG_ERROR) acks_received++;
            continue;
        }
        char *buf = NULL;
        if (recv_payload(sock_fd, head.payload_len, &buf) != 1) break;

        if (head.type == MSG_BROADCAST || head.type == MSG_PRIVATE) {
            msgs_received++;
            // A zero timestamp means the server never propagated one — do not
            // record it, or the average is destroyed by a ~1.7e18 sample.
            if (head.timestamp_us != 0) {
                long long lat = (long long)(now_us() - head.timestamp_us);
                if (lat >= 0) log_latency(lat);
            }
        }
        free(buf);
    }
    keep_running = false;
    return NULL;
}

// Open a short-lived connection to the discovery server and register.
// A failure here is fine and expected when the account already exists.
static void register_user(const char *user, const char *pass) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return;
    struct sockaddr_in a;
    memset(&a, 0, sizeof(a));
    a.sin_family = AF_INET;
    a.sin_port = htons(DNS_PORT);
    inet_pton(AF_INET, server_ip, &a.sin_addr);
    if (connect(fd, (struct sockaddr *)&a, sizeof(a)) == 0) {
        enable_nodelay(fd);
        UserAuth auth;
        memset(&auth, 0, sizeof(auth));
        set_name(auth.username, sizeof(auth.username), user);
        set_name(auth.password, sizeof(auth.password), pass);
        auth.port = htons(CHAT_PORT);
        send_msg(fd, USER_REGISTER, now_us(), &auth, sizeof(auth));
        MsgHeader r;
        recv_all(fd, &r, sizeof(r));
    }
    close(fd);
}

int main(int argc, char **argv) {
    setvbuf(stdout, NULL, _IOLBF, 0);
    signal(SIGPIPE, SIG_IGN);

    if (argc < 5) {
        fprintf(stderr,
                "usage: %s <username> <password> <num_messages> <interval_ms> [server_ip]\n",
                argv[0]);
        return 1;
    }
    const char *user = argv[1];
    const char *pass = argv[2];
    int  num_msgs    = atoi(argv[3]);
    int  interval_ms = atoi(argv[4]);
    if (argc > 5) { strncpy(server_ip, argv[5], sizeof(server_ip) - 1); server_ip[63] = '\0'; }

    register_user(user, pass);

    sock_fd = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(CHAT_PORT);
    inet_pton(AF_INET, server_ip, &addr.sin_addr);
    if (connect(sock_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        fprintf(stderr, "[%s] connect failed\n", user);
        return 1;
    }
    enable_nodelay(sock_fd);

    UserAuth login;
    memset(&login, 0, sizeof(login));
    set_name(login.username, sizeof(login.username), user);
    set_name(login.password, sizeof(login.password), pass);
    login.port = htons(CHAT_PORT);
    send_msg(sock_fd, USER_LOGIN, now_us(), &login, sizeof(login));

    MsgHeader res;
    if (recv_all(sock_fd, &res, sizeof(res)) != 1 || res.type != MSG_SUCCESS) {
        fprintf(stderr, "[%s] login failed\n", user);
        close(sock_fd);
        return 2;
    }

    pthread_t tid;
    pthread_create(&tid, NULL, receiver, NULL);

    char msg[128];
    for (int i = 0; i < num_msgs && keep_running; i++) {
        snprintf(msg, sizeof(msg), "%s msg %d", user, i);
        // The timestamp is stamped here, immediately before the send, so the
        // recorded latency is a true end-to-end client-to-client figure.
        if (send_msg(sock_fd, MSG_BROADCAST, now_us(), msg, (uint32_t)strlen(msg) + 1) != 1) break;
        msgs_sent++;
        if (interval_ms > 0) usleep((useconds_t)interval_ms * 1000);
    }

    // Stay connected after our own send loop so messages from clients that
    // started slightly later still arrive and get timed. Without this the
    // measured delivery rate is depressed by staggered exits rather than by
    // anything the server did wrong.
    usleep(1500000);

    send_status(sock_fd, USER_LOGOUT, now_us());
    shutdown(sock_fd, SHUT_RDWR);
    close(sock_fd);
    pthread_join(tid, NULL);

    printf("[%s] sent=%ld received=%ld acks=%ld\n", user, msgs_sent, msgs_received, acks_received);
    return 0;
}
