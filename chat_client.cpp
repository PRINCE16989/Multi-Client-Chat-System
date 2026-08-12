// chat_client.cpp -- the interactive command-line chat client.
//
// A chat connection is two-way and neither side knows when the other one
// will speak next, so this uses two threads:
//   main            -- shows the menu, reads what the user types, sends requests
//   receive_handler -- sits blocked on the socket and prints whatever the
//                      server sends, whenever it arrives
// Without a second thread, the client could only ever read a reply right
// after sending a request -- it would have no way to display a broadcast
// from someone else that shows up while the user is just sitting at the menu.
//
// Registering an account talks directly to the discovery server; logging in
// and everything after that (broadcasts, private messages, history, ...)
// goes through whichever chat server the client connected to.
//
// Usage: ./client [server_ip]      (default 127.0.0.1)

#include <arpa/inet.h>
#include <netinet/in.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
#include "protocol.h"

static int  chat_sock = -1;
static char server_ip[64] = "127.0.0.1";
static volatile bool running = true;

static uint64_t now_us() {
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return (uint64_t)tv.tv_sec * 1000000ULL + (uint64_t)tv.tv_usec;
}

// ---------------------------------------------------------------------------
// Every incoming message carries the timestamp the server stamped when it
// sent it (see protocol.h), so subtracting that from "now" gives roughly how
// long the message took to arrive. This gets appended to a log file so the
// benchmark scripts can later compute latency stats across a whole run.
// The file handle is opened once and kept open rather than reopened on every
// single message -- reopening a file per message adds needless syscalls and
// would skew the very timings being measured.
// ---------------------------------------------------------------------------
static FILE *latency_file = NULL;
static pthread_mutex_t latency_lock = PTHREAD_MUTEX_INITIALIZER;

static void log_latency(long long latency_us) {
    pthread_mutex_lock(&latency_lock);
    if (!latency_file) latency_file = fopen("latency_log.txt", "a");
    if (latency_file) {
        fprintf(latency_file, "%lld\n", latency_us);
        fflush(latency_file);   // flush per line so the file is still usable if the client gets killed
    }
    pthread_mutex_unlock(&latency_lock);
}

// A timestamp of 0 means the server never actually filled it in (some
// replies don't carry a meaningful send time). Treat that as "nothing to
// measure" rather than computing now_us() - 0, which would log a nonsense
// multi-year "latency" and throw off any average computed from this file.
static void maybe_log_latency(uint64_t sent_us) {
    if (sent_us == 0) return;
    long long latency = (long long)(now_us() - sent_us);
    if (latency >= 0) log_latency(latency);
}

// ---------------------------------------------------------------------------
// Runs on its own thread for the client's whole session: blocks on recv(),
// and every time a full message arrives, prints it and goes back to
// waiting. This is what lets messages from other users show up on screen
// without the user having to do anything.
// ---------------------------------------------------------------------------
void *receive_handler(void *arg) {
    (void)arg;
    struct MsgHeader head;

    // recv_all loops until the whole header has arrived, since TCP can hand
    // back a partial read even for something as small as 13 bytes -- a
    // single unchecked recv() here could read half a header and leave every
    // message after it misaligned.
    while (recv_all(chat_sock, &head, sizeof(struct MsgHeader)) == 1) {

        if (head.payload_len == 0) {
            if (head.type == MSG_SUCCESS)      printf("\r[Success]: Action confirmed.\n> ");
            else if (head.type == MSG_ERROR)   printf("\r[Error]: Action failed.\n> ");
            fflush(stdout);
            continue;
        }

        // recv_payload reads exactly head.payload_len bytes, checked against
        // a sane upper bound, and hands back a null-terminated buffer ready
        // to print.
        char *buffer = NULL;
        if (recv_payload(chat_sock, head.payload_len, &buffer) != 1) {
            printf("\nProtocol error (payload length %u). Disconnecting.\n", head.payload_len);
            break;
        }

        switch (head.type) {
        case MSG_BROADCAST:
            maybe_log_latency(head.timestamp_us);
            printf("\r[Broadcast]: %s\n> ", buffer);
            break;

        case MSG_PRIVATE: {
            maybe_log_latency(head.timestamp_us);
            // A private message should always start with a PrivatePayload
            // prefix naming the sender; anything shorter than that is
            // malformed and not safe to read further into.
            if (head.payload_len < sizeof(struct PrivatePayload)) {
                printf("\r[Private]: malformed message ignored.\n> ");
                break;
            }
            struct PrivatePayload *payload = (struct PrivatePayload *)buffer;
            char sender[32];
            set_name(sender, 32, payload->target_username);
            sender[31] = '\0';
            char *actual_msg = buffer + sizeof(struct PrivatePayload);
            printf("\r[Private from %s]: %s\n> ", sender, actual_msg);
            break;
        }

        case MSG_LIST_USERS:
            printf("\r[Active Users]:\n%s\n> ", buffer);
            break;

        case VIEW_HISTORY:
            printf("\r[Message History]:\n%s\n> ", buffer);
            break;

        default:
            printf("\r[Server type %d]: %s\n> ", head.type, buffer);
            break;
        }

        fflush(stdout);
        free(buffer);
    }

    printf("\nDisconnected from server.\n");
    running = false;
    exit(0);
    return NULL;
}

// ---------------------------------------------------------------------------
// Small helpers for reading menu input from stdin, using fgets consistently
// instead of mixing it with scanf -- mixing the two is a classic trap
// because scanf leaves the trailing newline sitting in the input buffer for
// the next read to trip over.
// ---------------------------------------------------------------------------
static bool read_line(char *buf, size_t size) {
    if (!fgets(buf, (int)size, stdin)) return false;
    buf[strcspn(buf, "\n")] = '\0';
    return true;
}

static bool read_int(int *out) {
    char line[64];
    if (!read_line(line, sizeof(line))) return false;
    char *end = NULL;
    long v = strtol(line, &end, 10);
    if (end == line) return false;      // nothing numeric was typed
    *out = (int)v;
    return true;
}

// ---------------------------------------------------------------------------
// Registration is a one-off request/reply, so it just opens its own
// connection to the discovery server, sends the request, waits for the
// answer, and closes -- no need to keep it around like the chat connection.
// ---------------------------------------------------------------------------
void register_with_dns(const char *user, const char *pass) {
    int dns_sock = socket(AF_INET, SOCK_STREAM, 0);
    if (dns_sock < 0) { perror("socket"); return; }

    struct sockaddr_in dns_addr;
    memset(&dns_addr, 0, sizeof(dns_addr));
    dns_addr.sin_family = AF_INET;
    dns_addr.sin_port = htons(DNS_PORT);
    inet_pton(AF_INET, server_ip, &dns_addr.sin_addr);

    if (connect(dns_sock, (struct sockaddr *)&dns_addr, sizeof(dns_addr)) < 0) {
        perror("Discovery server unreachable");
        close(dns_sock);
        return;
    }
    enable_nodelay(dns_sock);

    struct UserAuth auth;
    memset(&auth, 0, sizeof(struct UserAuth));
    set_name(auth.username, 32, user);
    set_name(auth.password, 32, pass);
    // The port has to go out in network byte order (see protocol.h) so the
    // discovery server can report it back correctly in its own logs.
    auth.port = htons(CHAT_PORT);

    send_msg(dns_sock, USER_REGISTER, now_us(), &auth, sizeof(struct UserAuth));

    // Default to "failed" before the reply even arrives, so if the
    // discovery server closes the connection without answering, this
    // reports failure instead of accidentally treating leftover/uninitialised
    // memory as a success.
    MsgHeader response;
    memset(&response, 0, sizeof(response));
    response.type = MSG_ERROR;

    if (recv_all(dns_sock, &response, sizeof(MsgHeader)) != 1) {
        printf("Registration failed: no response from discovery server.\n");
    } else if (response.type == MSG_SUCCESS) {
        printf("Registration successful.\n");
    } else {
        printf("Registration failed (username may already be taken).\n");
    }

    close(dns_sock);
}

int main(int argc, char **argv) {
    setvbuf(stdout, NULL, _IOLBF, 0);

    if (argc > 1) {
        strncpy(server_ip, argv[1], sizeof(server_ip) - 1);
        server_ip[sizeof(server_ip) - 1] = '\0';
    }

    chat_sock = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in chat_addr;
    memset(&chat_addr, 0, sizeof(chat_addr));
    chat_addr.sin_family = AF_INET;
    chat_addr.sin_port = htons(CHAT_PORT);
    inet_pton(AF_INET, server_ip, &chat_addr.sin_addr);

    if (connect(chat_sock, (struct sockaddr *)&chat_addr, sizeof(chat_addr)) < 0) {
        perror("Chat server unreachable");
        return -1;
    }
    enable_nodelay(chat_sock);   // see protocol.h: avoids delaying small chat messages

    char username[32], password[32];
    bool logged_in = false;

    // ---------------- Login / registration menu ----------------
    while (!logged_in) {
        printf("\n1. Login\n2. Register\n3. Exit\nChoice: ");
        fflush(stdout);
        int choice;
        if (!read_int(&choice)) break;
        if (choice == 3) { close(chat_sock); return 0; }
        if (choice != 1 && choice != 2) { printf("Invalid choice.\n"); continue; }

        printf("Username: "); fflush(stdout);
        if (!read_line(username, sizeof(username))) break;
        printf("Password: "); fflush(stdout);
        if (!read_line(password, sizeof(password))) break;

        if (choice == 2) {
            register_with_dns(username, password);
            continue;
        }

        struct UserAuth login_data;
        memset(&login_data, 0, sizeof(UserAuth));
        set_name(login_data.username, 32, username);
        set_name(login_data.password, 32, password);
        login_data.port = htons(CHAT_PORT);

        if (send_msg(chat_sock, USER_LOGIN, now_us(), &login_data, sizeof(UserAuth)) != 1) {
            printf("Connection to the chat server was lost.\n");
            return -1;
        }

        struct MsgHeader res;
        if (recv_all(chat_sock, &res, sizeof(MsgHeader)) != 1) {
            printf("Connection closed by the chat server.\n");
            return -1;
        }
        if (res.type == MSG_SUCCESS) logged_in = true;
        else printf("Login failed. Check your credentials, or the account may "
                    "already be logged in elsewhere.\n");
    }

    pthread_t recv_tid;
    pthread_create(&recv_tid, NULL, receive_handler, NULL);
    pthread_detach(recv_tid);

    char input[256];
    while (running) {
        printf("\n1. Broadcast\n2. Private Message\n3. Users Online\n4. History\n5. Logout\nChoice: ");
        fflush(stdout);
        int choice;
        if (!read_int(&choice)) break;

        switch (choice) {
        case 1: {  // Broadcast
            printf("Message: "); fflush(stdout);
            if (!read_line(input, sizeof(input))) { running = false; break; }
            send_msg(chat_sock, MSG_BROADCAST, now_us(), input, (uint32_t)strlen(input) + 1);
            break;
        }

        case 2: {  // Private
            char target[32];
            printf("Target username: "); fflush(stdout);
            if (!read_line(target, sizeof(target))) { running = false; break; }
            printf("Message: "); fflush(stdout);
            if (!read_line(input, sizeof(input))) { running = false; break; }

            struct PrivatePayload p;
            // set_name zero-fills the whole field before copying the name
            // in, so no leftover stack bytes go out on the wire in the
            // unused part of the field.
            memset(&p, 0, sizeof(p));
            set_name(p.target_username, 32, target);

            // The wire format for a private message is this prefix followed
            // immediately by the text, sent together as one message so the
            // server reads it as a single, consistently-sized unit.
            uint32_t msg_len = (uint32_t)strlen(input) + 1;
            uint32_t total   = (uint32_t)sizeof(p) + msg_len;
            char packet[sizeof(p) + sizeof(input)];
            memcpy(packet, &p, sizeof(p));
            memcpy(packet + sizeof(p), input, msg_len);
            send_msg(chat_sock, MSG_PRIVATE, now_us(), packet, total);
            break;
        }

        case 3:    // Users online
            send_status(chat_sock, MSG_LIST_USERS, now_us());
            break;

        case 4:    // History
            send_status(chat_sock, VIEW_HISTORY, now_us());
            break;

        case 5:    // Logout
            // Tell the server we're leaving, then shutdown() the socket
            // before close()ing it. shutdown() is what actually wakes up
            // the receive thread's blocked recv() call cleanly -- just
            // close()ing here while that thread is still using the same fd
            // would be a use-after-close race.
            send_status(chat_sock, USER_LOGOUT, now_us());
            running = false;
            shutdown(chat_sock, SHUT_RDWR);
            close(chat_sock);
            printf("Logged out.\n");
            return 0;

        default:
            printf("Invalid choice.\n");
            break;
        }
    }

    shutdown(chat_sock, SHUT_RDWR);
    close(chat_sock);
    return 0;
}
