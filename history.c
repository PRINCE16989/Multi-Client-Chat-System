#ifndef HISTORY_C
#define HISTORY_C

// ============================================================================
// history.c — persistent message history.
//
// Storage is a tab-separated file, one line per delivery:
//     sender_name \t receiver_name \t ISO-8601-timestamp \t message \n
//
// Keying by username rather than by slot index is deliberate: slots are
// recycled between users, so a slot-keyed store would show one user another
// user's conversations after a reconnect.
//
// This file is #included into each server after protocol.h, so it can use
// MsgHeader, allClients and the send helpers.
// ============================================================================

#include <string.h>
#include <stdio.h>
#include <stdlib.h>
#include <stdbool.h>
#include <stdint.h>
#include <time.h>
#include <fcntl.h>
#include <unistd.h>

#define HISTORY_FILE "history.dat"

// Longest single message we will persist. PipeMsg::content is 512 bytes, so
// this covers the worst case with room to spare.
#define HIST_MAX_MSG 1024

void persist_message_to_file(int sender_index, int receiver_index, const char *message);

// Called once per delivery (so a broadcast to N users produces N lines, which
// is what lets each participant see their own copy of the conversation).
void update_history(int sender_index, int receiver_index, const char *message) {
    if (!message) return;
    persist_message_to_file(sender_index, receiver_index, message);
}

// ---------------------------------------------------------------------------
// Append one record.
//
// FIX: the original used fopen("a") + fprintf + fclose. With the fork server,
// several processes append concurrently and stdio may flush a partial line,
// interleaving two records and corrupting both. Building the whole line in
// memory and issuing a single write() to an O_APPEND descriptor makes each
// record atomic.
// ---------------------------------------------------------------------------
void persist_message_to_file(int sender_index, int receiver_index, const char *message) {
    if (sender_index < 0 || sender_index >= MAX_CLIENTS) return;
    if (receiver_index < 0 || receiver_index >= MAX_CLIENTS) return;

    // Flatten the message onto one line: the file format is line-based and
    // tab-delimited, so embedded newlines/tabs would corrupt parsing.
    char safe_msg[HIST_MAX_MSG];
    size_t si = 0;
    for (size_t i = 0; message[i] != '\0' && si < sizeof(safe_msg) - 1; i++) {
        char c = message[i];
        safe_msg[si++] = (c == '\n' || c == '\r' || c == '\t') ? ' ' : c;
    }
    safe_msg[si] = '\0';

    char tbuf[64];
    time_t now = time(NULL);
    struct tm tm_buf;
    localtime_r(&now, &tm_buf);
    strftime(tbuf, sizeof(tbuf), "%Y-%m-%dT%H:%M:%S", &tm_buf);

    // Copy the usernames locally first. In the fork/thread servers another
    // context can release the slot while we are formatting.
    char sname[32], rname[32];
    set_name(sname, sizeof(sname), allClients[sender_index].username);
    set_name(rname, sizeof(rname), allClients[receiver_index].username);
    if (sname[0] == '\0') strcpy(sname, "(unknown)");
    if (rname[0] == '\0') strcpy(rname, "(unknown)");

    char line[HIST_MAX_MSG + 256];
    int n = snprintf(line, sizeof(line), "%s\t%s\t%s\t%s\n",
                     sname, rname, tbuf, safe_msg);
    if (n <= 0) return;
    if (n > (int)sizeof(line)) n = (int)sizeof(line);   // snprintf truncated

    int fd = open(HISTORY_FILE, O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (fd < 0) return;
    ssize_t written = write(fd, line, (size_t)n);
    (void)written;
    close(fd);
}

// ---------------------------------------------------------------------------
// Read the file back, keep only the lines involving this user, and send the
// formatted result.
// ---------------------------------------------------------------------------
void send_history(int client_fd, int client_index) {
    char me[32];
    set_name(me, sizeof(me), allClients[client_index].username);

    size_t buf_cap = 4096;
    size_t buf_len = 0;
    char *hist_buffer = (char *)malloc(buf_cap);
    if (!hist_buffer) {
        send_status(client_fd, MSG_ERROR, 0);
        return;
    }
    hist_buffer[0] = '\0';

    FILE *f = fopen(HISTORY_FILE, "r");
    if (f) {
        char line[HIST_MAX_MSG + 256];
        while (fgets(line, sizeof(line), f)) {
            char *copy = strdup(line);
            if (!copy) continue;

            // Format: sender \t receiver \t timestamp \t message \n
            char *saveptr = NULL;
            char *sname = strtok_r(copy, "\t", &saveptr);
            char *rname = sname ? strtok_r(NULL, "\t", &saveptr) : NULL;
            char *ts    = rname ? strtok_r(NULL, "\t", &saveptr) : NULL;
            char *msg   = ts    ? strtok_r(NULL, "\n", &saveptr) : NULL;
            if (!ts) { free(copy); continue; }   // malformed line, skip
            if (!msg) msg = (char *)"";

            char entry[HIST_MAX_MSG + 256];
            if (strcmp(sname, me) == 0) {
                snprintf(entry, sizeof(entry),
                         "{\n\ttime: %s\n\tSent to %s\n\tmessage: %s\n}\n", ts, rname, msg);
            } else if (strcmp(rname, me) == 0) {
                snprintf(entry, sizeof(entry),
                         "{\n\ttime: %s\n\tReceived from %s\n\tmessage: %s\n}\n", ts, sname, msg);
            } else {
                free(copy);
                continue;   // not our conversation
            }

            size_t entry_len = strlen(entry);
            if (buf_len + entry_len + 1 > buf_cap) {
                while (buf_len + entry_len + 1 > buf_cap) buf_cap *= 2;
                char *tmp = (char *)realloc(hist_buffer, buf_cap);
                // FIX: on realloc failure the original leaked `copy` and left
                // hist_buffer in a half-updated state.
                if (!tmp) { free(copy); break; }
                hist_buffer = tmp;
            }
            memcpy(hist_buffer + buf_len, entry, entry_len);
            buf_len += entry_len;
            hist_buffer[buf_len] = '\0';
            free(copy);
        }
        fclose(f);
    }

    if (buf_len == 0) {
        const char *none = "No history available\n";
        // Reuse the existing allocation instead of free+strdup: buf_cap is
        // already 4096, comfortably larger than this string.
        strcpy(hist_buffer, none);
        buf_len = strlen(none);
    }

    // The history reply can exceed MAX_PAYLOAD, and the client refuses
    // oversized payloads, so truncate rather than send something unreadable.
    if (buf_len + 1 > MAX_PAYLOAD) {
        buf_len = MAX_PAYLOAD - 1;
        hist_buffer[buf_len] = '\0';
    }

    send_msg(client_fd, VIEW_HISTORY, 0, hist_buffer, (uint32_t)buf_len + 1);
    free(hist_buffer);
}

// Name the servers call.
void send_message_history(int client_fd, int client_index) {
    send_history(client_fd, client_index);
}

#endif // HISTORY_C
