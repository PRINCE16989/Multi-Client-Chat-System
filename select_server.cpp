// select_server.cpp -- chat server built around select(), a single thread
// and a single process.
//
// The problem select() solves: this server is talking to up to MAX_CLIENTS
// sockets at once, but it's just one thread, so it can't sit blocked in
// recv() on any one of them -- it would freeze every other client while it
// waited. select() lets it instead ask the kernel "wake me up when any of
// these sockets actually has something to read", block on that one call,
// and then only touch the sockets that are actually ready. Everything below
// runs one request at a time, in the same thread, so unlike the fork and
// thread servers there's no shared client table to protect with a lock --
// nothing here ever runs concurrently with anything else.
//
// The trade-off for that simplicity: because it's single-threaded, nothing
// in this file is allowed to block for long, or it stalls every other
// client. handle_user_login() breaks that rule on purpose -- it makes a
// blocking connection to the discovery server to check credentials, so a
// slow discovery server here stalls the whole chat server, not just the one
// client logging in. The fork and thread servers don't have this problem
// because that blocking call happens on its own process/thread. Fixing it
// properly here would mean turning login into a state machine spread across
// multiple select() iterations, which felt like overkill for what this
// project needed.

#include "protocol.h"
#include <cstdio>
#include <sys/socket.h>
#include <sys/select.h>
#include <unistd.h>
#include <cstdlib>
#include <cstring>
#include <csignal>
#include "history.c"
#include "monitor.c"

// One process, one thread -- a plain array is enough, no shared memory
// needed like in the fork server. history.c reaches this table through the
// `allClients` pointer that every server implementation provides.
static ClientNode client_table[MAX_CLIENTS];
ClientNode *allClients = client_table;

void init_shared_memory() {
  for (int i = 0; i < MAX_CLIENTS; i++) {
    client_table[i].active = false;
    client_table[i].authenticated = false;
    client_table[i].socket_fd = -1;
    memset(client_table[i].username, 0, sizeof(client_table[i].username));
  }
  printf("Client table initialised for %d slots.\n", MAX_CLIENTS);
}

static void clear_slot(int slot) {
  client_table[slot].active = false;
  client_table[slot].authenticated = false;
  client_table[slot].socket_fd = -1;
  memset(client_table[slot].username, 0, sizeof(client_table[slot].username));
}

// The one place a client's socket gets closed and its slot freed.
static void drop_client(int slot) {
  if (client_table[slot].socket_fd >= 0) close(client_table[slot].socket_fd);
  printf("Slot %d released ('%s').\n", slot,
         client_table[slot].username[0] ? client_table[slot].username : "unauthenticated");
  clear_slot(slot);
}

// ---------------------------------------------------------------------------
// Sends a message to every logged-in client except the sender.
// ---------------------------------------------------------------------------
int broadcast(const char *content, uint32_t len, int sender_index, uint64_t timestamp_us) {
  int delivered = 0;
  for (int i = 0; i < MAX_CLIENTS; i++) {
    // `active` alone isn't enough here -- it's true from the moment
    // accept() returns, before login has finished, so a connected-but-not-
    // logged-in client would otherwise receive other people's messages
    // under a blank username.
    if (!client_table[i].active || !client_table[i].authenticated) continue;
    if (i == sender_index) continue;

    if (send_msg(client_table[i].socket_fd, MSG_BROADCAST, timestamp_us, content, len) == 1) {
      delivered++;
      update_history(sender_index, i, content);
    }
  }
  printf("Broadcast from slot %d delivered to %d client(s).\n", sender_index, delivered);
  return 1;
}

void send_user_list(int client_fd) {
  char user_list[MAX_CLIENTS * 33 + 1] = {0};
  size_t used = 0;
  for (int i = 0; i < MAX_CLIENTS; i++) {
    if (client_table[i].active && client_table[i].authenticated) {
      int n = snprintf(user_list + used, sizeof(user_list) - used, "%s\n",
                       client_table[i].username);
      if (n > 0) used += (size_t)n;
    }
  }
  send_msg(client_fd, MSG_LIST_USERS, 0, user_list, (uint32_t)used + 1);
}

// ---------------------------------------------------------------------------
// Handles one login attempt.  1 = success, 0 = rejected (client may retry),
// -1 = connection is gone.
//
// This function never closes client_fd itself, on any path -- drop_client()
// in the main loop is the only place that happens, so there's exactly one
// owner of that decision instead of two pieces of code racing to close the
// same descriptor.
// ---------------------------------------------------------------------------
int handle_user_login(int client_fd, int client_index) {
  MsgHeader header;
  if (recv_all(client_fd, &header, sizeof(MsgHeader)) != 1) return -1;
  if (header.type == USER_LOGOUT) return -1;
  if (header.type != USER_LOGIN) {
    printf("Slot %d: expected USER_LOGIN, got type %d. Dropping.\n",
           client_index, header.type);
    return -1;
  }

  UserAuth auth_info;
  if (recv_all(client_fd, &auth_info, sizeof(UserAuth)) != 1) return -1;
  ensure_terminated(auth_info.username, sizeof(auth_info.username));
  ensure_terminated(auth_info.password, sizeof(auth_info.password));

  printf("Login attempt for '%s' from %s\n", auth_info.username,
         inet_ntoa(client_table[client_index].address.sin_addr));

  // Ask the discovery server whether this username/password pair is valid.
  // This is the blocking call described in the file banner above.
  int dns_sock = socket(AF_INET, SOCK_STREAM, 0);
  if (dns_sock < 0) { perror("DNS socket"); return 0; }

  struct sockaddr_in dns_addr;
  memset(&dns_addr, 0, sizeof(dns_addr));
  dns_addr.sin_family = AF_INET;
  dns_addr.sin_port = htons(DNS_PORT);
  inet_pton(AF_INET, "127.0.0.1", &dns_addr.sin_addr);

  if (connect(dns_sock, (struct sockaddr *)&dns_addr, sizeof(dns_addr)) < 0) {
    perror("DNS connection failed");
    close(dns_sock);
    return 0;
  }

  enable_nodelay(dns_sock);
  send_msg(dns_sock, USER_LOGIN, 0, &auth_info, sizeof(UserAuth));

  MsgHeader dns_response;
  int r = recv_all(dns_sock, &dns_response, sizeof(MsgHeader));
  close(dns_sock);
  if (r != 1) {
    printf("No response from discovery server.\n");
    return 0;
  }
  if (dns_response.type != MSG_SUCCESS) {
    printf("Login for '%s' failed: invalid credentials.\n", auth_info.username);
    return 0;
  }

  // Credentials are valid -- now make sure the same account isn't already
  // logged in from a different slot before letting this one in too.
  for (int i = 0; i < MAX_CLIENTS; i++) {
    if (i == client_index) continue;
    if (!client_table[i].active || !client_table[i].authenticated) continue;
    if (strncmp(client_table[i].username, auth_info.username, 31) == 0) {
      printf("Login for '%s' rejected: already logged in at slot %d.\n",
             auth_info.username, i);
      return 0;
    }
  }

  set_name(client_table[client_index].username, 32, auth_info.username);
  client_table[client_index].username[31] = '\0';
  client_table[client_index].authenticated = true;
  return 1;
}

// ---------------------------------------------------------------------------
// Handles one request from an already-logged-in client.
// 0 = handled, keep going,  -1 = client gone.
// ---------------------------------------------------------------------------
int handle_client_once(int client_fd, int client_index) {
  MsgHeader header;
  if (recv_all(client_fd, &header, sizeof(MsgHeader)) != 1) {
    printf("Client '%s' disconnected.\n", client_table[client_index].username);
    return -1;
  }
  if (header.type == USER_LOGOUT) {
    printf("Client '%s' logged out.\n", client_table[client_index].username);
    return -1;
  }

  char *buffer = NULL;
  if (recv_payload(client_fd, header.payload_len, &buffer) != 1) {
    printf("Slot %d: bad or truncated payload (len=%u). Dropping.\n",
           client_index, header.payload_len);
    return -1;
  }

  switch (header.type) {
  case MSG_BROADCAST: {
    if (buffer == NULL) { send_status(client_fd, MSG_ERROR, header.timestamp_us); break; }
    printf("Broadcast from '%s': %s\n", client_table[client_index].username, buffer);
    broadcast(buffer, header.payload_len, client_index, header.timestamp_us);
    send_status(client_fd, MSG_SUCCESS, header.timestamp_us);
    break;
  }

  case MSG_LIST_USERS:
    printf("User list requested by '%s'\n", client_table[client_index].username);
    send_user_list(client_fd);
    break;

  case MSG_PRIVATE: {
    if (buffer == NULL || header.payload_len < sizeof(struct PrivatePayload)) {
      send_status(client_fd, MSG_ERROR, header.timestamp_us);
      break;
    }
    struct PrivatePayload *payload = (struct PrivatePayload *)buffer;
    char target[32];
    set_name(target, 32, payload->target_username);
    target[31] = '\0';

    char *actual_msg = buffer + sizeof(struct PrivatePayload);
    uint32_t msg_len = header.payload_len - sizeof(struct PrivatePayload);


    int found = 0;
    for (int i = 0; i < MAX_CLIENTS; i++) {
      if (!client_table[i].active || !client_table[i].authenticated) continue;
      if (strncmp(client_table[i].username, target, 31) != 0) continue;

      int fd = client_table[i].socket_fd;
      // send_private wraps the message with a prefix naming the sender and
      // sends it all as one write (see protocol.h).
      if (send_private(fd, client_table[client_index].username,
                       actual_msg, msg_len, header.timestamp_us) == 1) {
        found = 1;
        update_history(client_index, i, actual_msg);
      }
      break;
    }

    if (found) {
      printf("Private message '%s' -> '%s' delivered.\n",
             client_table[client_index].username, target);
      send_status(client_fd, MSG_SUCCESS, header.timestamp_us);
    } else {
      printf("Private target '%s' not found or offline.\n", target);
      send_status(client_fd, MSG_ERROR, header.timestamp_us);
    }
    break;
  }

  case VIEW_HISTORY:
    send_message_history(client_fd, client_index);
    break;

  default:
    printf("Unknown message type %d from '%s'\n", header.type,
           client_table[client_index].username);
    send_status(client_fd, MSG_ERROR, header.timestamp_us);
    break;
  }

  free(buffer);
  return 0;
}

int main() {
  // stdout is block-buffered once redirected to a file; line-buffering it
  // means the log stays readable up to the moment the process dies, instead
  // of losing the last chunk that was still sitting in the buffer.
  setvbuf(stdout, NULL, _IOLBF, 0);

  signal(SIGPIPE, SIG_IGN);

  start_monitor("select");
  init_shared_memory();

  int server_fd = socket(AF_INET, SOCK_STREAM, 0);
  int opt = 1;
  setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

  struct sockaddr_in address;
  memset(&address, 0, sizeof(address));
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = INADDR_ANY;
  address.sin_port = htons(CHAT_PORT);

  if (bind(server_fd, (struct sockaddr *)&address, sizeof(address)) < 0) {
    perror("Bind failed");
    exit(EXIT_FAILURE);
  }
  listen(server_fd, MAX_CLIENTS);

  printf("Chat server running on port %d using select()...\n", CHAT_PORT);

  while (true) {
    // Rebuild the set of "sockets I care about" fresh every time round the
    // loop: the listening socket (for new connections) plus every currently
    // active client. select() then blocks until at least one of them has
    // data waiting, and on return has mutated read_fds to say which ones.
    fd_set read_fds;
    FD_ZERO(&read_fds);
    FD_SET(server_fd, &read_fds);
    int max_fd = server_fd;

    for (int i = 0; i < MAX_CLIENTS; i++) {
      if (!client_table[i].active) continue;
      int sd = client_table[i].socket_fd;
      if (sd < 0 || sd >= FD_SETSIZE) continue;   // FD_SET has a hard upper limit on fd numbers
      FD_SET(sd, &read_fds);
      if (sd > max_fd) max_fd = sd;
    }

    int activity = select(max_fd + 1, &read_fds, NULL, NULL, NULL);
    if (activity < 0) {
      if (errno == EINTR) continue;   // interrupted by a signal, not a real error
      perror("select error");
      continue;
    }

    // ---------------- A new connection is waiting ----------------
    if (FD_ISSET(server_fd, &read_fds)) {
      struct sockaddr_in client_addr;
      socklen_t addrlen = sizeof(client_addr);
      int new_socket = accept(server_fd, (struct sockaddr *)&client_addr, &addrlen);

      if (new_socket >= 0) {
        enable_nodelay(new_socket);   // see protocol.h: avoids delaying small chat messages
        int slot = -1;
        for (int i = 0; i < MAX_CLIENTS; i++) {
          if (!client_table[i].active) { slot = i; break; }
        }

        if (slot != -1 && new_socket < FD_SETSIZE) {
          client_table[slot].socket_fd = new_socket;
          client_table[slot].address = client_addr;
          // active = this slot is claimed and its fd should be watched by
          // select() from now on. authenticated stays false until login
          // completes; the loop below uses that flag to decide whether to
          // keep running the login handshake or treat traffic as a normal
          // request.
          client_table[slot].active = true;
          client_table[slot].authenticated = false;
          memset(client_table[slot].username, 0, sizeof(client_table[slot].username));
          printf("New connection assigned to slot %d\n", slot);
        } else {
          printf("Server full (or fd out of select range) — rejecting.\n");
          close(new_socket);
        }
      }
    }

    // ---------------- Existing clients that have data waiting ----------------
    for (int i = 0; i < MAX_CLIENTS; i++) {
      if (!client_table[i].active) continue;
      int sd = client_table[i].socket_fd;
      if (sd < 0 || !FD_ISSET(sd, &read_fds)) continue;

      if (!client_table[i].authenticated) {
        int login_result = handle_user_login(sd, i);
        if (login_result == 1) {
          printf("User '%s' logged in successfully (slot %d).\n", client_table[i].username, i);
          send_status(sd, MSG_SUCCESS, 0);
        } else if (login_result == 0) {
          // Wrong password: tell the client and leave the connection open --
          // its menu loop will just try logging in again on the same socket.
          send_status(sd, MSG_ERROR, 0);
        } else {
          drop_client(i);
        }
      } else {
        if (handle_client_once(sd, i) != 0) drop_client(i);
      }
    }
  }
  return 0;
}
