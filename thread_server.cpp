// thread_server.cpp -- chat server, one pthread per client.
//
// Unlike the fork server, a new client here doesn't get a whole new process --
// just a new thread inside this one process. That's lighter weight, and it
// also means every thread can see and write to every other client's socket
// directly, since threads share the same memory and the same set of open
// file descriptors. No pipe-and-relay dance like the fork server needs.
//
// The price for that convenience is that the shared client table can now be
// read and written by several threads at the same time, so every access to
// it -- including the send() calls that deliver a message to another
// client's socket -- goes through one mutex. Skip that and you get classic
// races: e.g. one thread walking the table to broadcast while another is
// simultaneously clearing a slot out from under it.

#include "protocol.h"
#include <cstdio>
#include <sys/socket.h>
#include <unistd.h>
#include <cstdlib>
#include <cstring>
#include <csignal>
#include <pthread.h>
#include "history.c"
#include "monitor.c"

// One process, so a plain array works fine -- no mmap/shared-memory needed
// like the fork server uses. history.c reaches this table through the
// `allClients` pointer every server implementation provides.
static ClientNode client_table[MAX_CLIENTS];
ClientNode *allClients = client_table;

// ---------------------------------------------------------------------------
// Guards every read and write of the client table, and is held across the
// send() calls that deliver messages too.
//
// Holding the lock during send() means only one message can be "in flight"
// to a socket at a time across the whole server, which costs some
// throughput if a receiver's socket buffer happens to be full. It's worth
// it here: if the lock were released first, the thread that owns that
// client could close the socket and even have a brand-new client reuse the
// same fd number mid-send, and we'd end up writing someone else's message
// down the wrong connection.
// ---------------------------------------------------------------------------
static pthread_mutex_t clients_lock = PTHREAD_MUTEX_INITIALIZER;
static inline void lock_clients()   { pthread_mutex_lock(&clients_lock); }
static inline void unlock_clients() { pthread_mutex_unlock(&clients_lock); }

void init_shared_memory() {
  for (int i = 0; i < MAX_CLIENTS; i++) {
    client_table[i].active = false;
    client_table[i].authenticated = false;
    client_table[i].socket_fd = -1;
    memset(client_table[i].username, 0, sizeof(client_table[i].username));
  }
  printf("Client table initialised for %d slots.\n", MAX_CLIENTS);
}

// Caller must already hold clients_lock.
static void clear_slot_locked(int slot) {
  client_table[slot].active = false;
  client_table[slot].authenticated = false;
  client_table[slot].socket_fd = -1;
  memset(client_table[slot].username, 0, sizeof(client_table[slot].username));
}

// ---------------------------------------------------------------------------
// Delivers a message to every logged-in client except the sender.
// ---------------------------------------------------------------------------
int broadcast(const char *content, uint32_t len, int sender_index, uint64_t timestamp_us) {
  int delivered = 0;
  lock_clients();
  for (int i = 0; i < MAX_CLIENTS; i++) {
    // `active` alone isn't enough -- it's set the moment accept() returns,
    // before login finishes, so a connected-but-not-yet-logged-in client
    // would otherwise get other people's messages under a blank username.
    if (!client_table[i].active || !client_table[i].authenticated) continue;
    if (i == sender_index) continue;

    if (send_msg(client_table[i].socket_fd, MSG_BROADCAST, timestamp_us, content, len) == 1) {
      delivered++;
      update_history(sender_index, i, content);
    }
  }
  unlock_clients();
  printf("Broadcast from slot %d delivered to %d client(s).\n", sender_index, delivered);
  return 1;
}

void send_user_list(int client_fd) {
  char user_list[MAX_CLIENTS * 33 + 1] = {0};
  size_t used = 0;

  lock_clients();
  for (int i = 0; i < MAX_CLIENTS; i++) {
    if (client_table[i].active && client_table[i].authenticated) {
      int n = snprintf(user_list + used, sizeof(user_list) - used, "%s\n",
                       client_table[i].username);
      if (n > 0) used += (size_t)n;
    }
  }
  unlock_clients();

  send_msg(client_fd, MSG_LIST_USERS, 0, user_list, (uint32_t)used + 1);
}

// ---------------------------------------------------------------------------
// Handles one login attempt.  1 = success, 0 = rejected (client may retry),
// -1 = connection is gone.
//
// This function never closes client_fd -- ownership of the descriptor stays
// with client_thread_routine() below, the only place that closes it, so two
// pieces of code can't race to close (and potentially double-close) the
// same fd.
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

  // Check the username/password against the discovery server, which owns
  // the account database, over its own short-lived connection.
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

  // Credentials are valid. Claim the slot, but first check no other thread
  // already logged this same username in elsewhere -- done under the lock
  // so two threads can't both pass the check for the same username at once.
  int result = 1;
  lock_clients();
  for (int i = 0; i < MAX_CLIENTS; i++) {
    if (i == client_index) continue;
    if (!client_table[i].active || !client_table[i].authenticated) continue;
    if (strncmp(client_table[i].username, auth_info.username, 31) == 0) {
      printf("Login for '%s' rejected: already logged in at slot %d.\n",
             auth_info.username, i);
      result = 0;
      break;
    }
  }
  if (result == 1) {
    set_name(client_table[client_index].username, 32, auth_info.username);
    client_table[client_index].username[31] = '\0';
    client_table[client_index].authenticated = true;
  }
  unlock_clients();
  return result;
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
    send_user_list(client_fd);
    break;

  case MSG_PRIVATE: {
    // The payload should be a PrivatePayload prefix (who it's for) followed
    // by the text; anything shorter than the prefix is malformed.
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
    lock_clients();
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
    unlock_clients();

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

// The whole life of one client's thread: log in (retrying on a wrong
// password), then keep serving requests until they disconnect.
void handle_client(int client_fd, int client_index) {
  int loggedin = handle_user_login(client_fd, client_index);

  // A wrong password isn't fatal to the connection -- the client's menu
  // loop will just try logging in again on the same socket, so keep looping
  // here until either login succeeds or the connection itself dies.
  while (loggedin == 0) {
    if (send_status(client_fd, MSG_ERROR, 0) != 1) return;
    loggedin = handle_user_login(client_fd, client_index);
  }
  if (loggedin < 0) return;

  printf("User '%s' logged in successfully (slot %d).\n",
         client_table[client_index].username, client_index);
  send_status(client_fd, MSG_SUCCESS, 0);

  while (handle_client_once(client_fd, client_index) == 0) { }
}

struct ThreadArgs { int socket_fd; int slot; };

void *client_thread_routine(void *arg) {
  ThreadArgs *args = (ThreadArgs *)arg;
  int socket_fd = args->socket_fd;
  int slot = args->slot;
  free(args);

  handle_client(socket_fd, slot);

  // This thread is the sole owner of both the socket and the slot from here
  // on, so it's the one place both get released.
  lock_clients();
  clear_slot_locked(slot);
  unlock_clients();
  close(socket_fd);
  printf("Slot %d released.\n", slot);
  return NULL;
}

int main() {
  // stdout is block-buffered once redirected to a file; line-buffering it
  // keeps the log readable right up to the moment the process dies, instead
  // of losing whatever was still sitting in the buffer.
  setvbuf(stdout, NULL, _IOLBF, 0);

  // Without this, the first send() to a client that has already vanished
  // raises SIGPIPE, and the default handler for that signal kills the whole
  // process -- one disappearing client during a broadcast would take the
  // entire server down with it.
  signal(SIGPIPE, SIG_IGN);

  start_monitor("thread");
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
    perror("bind failed");
    exit(EXIT_FAILURE);
  }
  listen(server_fd, MAX_CLIENTS);
  printf("Thread-based server running on port %d...\n", CHAT_PORT);

  while (true) {
    // accept() blocks here until a new client connects -- that's fine in
    // this server because handling an existing client never happens on this
    // thread; each one gets its own thread below, so this loop's only job
    // is to keep accepting.
    struct sockaddr_in client_addr;
    socklen_t addrlen = sizeof(client_addr);
    int new_socket = accept(server_fd, (struct sockaddr *)&client_addr, &addrlen);
    if (new_socket < 0) {
      if (errno == EINTR) continue;
      perror("accept failed");
      continue;
    }
    enable_nodelay(new_socket);   // see protocol.h: avoids delaying small chat messages

    int slot = -1;
    lock_clients();
    for (int i = 0; i < MAX_CLIENTS; i++) {
      if (!client_table[i].active) { slot = i; break; }
    }
    if (slot != -1) {
      client_table[slot].socket_fd = new_socket;
      client_table[slot].address = client_addr;
      client_table[slot].active = true;
      client_table[slot].authenticated = false;
      memset(client_table[slot].username, 0, sizeof(client_table[slot].username));
    }
    unlock_clients();

    if (slot == -1) {
      printf("Server full — rejecting connection.\n");
      close(new_socket);
      continue;
    }

    // Handed off by pointer since pthread_create only accepts one void*
    // argument; the new thread frees this as soon as it's read the fields.
    ThreadArgs *args = (ThreadArgs *)malloc(sizeof(ThreadArgs));
    if (!args) {
      lock_clients(); clear_slot_locked(slot); unlock_clients();
      close(new_socket);
      continue;
    }
    args->socket_fd = new_socket;
    args->slot = slot;

    pthread_t tid;
    if (pthread_create(&tid, NULL, client_thread_routine, args) != 0) {
      perror("pthread_create failed");
      lock_clients(); clear_slot_locked(slot); unlock_clients();
      close(new_socket);
      free(args);
    } else {
      // Detached because nothing ever calls pthread_join() on a client
      // thread -- it cleans up entirely after itself when the client
      // disconnects, so there's no need to keep it joinable.
      pthread_detach(tid);
      printf("Client connected to slot %d (thread %lu)\n", slot, (unsigned long)tid);
    }
  }
  return 0;
}
