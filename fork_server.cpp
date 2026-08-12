// fork_server.cpp -- chat server, one OS process per client.
//
// The overall shape: the parent process's only jobs are accepting new TCP
// connections and forking a child to handle each one. Every child then owns
// one client's socket and spends its life reading requests from it. But a
// child can't just write straight to some other client's socket to deliver
// a broadcast, because fork() only gives a child the file descriptors that
// existed at the moment it was created -- a child forked five minutes ago
// has never even heard of a client who connected one minute ago.
//
// So instead every child sends what it wants delivered through a pipe back
// to the parent, and the parent is the only process that ever writes to a
// client's socket. That makes the parent a little message relay sitting in
// the middle: "child says broadcast this" -> "parent writes it to everyone
// else's socket". This is also why the client table has to live in memory
// that's shared between the parent and every child (via mmap), instead of
// each process just keeping its own copy -- they're all looking at the same
// list of who's connected and what their username is, protected by one
// mutex so two processes never edit it at the same time.

#include "protocol.h"
#include "history.c"
#include "monitor.c"
#include <cstdio>
#include <sys/socket.h>
#include <sys/select.h>
#include <sys/wait.h>
#include <unistd.h>
#include <cstdlib>
#include <fcntl.h>
#include <cstring>
#include <csignal>
#include <cstddef>
#include <climits>
#include <pthread.h>
#include <sys/mman.h>

// The kernel guarantees a write to a pipe smaller than PIPE_BUF either lands
// whole or not at all, even if several processes are writing at once. Since
// every child writes PipeMsg structs into the same pipe concurrently, this
// makes sure we never end up with two children's messages interleaved into
// one unreadable mess.
static_assert(sizeof(PipeMsg) <= PIPE_BUF, "PipeMsg too large for atomic pipe writes");

// ---------------------------------------------------------------------------
// State shared between the parent and every forked child.
// ---------------------------------------------------------------------------
struct SharedState {
  pthread_mutex_t lock;             // shared across processes; guards `clients`
  ClientNode      clients[MAX_CLIENTS];
};

static SharedState *shared = NULL;
ClientNode *allClients = NULL;      // points at shared->clients (history.c reads through this)

static inline void lock_clients()   { pthread_mutex_lock(&shared->lock); }
static inline void unlock_clients() { pthread_mutex_unlock(&shared->lock); }

void init_shared_memory() {
  // mmap with MAP_SHARED|MAP_ANONYMOUS gives us a block of memory that isn't
  // backed by a file, but is still visible to every process that maps it --
  // which every child inherits automatically across fork(). That's what
  // lets the parent and all its children read and write the same client
  // table instead of each getting their own private copy.
  shared = (SharedState *)mmap(NULL, sizeof(SharedState), PROT_READ | PROT_WRITE,
                               MAP_SHARED | MAP_ANONYMOUS, -1, 0);
  if (shared == MAP_FAILED) {
    perror("mmap failed");
    exit(EXIT_FAILURE);
  }

  // An ordinary pthread mutex only works within one process. This one is
  // explicitly marked PTHREAD_PROCESS_SHARED and lives inside the mapping
  // above, so it works across process boundaries too -- without it, two
  // children could both notice a slot looks free at the same instant and
  // both claim it for a different client.
  pthread_mutexattr_t attr;
  pthread_mutexattr_init(&attr);
  pthread_mutexattr_setpshared(&attr, PTHREAD_PROCESS_SHARED);
  pthread_mutex_init(&shared->lock, &attr);
  pthread_mutexattr_destroy(&attr);

  allClients = shared->clients;
  for (int i = 0; i < MAX_CLIENTS; i++) {
    allClients[i].active = false;
    allClients[i].authenticated = false;
    allClients[i].socket_fd = -1;
    memset(allClients[i].username, 0, sizeof(allClients[i].username));
  }
  printf("Shared memory initialised for %d client slots.\n", MAX_CLIENTS);
}

// Resets a slot to "empty" once its client is gone, so the next person to
// connect doesn't inherit the previous occupant's username or a stale fd.
static void clear_slot_locked(int slot) {
  allClients[slot].active = false;
  allClients[slot].authenticated = false;
  allClients[slot].socket_fd = -1;
  memset(allClients[slot].username, 0, sizeof(allClients[slot].username));
}

// ---------------------------------------------------------------------------
// Every child eventually exits when its client disconnects, and a process
// that exits becomes a "zombie" until someone calls wait() on it and collects
// its exit status. This handler runs whenever a child dies (SIGCHLD) and
// reaps it immediately so zombies don't pile up. It's also how monitor.c is
// able to report this server's total CPU usage -- getrusage(RUSAGE_CHILDREN)
// only counts children that have actually been waited for.
// ---------------------------------------------------------------------------
static void sigchld_handler(int) {
  int saved_errno = errno;
  while (waitpid(-1, NULL, WNOHANG) > 0) { }
  errno = saved_errno;
}

// ---------------------------------------------------------------------------
// This one can just reply directly on the requester's own socket -- no need
// to go through the parent relay, since the child already owns this fd.
// ---------------------------------------------------------------------------
void send_user_list(int client_fd) {
  char user_list[MAX_CLIENTS * 33 + 1] = {0};
  size_t used = 0;

  lock_clients();
  for (int i = 0; i < MAX_CLIENTS; i++) {
    // Only fully logged-in users belong on this list -- a slot can be
    // `active` (someone connected) without being `authenticated` (actually
    // logged in) yet, and that client has no real username to show.
    if (allClients[i].active && allClients[i].authenticated) {
      int n = snprintf(user_list + used, sizeof(user_list) - used, "%s\n",
                       allClients[i].username);
      if (n > 0) used += (size_t)n;
    }
  }
  unlock_clients();

  send_msg(client_fd, MSG_LIST_USERS, 0, user_list, (uint32_t)used + 1);
}

// ---------------------------------------------------------------------------
// Handles one login attempt for the client in this slot.
//
// The return value is three-way on purpose, because "wrong password" and
// "connection is gone" need very different responses from the caller: a
// wrong password is something the user can retry on the same connection, but
// a dead socket means there's nothing left to retry on.
//    1 = logged in
//    0 = rejected, connection still usable (client may try again)
//   -1 = connection closed or protocol error, give up on this client
// ---------------------------------------------------------------------------
int handle_user_login(int client_fd, int client_index) {
  printf("Handling login for client at slot %d...\n", client_index);

  MsgHeader header;
  if (recv_all(client_fd, &header, sizeof(MsgHeader)) != 1) return -1;

  if (header.type == USER_LOGOUT) return -1;      // client gave up before logging in
  if (header.type != USER_LOGIN) {
    // Any other message here means the client and server have gotten out of
    // sync about what should be sent next -- safest thing is to disconnect
    // rather than try to guess what to do with it.
    printf("Slot %d: expected USER_LOGIN, got type %d. Dropping.\n",
           client_index, header.type);
    return -1;
  }

  UserAuth auth_info;
  if (recv_all(client_fd, &auth_info, sizeof(UserAuth)) != 1) return -1;
  ensure_terminated(auth_info.username, sizeof(auth_info.username));
  ensure_terminated(auth_info.password, sizeof(auth_info.password));

  // This server doesn't keep its own list of accounts -- it asks the
  // discovery server, which owns the username/password database, over a
  // fresh short-lived connection just for this one check.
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
  printf("Awaiting DNS response for user '%s'...\n", auth_info.username);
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

  // Credentials check out. Before actually letting them in, make sure this
  // same username isn't already logged in from another connection -- one
  // account being active in two slots at once would confuse private
  // messaging (which slot is "them"?).
  int result = 1;
  lock_clients();
  for (int i = 0; i < MAX_CLIENTS; i++) {
    if (i == client_index) continue;                       // that's our own slot, not a duplicate
    if (!allClients[i].active || !allClients[i].authenticated) continue;
    if (strncmp(allClients[i].username, auth_info.username, 31) == 0) {
      printf("Login for '%s' rejected: already logged in at slot %d.\n",
             auth_info.username, i);
      result = 0;
      break;
    }
  }
  if (result == 1) {
    set_name(allClients[client_index].username, 32, auth_info.username);
    allClients[client_index].username[31] = '\0';
    allClients[client_index].active = true;
    allClients[client_index].authenticated = true;
  }
  unlock_clients();

  return result;
}

// ---------------------------------------------------------------------------
// Reads and handles exactly one request from an already-logged-in client.
//   0 = handled, keep going,  -1 = client disconnected or sent garbage
// ---------------------------------------------------------------------------
int handle_client_once(int client_fd, int client_index, int pipe_write_fd) {
  MsgHeader header;
  if (recv_all(client_fd, &header, sizeof(MsgHeader)) != 1) {
    printf("Client '%s' disconnected.\n", allClients[client_index].username);
    return -1;
  }

  if (header.type == USER_LOGOUT) {
    printf("Client '%s' logged out.\n", allClients[client_index].username);
    return -1;
  }

  // recv_payload reads the body that follows the header, checking its
  // length is sane and handing back a null-terminated buffer (see protocol.h).
  char *buffer = NULL;
  int pr = recv_payload(client_fd, header.payload_len, &buffer);
  if (pr != 1) {
    printf("Slot %d: bad or truncated payload (len=%u). Dropping.\n",
           client_index, header.payload_len);
    return -1;
  }

  switch (header.type) {
  case MSG_BROADCAST: {
    // We can't deliver this ourselves (see the file banner above for why),
    // so package it up and hand it to the parent over the pipe.
    PipeMsg pm;
    memset(&pm, 0, sizeof(PipeMsg));
    pm.sender_slot  = client_index;
    pm.type         = MSG_BROADCAST;
    pm.timestamp_us = header.timestamp_us;
    pm.len = (header.payload_len > sizeof(pm.content)) ? sizeof(pm.content)
                                                       : header.payload_len;
    if (buffer) memcpy(pm.content, buffer, pm.len);

    ssize_t sent = write(pipe_write_fd, &pm, sizeof(PipeMsg));
    if (sent < (ssize_t)sizeof(PipeMsg)) {
      printf("[CHILD %d] Pipe write incomplete (%zd/%zu)\n",
             client_index, sent, sizeof(PipeMsg));
      send_status(client_fd, MSG_ERROR, header.timestamp_us);
    } else {
      send_status(client_fd, MSG_SUCCESS, header.timestamp_us);
    }
    break;
  }

  case MSG_LIST_USERS:
    printf("User list requested by '%s'\n", allClients[client_index].username);
    send_user_list(client_fd);
    break;

  case MSG_PRIVATE: {
    printf("Private message request from '%s'\n", allClients[client_index].username);

    // The payload should be a PrivatePayload (who it's for) followed by the
    // text. If it's shorter than that prefix, something's wrong with the
    // request -- bail out instead of reading past the buffer.
    if (buffer == NULL || header.payload_len < sizeof(struct PrivatePayload)) {
      send_status(client_fd, MSG_ERROR, header.timestamp_us);
      break;
    }
    struct PrivatePayload *payload = (struct PrivatePayload *)buffer;
    char *actual_msg = buffer + sizeof(struct PrivatePayload);
    uint32_t msg_len = header.payload_len - sizeof(struct PrivatePayload);

    // Same idea as the broadcast case above: package it and let the parent
    // deliver it, since only the parent can reach the recipient's socket.
    PipeMsg pm;
    memset(&pm, 0, sizeof(PipeMsg));
    pm.sender_slot  = client_index;
    pm.type         = MSG_PRIVATE;
    pm.timestamp_us = header.timestamp_us;
    pm.len = (msg_len > sizeof(pm.content)) ? sizeof(pm.content) : msg_len;
    set_name(pm.target_username, 32, payload->target_username);
    pm.target_username[31] = '\0';
    memcpy(pm.content, actual_msg, pm.len);

    if (write(pipe_write_fd, &pm, sizeof(PipeMsg)) < (ssize_t)sizeof(PipeMsg)) {
      send_status(client_fd, MSG_ERROR, header.timestamp_us);
    } else {
      send_status(client_fd, MSG_SUCCESS, header.timestamp_us);
      printf("Private message for '%s' piped to parent.\n", pm.target_username);
    }
    break;
  }

  case VIEW_HISTORY:
    printf("Message history requested by '%s'\n", allClients[client_index].username);
    send_message_history(client_fd, client_index);
    break;

  default:
    printf("Unknown message type %d from '%s'\n", header.type,
           allClients[client_index].username);
    send_status(client_fd, MSG_ERROR, header.timestamp_us);
    break;
  }

  free(buffer);
  return 0;
}

// ---------------------------------------------------------------------------
// This is the whole life of one child process: log the client in (retrying
// on a wrong password), then keep serving requests until they disconnect.
// ---------------------------------------------------------------------------
void handle_client(int client_fd, int client_index, int pipe_write_fd) {
  int loggedin = handle_user_login(client_fd, client_index);

  // A rejected password isn't fatal -- tell the client and give them another
  // shot on the same connection. Only a closed/broken connection (-1) ends
  // things here.
  while (loggedin == 0) {
    if (send_status(client_fd, MSG_ERROR, 0) != 1) return;
    loggedin = handle_user_login(client_fd, client_index);
  }
  if (loggedin < 0) return;

  printf("User '%s' logged in successfully (slot %d).\n",
         allClients[client_index].username, client_index);
  send_status(client_fd, MSG_SUCCESS, 0);

  while (handle_client_once(client_fd, client_index, pipe_write_fd) == 0) { }
}

// Tells the parent this child is done and its slot can be freed. The actual
// freeing happens only in the parent (see the relay loop below) so there's
// exactly one place slots get released -- if the child cleared its own slot
// here too, there'd be a small window where the parent could hand that same
// slot to a brand-new client while this child still thought it owned it.
static void notify_slot_release(int pipe_write_fd, int slot) {
  PipeMsg pm;
  memset(&pm, 0, sizeof(PipeMsg));
  pm.sender_slot = slot;
  pm.type = USER_LOGOUT;
  set_name(pm.target_username, 32, allClients[slot].username);
  ssize_t w = write(pipe_write_fd, &pm, sizeof(PipeMsg));
  (void)w;
}

int main() {
  // stdout is normally block-buffered once it's redirected to a file, which
  // means the last chunk of output can be lost if the process is killed.
  // Line-buffering flushes after every line instead, so the log stays
  // readable right up to a crash or a Ctrl-C.
  setvbuf(stdout, NULL, _IOLBF, 0);

  // If we didn't ignore SIGPIPE, the very first send() to a client that has
  // already disconnected would raise it, and the default handler kills the
  // process outright -- fatal here since the parent process *is* the server.
  // (send_all also passes MSG_NOSIGNAL for the same reason; this is a second
  // layer of the same protection.)
  signal(SIGPIPE, SIG_IGN);

  struct sigaction sa;
  memset(&sa, 0, sizeof(sa));
  sa.sa_handler = sigchld_handler;
  sigemptyset(&sa.sa_mask);
  sa.sa_flags = SA_RESTART | SA_NOCLDSTOP;
  sigaction(SIGCHLD, &sa, NULL);

  start_monitor("fork");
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

  int msg_pipe[2];
  if (pipe(msg_pipe) == -1) {
    perror("Pipe failed");
    exit(EXIT_FAILURE);
  }
  // The parent must never block waiting for a child to write; it also has to
  // stay ready to accept new connections. Non-blocking mode means a read on
  // an empty pipe returns immediately instead of stalling the whole server.
  fcntl(msg_pipe[0], F_SETFL, O_NONBLOCK);

  printf("Fork-based server with pipe relay running on port %d...\n", CHAT_PORT);

  while (true) {
    // The parent has two unrelated things it might need to do at any given
    // moment -- accept a new connection, or relay a message a child just
    // wrote to the pipe. select() blocks until at least one of those two
    // file descriptors has something waiting, so the parent isn't stuck
    // polling in a busy loop when nothing's happening.
    fd_set read_fds;
    FD_ZERO(&read_fds);
    FD_SET(server_fd, &read_fds);
    FD_SET(msg_pipe[0], &read_fds);
    int max_fd = (server_fd > msg_pipe[0]) ? server_fd : msg_pipe[0];

    if (select(max_fd + 1, &read_fds, NULL, NULL, NULL) < 0) {
      if (errno == EINTR) continue;   // a signal (e.g. SIGCHLD) interrupted the wait, not a real error
      perror("select");
      continue;
    }

    // ---------------- PART 1: relay a message a child sent us ----------------
    if (FD_ISSET(msg_pipe[0], &read_fds)) {
      PipeMsg pm;
      ssize_t bytes_read = read(msg_pipe[0], &pm, sizeof(PipeMsg));

      // Only act on a whole PipeMsg; anything less is a leftover fragment
      // and not safe to interpret.
      if (bytes_read == (ssize_t)sizeof(PipeMsg)) {
        if (pm.sender_slot < 0 || pm.sender_slot >= MAX_CLIENTS) continue;

        if (pm.type == MSG_BROADCAST) {
          int targets = 0;
          for (int i = 0; i < MAX_CLIENTS; i++) {
            if (!allClients[i].active || !allClients[i].authenticated) continue;
            if (i == pm.sender_slot) continue;
            if (send_msg(allClients[i].socket_fd, MSG_BROADCAST,
                         pm.timestamp_us, pm.content, pm.len) == 1) {
              targets++;
              update_history(pm.sender_slot, i, pm.content);
            }
          }
          printf("[RELAY] Broadcast from slot %d reached %d client(s).\n",
                 pm.sender_slot, targets);

        } else if (pm.type == MSG_PRIVATE) {
          // Find which slot currently holds the target username.
          int target_slot = -1;
          for (int i = 0; i < MAX_CLIENTS; i++) {
            if (allClients[i].active && allClients[i].authenticated &&
                strncmp(allClients[i].username, pm.target_username, 31) == 0) {
              target_slot = i;
              break;
            }
          }

          if (target_slot != -1) {
            // Rebuild the wire format expected by the client: a
            // PrivatePayload prefix carrying the SENDER's name, followed by
            // the message body, sent together as one message.
            int fd = allClients[target_slot].socket_fd;
            if (send_private(fd, allClients[pm.sender_slot].username,
                             pm.content, pm.len, pm.timestamp_us) == 1) {
              update_history(pm.sender_slot, target_slot, pm.content);
              printf("[RELAY] Private message delivered to '%s'.\n", pm.target_username);
            }
          } else {
            printf("[RELAY] Private target '%s' not found or offline.\n", pm.target_username);
            send_status(allClients[pm.sender_slot].socket_fd, MSG_ERROR, pm.timestamp_us);
          }

        } else if (pm.type == USER_LOGOUT) {
          // The departing child tells us exactly which slot to free by its
          // index, which is unambiguous even if that username has since
          // been reused elsewhere or the login never finished.
          int slot = pm.sender_slot;
          printf("Releasing slot %d (%s).\n", slot,
                 allClients[slot].username[0] ? allClients[slot].username : "unauthenticated");
          lock_clients();
          if (allClients[slot].socket_fd >= 0) {
            close(allClients[slot].socket_fd);   // the parent held its own copy of this fd, so it closes it here
          }
          clear_slot_locked(slot);
          unlock_clients();
        }
      } else if (bytes_read == 0) {
        printf("[RELAY] Pipe write-end closed.\n");
      }
    }

    // ---------------- PART 2: accept a new connection ----------------
    if (FD_ISSET(server_fd, &read_fds)) {
      struct sockaddr_in client_addr;
      socklen_t addrlen = sizeof(client_addr);
      int new_socket = accept(server_fd, (struct sockaddr *)&client_addr, &addrlen);
      if (new_socket < 0) continue;
      enable_nodelay(new_socket);   // see protocol.h: avoids delaying small chat messages

      int slot = -1;
      lock_clients();
      for (int i = 0; i < MAX_CLIENTS; i++) {
        if (!allClients[i].active) { slot = i; break; }
      }
      if (slot != -1) {
        allClients[slot].socket_fd = new_socket;
        allClients[slot].address = client_addr;
        allClients[slot].active = true;          // slot is claimed...
        allClients[slot].authenticated = false;  // ...but login hasn't happened yet
        memset(allClients[slot].username, 0, sizeof(allClients[slot].username));
      }
      unlock_clients();

      if (slot == -1) {
        printf("Server full — rejecting connection.\n");
        close(new_socket);
        continue;
      }

      // fork() duplicates this process. Both copies keep running from this
      // exact point, but pid tells you which one you are: 0 in the new
      // child, the child's PID in the parent.
      pid_t pid = fork();
      if (pid == 0) {
        // ---- we are the child ----
        // The child has no use for either of these -- it never reads the
        // relay pipe (only the parent does) and it doesn't accept new
        // connections, so close them to avoid holding descriptors open for
        // no reason.
        close(msg_pipe[0]);
        close(server_fd);

        handle_client(new_socket, slot, msg_pipe[1]);

        notify_slot_release(msg_pipe[1], slot);
        close(new_socket);
        _exit(0);             // _exit, not exit: skip flushing the parent's inherited stdio buffers
      } else if (pid < 0) {
        perror("fork failed");
        lock_clients();
        clear_slot_locked(slot);
        unlock_clients();
        close(new_socket);
      }
      // The parent deliberately keeps its own copy of new_socket open here:
      // it's the relay's only way to reach this client later. It only gets
      // closed once the slot is released, above.
    }
  }
  return 0;
}
