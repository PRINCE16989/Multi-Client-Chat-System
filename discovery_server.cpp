// discovery_server.cpp -- the account directory ("DNS") the chat servers
// check logins against.
//
// This is a separate server from the chat servers on purpose: it's the one
// place accounts actually live, so all three chat server implementations
// (fork/select/thread) can share the same set of registered users instead
// of each keeping their own. It handles exactly two request types:
//   USER_REGISTER : create a new username/password entry
//   USER_LOGIN    : check a username/password pair
//
// A chat server calls this every time someone tries to log in, so this
// can't afford to handle requests one at a time on a single thread -- a slow
// or stuck request would back up every login attempt across the whole
// system. Instead every connection gets handed to its own thread, and the
// one thing they all share (the accounts map) is protected by a mutex.

#include "protocol.h"
#include <map>
#include <string>
#include <sys/socket.h>
#include <unistd.h>
#include <string.h>
#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <signal.h>

#define USER_DB_FILE "users.dat"

struct DnsRecord {
  std::string password;
  uint32_t ip;
  uint16_t port;   // network byte order, as sent by the client
};

// The account database, in memory: username -> record. Every access goes
// through db_lock since multiple connection threads can touch it at once.
static std::map<std::string, DnsRecord> discovery_db;
static pthread_mutex_t db_lock = PTHREAD_MUTEX_INITIALIZER;

// ---------------------------------------------------------------------------
// Accounts are also written out to a plain text file so they survive a
// restart of this server -- without that, everyone would need to register
// again every time it was relaunched. Passwords are stored here exactly as
// the client sends them, in plaintext; that's not something you'd want in a
// real system (a salted hash is the normal approach), but it matches the
// simple scope of this project.
// ---------------------------------------------------------------------------
static void db_load() {
  FILE *f = fopen(USER_DB_FILE, "r");
  if (!f) return;
  char user[64], pass[64];
  unsigned int port;
  int count = 0;
  while (fscanf(f, "%63s %63s %u\n", user, pass, &port) == 3) {
    DnsRecord r;
    r.password = pass;
    r.port = htons((uint16_t)port);   // the file stores host order; the map keeps network order
    r.ip = 0;
    discovery_db[user] = r;
    count++;
  }
  fclose(f);
  printf("Loaded %d registered user(s) from %s\n", count, USER_DB_FILE);
}

static void db_append(const char *user, const DnsRecord &r) {
  FILE *f = fopen(USER_DB_FILE, "a");
  if (!f) return;
  fprintf(f, "%s %s %u\n", user, r.password.c_str(), (unsigned)ntohs(r.port));
  fclose(f);
}

// ---------------------------------------------------------------------------
// Handles exactly one request on one connection, then closes it -- this is
// the entire body of work each per-connection thread does. Closing the
// socket here (and nowhere else) means there's never a question of who's
// responsible for it.
// ---------------------------------------------------------------------------
static void handle_discovery_client(int client_fd, sockaddr_in client_addr) {
  MsgHeader header;

  if (recv_all(client_fd, &header, sizeof(MsgHeader)) != 1) {
    close(client_fd);
    return;
  }

  UserAuth auth_data;
  if (header.type != USER_REGISTER && header.type != USER_LOGIN) {
    printf("Discovery: unexpected request type %d\n", header.type);
    send_status(client_fd, MSG_ERROR, header.timestamp_us);
    close(client_fd);
    return;
  }

  if (recv_all(client_fd, &auth_data, sizeof(UserAuth)) != 1) {
    // Whatever the caller is waiting for, it should get a reply rather than
    // silence -- leaving the connection to just drop here would make the
    // other side wait for a response that's never coming.
    send_status(client_fd, MSG_ERROR, header.timestamp_us);
    close(client_fd);
    return;
  }

  // These fields arrive over the network with no guarantee they're
  // null-terminated, so force it before treating them as C strings anywhere
  // below (std::string(), strcmp(), printf("%s"), ...).
  ensure_terminated(auth_data.username, sizeof(auth_data.username));
  ensure_terminated(auth_data.password, sizeof(auth_data.password));

  if (auth_data.username[0] == '\0') {
    send_status(client_fd, MSG_ERROR, header.timestamp_us);
    close(client_fd);
    return;
  }

  if (header.type == USER_REGISTER) {
    printf("Registration request for user '%s' from %s\n",
           auth_data.username, inet_ntoa(client_addr.sin_addr));

    DnsRecord record;
    record.password = std::string(auth_data.password);
    record.port = auth_data.port;
    record.ip = client_addr.sin_addr.s_addr;

    bool exists;
    pthread_mutex_lock(&db_lock);
    exists = (discovery_db.find(auth_data.username) != discovery_db.end());
    if (!exists) {
      discovery_db[auth_data.username] = record;
      db_append(auth_data.username, record);
    }
    pthread_mutex_unlock(&db_lock);

    if (exists) {
      printf("DNS registration failed: username '%s' already exists.\n", auth_data.username);
      send_status(client_fd, MSG_ERROR, header.timestamp_us);
    } else {
      // auth_data.port arrives in network byte order, so it has to go
      // through ntohs() before it means anything as a normal port number
      // for the log line below.
      printf("DNS registered: %s at %s:%d\n", auth_data.username,
             inet_ntoa(client_addr.sin_addr), ntohs(auth_data.port));
      send_status(client_fd, MSG_SUCCESS, header.timestamp_us);
    }

  } else {  // USER_LOGIN
    bool ok;
    pthread_mutex_lock(&db_lock);
    auto it = discovery_db.find(auth_data.username);
    ok = (it != discovery_db.end() && it->second.password == auth_data.password);
    pthread_mutex_unlock(&db_lock);

    printf("DNS login %s: %s from %s\n", ok ? "success" : "failed",
           auth_data.username, inet_ntoa(client_addr.sin_addr));
    send_status(client_fd, ok ? MSG_SUCCESS : MSG_ERROR, header.timestamp_us);
  }

  close(client_fd);
}

// pthread_create only takes one void* argument, so the socket and the
// client's address get bundled into this struct to hand across.
struct ThreadArg { int fd; sockaddr_in addr; };

static void *discovery_thread(void *arg) {
  ThreadArg *a = (ThreadArg *)arg;
  handle_discovery_client(a->fd, a->addr);
  free(a);
  return NULL;
}

int main() {
  // stdout is block-buffered once redirected to a file; line-buffering it
  // keeps the log readable right up to the moment the process dies, instead
  // of losing whatever was still sitting in the buffer.
  setvbuf(stdout, NULL, _IOLBF, 0);

  // A chat server on the other end of a connection can vanish mid-reply;
  // without ignoring SIGPIPE, the next send() to it would kill this process
  // outright instead of just failing that one send.
  signal(SIGPIPE, SIG_IGN);

  db_load();

  int server_fd;
  struct sockaddr_in address;
  int opt = 1;

  if ((server_fd = socket(AF_INET, SOCK_STREAM, 0)) < 0) {
    perror("Socket failed");
    exit(EXIT_FAILURE);
  }

  setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
#ifdef SO_REUSEPORT
  setsockopt(server_fd, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt));
#endif

  address.sin_family = AF_INET;
  address.sin_addr.s_addr = INADDR_ANY;
  address.sin_port = htons(DNS_PORT);

  if (bind(server_fd, (struct sockaddr *)&address, sizeof(address)) < 0) {
    perror("Bind failed");
    exit(EXIT_FAILURE);
  }

  // The backlog is how many pending connections the kernel will queue up
  // before accept() has gotten to them. Every chat-server login opens a
  // fresh connection here, so under a benchmark hammering logins this needs
  // to be sized like the rest of the system (MAX_CLIENTS), not left small.
  if (listen(server_fd, MAX_CLIENTS) < 0) {
    perror("Listen failed");
    exit(EXIT_FAILURE);
  }

  printf("Discovery (DNS) server running on port %d...\n", DNS_PORT);

  while (true) {
    struct sockaddr_in client_addr;
    socklen_t addr_len = sizeof(client_addr);

    int new_socket = accept(server_fd, (struct sockaddr *)&client_addr, &addr_len);
    if (new_socket < 0) continue;
    enable_nodelay(new_socket);

    // Hand this connection off to its own thread immediately so a slow
    // client can't hold up anyone else's login (see the file banner above).
    ThreadArg *a = (ThreadArg *)malloc(sizeof(ThreadArg));
    if (!a) { close(new_socket); continue; }
    a->fd = new_socket;
    a->addr = client_addr;

    pthread_t tid;
    if (pthread_create(&tid, NULL, discovery_thread, a) != 0) {
      // Couldn't spin up a thread -- better to handle it inline (and block
      // briefly) than to drop the request entirely.
      handle_discovery_client(new_socket, client_addr);
      free(a);
    } else {
      pthread_detach(tid);
    }
  }

  return 0;
}
