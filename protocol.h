#ifndef PROTOCOL_H
#define PROTOCOL_H

// protocol.h
//
// This is the shared "wire format" for the whole project. Every struct and
// helper in here is something that actually travels across a TCP socket, so
// the client, the three chat servers (fork/select/thread) and the discovery
// server all include this one file instead of each defining their own copy
// of the same thing. If two ends disagreed about how a struct is laid out,
// they'd be reading each other's bytes in the wrong place and every message
// would come out as garbage.
//
// Rebuild everything after touching this file (`make clean && make`) -- all
// five binaries need to agree on this layout at the same time.

#include <arpa/inet.h>
#include <sys/socket.h>
#include <netinet/tcp.h>
#include <unistd.h>
#include <cstdint>
#include <cstddef>
#include <cstring>
#include <cstdlib>
#include <cerrno>

#define MAX_CLIENTS 100
#define DNS_PORT 9090
#define CHAT_PORT 8080

// Upper bound on how big a single message body is allowed to be. A header's
// payload_len field comes straight off the network, and without a cap a bad
// or malicious value would go straight into malloc().
#define MAX_PAYLOAD 4096

// The kinds of messages that can appear after a header, one per use case.
enum MsgType : uint8_t {
  USER_REGISTER = 1,  // Client  -> Discovery server: create an account
  USER_LOGIN    = 2,  // Client  -> Chat server (which checks it with the discovery server)
  MSG_BROADCAST = 3,  // Send a message to everyone else currently logged in
  MSG_PRIVATE   = 4,  // Send a message to one named user
  MSG_LIST_USERS= 5,  // Ask who's currently online
  VIEW_HISTORY  = 6,  // Bonus feature: ask for past messages
  MSG_SUCCESS   = 7,  // Generic "that worked"
  MSG_ERROR     = 8,  // Generic "that didn't work"
  USER_LOGOUT   = 9   // Client -> server: clean disconnect (also used internally, child -> parent, in the fork server)
};

// ---------------------------------------------------------------------------
// Every message on the wire starts with one of these. `type` says what kind
// of message it is, `payload_len` says how many bytes follow the header, and
// `timestamp_us` is filled in by whoever sends the message so the receiving
// side can measure how long delivery took (that's what feeds the latency
// numbers in the benchmark).
//
// __attribute__((packed)) stops the compiler inserting hidden padding bytes
// between the fields to round the struct up to a multiple of 8 (which it
// would otherwise do because of the uint64_t). Both ends need to agree this
// struct is exactly 13 bytes on the wire, not 16 with 3 bytes of whatever
// happened to be sitting on the stack.
// ---------------------------------------------------------------------------
struct __attribute__((packed)) MsgHeader {
  MsgType  type;
  uint32_t payload_len;   // bytes of data following this header
  uint64_t timestamp_us;  // send time, used for end-to-end latency measurement
};

// This one never goes over the network -- it's how a forked child process
// hands a finished message to the parent through a pipe (see fork_server.cpp
// for the full picture). Since both ends are always the same binary talking
// to itself over a local pipe, there's no need to pack it or worry about byte
// order.
struct PipeMsg {
  int      sender_slot;
  MsgType  type;
  uint32_t len;
  uint64_t timestamp_us;
  char     target_username[32];  // used by MSG_PRIVATE
  char     content[512];
};

// ---------------------------------------------------------------------------
// One row per connected client: who they are and which socket belongs to
// them. All three chat servers use this same struct for their client table --
// the fork server keeps its table in shared memory so the parent and every
// child process see the same data, while the select and thread servers just
// keep a plain array since they're a single process.
//
// Two flags track a client's state, and it matters that you check both:
//   active        = this slot is in use; socket_fd is a real, open connection
//   authenticated = this client has actually logged in with a valid account
// There's a real gap between the two -- a client is "active" the moment
// accept() returns, but not "authenticated" until their login succeeds a
// moment later. Anything that hands out a broadcast or a user list must
// check both flags, or a client who hasn't logged in yet (and has no
// username set) ends up receiving traffic meant for real users.
// ---------------------------------------------------------------------------
struct ClientNode {
  int    socket_fd;
  char   username[32];
  struct sockaddr_in address;
  bool   active;
  bool   authenticated;
};

// What a client sends to register or log in.
struct UserAuth {
  char     username[32];
  char     password[32];
  uint16_t port;          // network byte order (see how the client fills this in)
};

// Sits in front of a private message. When the client sends one, this field
// holds who they want to reach. When a server relays that message on to the
// recipient, it reuses this same struct but overwrites the field with the
// SENDER's name instead -- so whoever reads it always knows who a private
// message is from.
struct PrivatePayload {
  char target_username[32];
};

// Each server points this at its own client table. It exists so the shared
// history-logging code in history.c can look usernames up by slot without
// needing to know which server (and which kind of table) it's linked into.
extern ClientNode *allClients;

// Fixed-size fields like username/password come off the wire with no
// guarantee the sender null-terminated them. This forces the last byte to
// '\0' so the field is safe to hand to strcmp/printf afterwards.
static inline void ensure_terminated(char *field, size_t size) {
  field[size - 1] = '\0';
}

// Copies a string into a fixed-size wire field the safe way: it zero-fills
// the whole destination first, then copies in at most dstsize-1 bytes. That
// guarantees the field is always null-terminated and any unused bytes are
// zero rather than whatever was left on the stack -- plain strncpy does
// neither of those things reliably.
static inline void set_name(char *dst, size_t dstsize, const char *src) {
  memset(dst, 0, dstsize);
  if (!src || dstsize == 0) return;
  size_t n = strnlen(src, dstsize - 1);
  memcpy(dst, src, n);
}

// ===========================================================================
// Low-level socket I/O helpers
//
// TCP is a stream of bytes, not a stream of messages: a single recv() call
// is allowed to return fewer bytes than you asked for even if the sender
// wrote them all in one go, especially for something as small as our 13-byte
// header. recv_all/send_all loop until the requested number of bytes has
// actually moved (or the connection closes or errors), so the rest of the
// code can treat a "send this struct" / "read this struct" as one atomic step
// instead of worrying about partial reads everywhere they touch a socket.
//
// Return convention:  1 = complete, 0 = peer closed cleanly, -1 = error
// ===========================================================================
static inline int recv_all(int fd, void *buf, size_t len) {
  size_t got = 0;
  char *p = (char *)buf;
  while (got < len) {
    ssize_t r = recv(fd, p + got, len - got, 0);
    if (r == 0) return 0;
    if (r < 0) {
      if (errno == EINTR) continue;   // interrupted by a signal, just retry
      return -1;
    }
    got += (size_t)r;
  }
  return 1;
}

static inline int send_all(int fd, const void *buf, size_t len) {
  size_t sent = 0;
  const char *p = (const char *)buf;
  while (sent < len) {
    // MSG_NOSIGNAL: sending to a socket the other side already closed would
    // normally raise SIGPIPE, and the default handler for that kills the
    // whole process. This turns it into an ordinary -1 return instead, so
    // one vanished client can't take the server down.
    ssize_t s = send(fd, p + sent, len - sent, MSG_NOSIGNAL);
    if (s <= 0) {
      if (s < 0 && errno == EINTR) continue;
      return -1;
    }
    sent += (size_t)s;
  }
  return 1;
}

// Turns off Nagle's algorithm on a connected socket.
//
// By default TCP holds small writes back for a little while, hoping to
// bundle them with more data before sending a packet -- efficient for bulk
// transfers, but it means a short chat message can sit for tens of
// milliseconds before it actually goes out. Chat messages are exactly the
// small, latency-sensitive writes this behaviour hurts, so every socket used
// for chat traffic gets this called on it right after accept()/connect().
static inline void enable_nodelay(int fd) {
  int flag = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &flag, sizeof(flag));
}

// Sends a header plus an optional payload as one logical message.
//
// Both parts are copied into a single local buffer and written with one
// send() call, so they always land in the same TCP segment and the kernel
// never gets a chance to delay the second part waiting for the first to be
// acknowledged (see enable_nodelay above). It's also one syscall instead of
// two on the common path.
static inline int send_msg(int fd, MsgType type, uint64_t timestamp_us,
                           const void *payload, uint32_t len) {
  MsgHeader h;
  h.type = type;
  h.payload_len = len;
  h.timestamp_us = timestamp_us;

  if (len == 0 || payload == NULL) return send_all(fd, &h, sizeof(h));

  if (len <= MAX_PAYLOAD) {
    char packet[sizeof(MsgHeader) + MAX_PAYLOAD];
    memcpy(packet, &h, sizeof(h));
    memcpy(packet + sizeof(h), payload, len);
    return send_all(fd, packet, sizeof(h) + len);
  }

  // Nothing in this project should ever send more than MAX_PAYLOAD (the
  // receiving side rejects it), but if it happened anyway, fall back to two
  // writes instead of overflowing the stack buffer above.
  if (send_all(fd, &h, sizeof(h)) != 1) return -1;
  return send_all(fd, payload, len);
}

// Sends a private message: the PrivatePayload prefix (carrying the SENDER's
// name) followed by the actual text, combined into one send for the same
// reason as send_msg above.
static inline int send_private(int fd, const char *sender_name,
                               const void *body, uint32_t body_len,
                               uint64_t timestamp_us) {
  if (body_len > MAX_PAYLOAD - sizeof(PrivatePayload)) return -1;
  char packet[sizeof(PrivatePayload) + MAX_PAYLOAD];
  PrivatePayload pp;
  memset(&pp, 0, sizeof(pp));
  set_name(pp.target_username, sizeof(pp.target_username), sender_name);
  memcpy(packet, &pp, sizeof(pp));
  if (body_len > 0 && body) memcpy(packet + sizeof(pp), body, body_len);
  return send_msg(fd, MSG_PRIVATE, timestamp_us, packet,
                  (uint32_t)sizeof(pp) + body_len);
}

// Shorthand for the very common case of a reply with no payload -- just an
// acknowledgement (MSG_SUCCESS) or a rejection (MSG_ERROR).
static inline int send_status(int fd, MsgType type, uint64_t timestamp_us) {
  return send_msg(fd, type, timestamp_us, NULL, 0);
}

// Reads the payload a header said would follow it. `len` is a number that
// came off the network, so it can't be trusted blindly -- a corrupted or
// hostile header could claim any size, which is why this checks it against
// MAX_PAYLOAD before allocating anything. On success, the caller gets back a
// heap buffer one byte larger than requested with a null terminator already
// in place, so it can be treated like an ordinary C string. Caller must
// free() it.
//   1 = ok, 0 = peer closed, -1 = error or length out of range
static inline int recv_payload(int fd, uint32_t len, char **out) {
  *out = NULL;
  if (len == 0) return 1;
  if (len > MAX_PAYLOAD) return -1;      // reject before this reaches malloc()
  char *buf = (char *)malloc(len + 1);   // +1 so we can always NUL-terminate
  if (!buf) return -1;                   // out of memory
  int r = recv_all(fd, buf, len);
  if (r != 1) { free(buf); return r; }
  buf[len] = '\0';                       // printf("%s") on this is now safe
  *out = buf;
  return 1;
}

#endif // PROTOCOL_H
