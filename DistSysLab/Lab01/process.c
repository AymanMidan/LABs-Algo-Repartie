/*
 * process.c - Distributed lock based on Lamport clocks (total order).
 *
 * Usage: ./process <id> <test file>
 *
 * Design
 * ------
 *  - N processes, all with the same role. Process i listens on PORT_BASE + i.
 *  - One TCP connection per pair of processes (the higher id connects to the
 *    lower id and introduces itself with a hello message). TCP is assumed
 *    FIFO and failure free, nothing else is assumed.
 *  - One receiver thread and one sender thread per peer. All the shared
 *    state (Lamport clock, request queue, acks, release counters) is
 *    protected by a single mutex `g`. Outgoing messages are enqueued while
 *    holding `g`, so the order in which timestamps are assigned is the
 *    order in which messages are put on the wire (per-peer FIFO queue).
 *  - Each process has at most one outstanding request, so the "queue" is an
 *    array req_lc[] indexed by process id (-1 = no request). The head of the
 *    queue is the minimum (LC, id) pair, i.e. the total order "=>".
 *
 * Algorithm (see README):
 *   Request : tick, queue own [Req, LC, Pi], broadcast it.
 *   On Req  : queue it, tick, answer [Ack, LC, Pj] to the sender.
 *   Release : remove own request, tick, broadcast [Rel, LC, Pi].
 *   On Rel  : remove the request of the sender.
 *   Grant   : own request is the head of the queue AND an ack with
 *             timestamp >= LC was received from every other process.
 *
 * Termination: a process exits once it has executed all its commands and
 * has seen as many releases as there are Lock instructions in the file
 * (all processes included), after having flushed its outgoing queues.
 */

#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <unistd.h>
#include <errno.h>
#include <signal.h>
#include <spawn.h>
#include <pthread.h>
#include <endian.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/wait.h>

#define PORT_BASE        30000
#define CONNECT_RETRIES  1500      /* x 20 ms = 30 s */
#define CONNECT_DELAY_US 20000

extern char **environ;

/* ------------------------------------------------------------------ */
/* Wire format                                                         */
/* ------------------------------------------------------------------ */

enum { MSG_REQ = 1, MSG_ACK = 2, MSG_REL = 3, MSG_HELLO = 4 };

typedef struct {
    uint32_t type;
    uint32_t pid;
    uint64_t lc;
} wire_msg;                         /* 16 bytes, no padding */

typedef struct out_node {
    wire_msg m;
    struct out_node *next;
} out_node;

typedef struct {
    int fd;
    pthread_mutex_t qmtx;           /* protects the fields below */
    pthread_cond_t  qcv;
    out_node *head, *tail;
    int pending;                    /* messages enqueued but not yet sent */
    int id;                         /* id of the remote process */
} peer_t;

/* ------------------------------------------------------------------ */
/* Global state                                                        */
/* ------------------------------------------------------------------ */

static int N;                       /* number of processes */
static int me;                      /* my id */
static peer_t *peers;               /* indexed by remote id (peers[me] unused) */

static pthread_mutex_t g = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  gcv = PTHREAD_COND_INITIALIZER;

/* everything below is protected by g */
static uint64_t lc = 0;             /* Lamport clock */
static int64_t  *req_lc;            /* queued request timestamp per process, -1 if none */
static uint64_t *ack_ts;            /* highest ack timestamp received per process */
static long     *rel_count;         /* number of releases seen per process */
static long      total_rel = 0;     /* releases seen (all processes, me included) */

static long total_locks = 0;        /* Lock instructions in the whole file */

/* ------------------------------------------------------------------ */
/* Helpers                                                             */
/* ------------------------------------------------------------------ */

static void die(const char *msg) {
    perror(msg);
    exit(EXIT_FAILURE);
}

static int send_full(int fd, const void *buf, size_t len) {
    const char *p = buf;
    while (len > 0) {
        ssize_t r = send(fd, p, len, MSG_NOSIGNAL);
        if (r < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        p += r;
        len -= (size_t)r;
    }
    return 0;
}

static int recv_full(int fd, void *buf, size_t len) {
    char *p = buf;
    while (len > 0) {
        ssize_t r = recv(fd, p, len, 0);
        if (r < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (r == 0) return -1;      /* peer closed */
        p += r;
        len -= (size_t)r;
    }
    return 0;
}

static void encode(wire_msg *w, uint32_t type, uint32_t pid, uint64_t clk) {
    w->type = htonl(type);
    w->pid  = htonl(pid);
    w->lc   = htobe64(clk);
}

static void decode(const wire_msg *w, uint32_t *type, uint32_t *pid, uint64_t *clk) {
    *type = ntohl(w->type);
    *pid  = ntohl(w->pid);
    *clk  = be64toh(w->lc);
}

/* Enqueue a message for peer j. Must be called with g held (keeps the order
 * of timestamps and the order on the wire consistent). */
static void enqueue(int j, uint32_t type, uint64_t clk) {
    peer_t *p = &peers[j];
    out_node *n = malloc(sizeof(*n));
    if (!n) die("malloc");
    encode(&n->m, type, (uint32_t)me, clk);
    n->next = NULL;

    pthread_mutex_lock(&p->qmtx);
    if (p->tail) p->tail->next = n; else p->head = n;
    p->tail = n;
    p->pending++;
    pthread_cond_broadcast(&p->qcv);
    pthread_mutex_unlock(&p->qmtx);
}

static void broadcast(uint32_t type, uint64_t clk) {
    for (int j = 0; j < N; j++)
        if (j != me) enqueue(j, type, clk);
}

/* ------------------------------------------------------------------ */
/* Threads                                                             */
/* ------------------------------------------------------------------ */

static void *sender_thread(void *arg) {
    peer_t *p = arg;
    int broken = 0;
    for (;;) {
        pthread_mutex_lock(&p->qmtx);
        while (!p->head)
            pthread_cond_wait(&p->qcv, &p->qmtx);
        out_node *n = p->head;
        p->head = n->next;
        if (!p->head) p->tail = NULL;
        pthread_mutex_unlock(&p->qmtx);

        if (!broken && send_full(p->fd, &n->m, sizeof(n->m)) < 0)
            broken = 1;             /* peer is gone: drop the rest silently */
        free(n);

        pthread_mutex_lock(&p->qmtx);
        p->pending--;
        pthread_cond_broadcast(&p->qcv);
        pthread_mutex_unlock(&p->qmtx);
    }
    return NULL;
}

static void *receiver_thread(void *arg) {
    peer_t *p = arg;
    int j = p->id;

    for (;;) {
        wire_msg w;
        if (recv_full(p->fd, &w, sizeof(w)) < 0)
            break;

        uint32_t type, pid;
        uint64_t clk;
        decode(&w, &type, &pid, &clk);

        pthread_mutex_lock(&g);
        /* Lamport rule: receive event */
        lc = (clk > lc ? clk : lc) + 1;

        switch (type) {
        case MSG_REQ:
            req_lc[j] = (int64_t)clk;
            lc++;                               /* send event */
            enqueue(j, MSG_ACK, lc);
            break;
        case MSG_ACK:
            if (clk > ack_ts[j]) ack_ts[j] = clk;
            break;
        case MSG_REL:
            req_lc[j] = -1;
            rel_count[j]++;
            total_rel++;
            break;
        default:
            break;
        }
        pthread_cond_broadcast(&gcv);
        pthread_mutex_unlock(&g);
    }
    return NULL;
}

/* ------------------------------------------------------------------ */
/* Networking setup                                                    */
/* ------------------------------------------------------------------ */

static int make_listener(int id) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) die("socket");

    int yes = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port        = htons((uint16_t)(PORT_BASE + id));

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) die("bind");
    if (listen(fd, N + 4) < 0) die("listen");
    return fd;
}

static int connect_to(int id) {
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port   = htons((uint16_t)(PORT_BASE + id));
    inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

    for (int attempt = 0; attempt < CONNECT_RETRIES; attempt++) {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0) die("socket");
        if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) == 0)
            return fd;
        close(fd);                  /* listener not ready yet: retry */
        usleep(CONNECT_DELAY_US);
    }
    fprintf(stderr, "process %d: cannot connect to process %d\n", me, id);
    exit(EXIT_FAILURE);
}

static void setup_network(void) {
    peers = calloc((size_t)N, sizeof(peer_t));
    if (!peers) die("calloc");
    for (int j = 0; j < N; j++) {
        peers[j].fd = -1;
        peers[j].id = j;
        pthread_mutex_init(&peers[j].qmtx, NULL);
        pthread_cond_init(&peers[j].qcv, NULL);
    }
    if (N == 1) return;

    int lfd = make_listener(me);

    /* Connect to every lower id, and introduce ourselves. */
    for (int j = 0; j < me; j++) {
        int fd = connect_to(j);
        wire_msg w;
        encode(&w, MSG_HELLO, (uint32_t)me, 0);
        if (send_full(fd, &w, sizeof(w)) < 0) die("send hello");
        peers[j].fd = fd;
    }

    /* Accept one connection from every higher id. */
    for (int k = 0; k < N - 1 - me; k++) {
        int fd = accept(lfd, NULL, NULL);
        if (fd < 0) die("accept");
        wire_msg w;
        if (recv_full(fd, &w, sizeof(w)) < 0) die("recv hello");
        uint32_t type, pid;
        uint64_t clk;
        decode(&w, &type, &pid, &clk);
        if (type != MSG_HELLO || (int)pid <= me || (int)pid >= N || peers[pid].fd != -1) {
            fprintf(stderr, "process %d: bad hello\n", me);
            exit(EXIT_FAILURE);
        }
        peers[pid].fd = fd;
    }
    close(lfd);

    /* Start the I/O threads. */
    for (int j = 0; j < N; j++) {
        if (j == me) continue;
        pthread_t t;
        if (pthread_create(&t, NULL, sender_thread, &peers[j]) != 0) die("pthread_create");
        pthread_detach(t);
        if (pthread_create(&t, NULL, receiver_thread, &peers[j]) != 0) die("pthread_create");
        pthread_detach(t);
    }
}

/* ------------------------------------------------------------------ */
/* Lock                                                                */
/* ------------------------------------------------------------------ */

/* Called with g held. */
static int granted(void) {
    int64_t mine = req_lc[me];
    if (mine < 0) return 0;
    for (int k = 0; k < N; k++) {
        if (k == me) continue;
        /* someone is ahead of us in the total order */
        if (req_lc[k] >= 0 &&
            (req_lc[k] < mine || (req_lc[k] == mine && k < me)))
            return 0;
        /* no ack with timestamp >= LC from k yet */
        if (ack_ts[k] < (uint64_t)mine)
            return 0;
    }
    return 1;
}

static void lock_acquire(const long *need) {
    pthread_mutex_lock(&g);

    /* Honour the "Wait j" instructions: wait for enough releases from j. */
    for (;;) {
        int ok = 1;
        for (int j = 0; j < N; j++)
            if (rel_count[j] < need[j]) { ok = 0; break; }
        if (ok) break;
        pthread_cond_wait(&gcv, &g);
    }

    lc++;                                   /* request event */
    req_lc[me] = (int64_t)lc;
    broadcast(MSG_REQ, lc);

    while (!granted())
        pthread_cond_wait(&gcv, &g);

    pthread_mutex_unlock(&g);
}

static void lock_release(void) {
    pthread_mutex_lock(&g);
    req_lc[me] = -1;
    rel_count[me]++;
    total_rel++;
    lc++;                                   /* release event */
    broadcast(MSG_REL, lc);
    pthread_cond_broadcast(&gcv);
    pthread_mutex_unlock(&g);
}

static void run_critical(int duration) {
    char id_s[16], dur_s[16];
    snprintf(id_s, sizeof(id_s), "%d", me);
    snprintf(dur_s, sizeof(dur_s), "%d", duration);
    char *argv[] = { "./critical", id_s, dur_s, NULL };

    pid_t pid;
    if (posix_spawn(&pid, "./critical", NULL, NULL, argv, environ) != 0)
        die("posix_spawn ./critical");
    int status;
    while (waitpid(pid, &status, 0) < 0) {
        if (errno != EINTR) die("waitpid");
    }
}

/* ------------------------------------------------------------------ */
/* Main                                                                */
/* ------------------------------------------------------------------ */

typedef struct {
    int is_lock;                    /* 1 = Lock, 0 = Wait */
    int arg;                        /* duration or process to wait for */
} command;

static void usage(const char *prog) {
    fprintf(stderr, "Usage: %s <id> <file>\n", prog);
}

int main(int argc, char **argv) {
    if (argc != 3) {
        usage(argv[0]);
        return EXIT_FAILURE;
    }
    signal(SIGPIPE, SIG_IGN);

    me = atoi(argv[1]);

    FILE *f = fopen(argv[2], "r");
    if (!f) die("fopen");

    char line[256];
    if (!fgets(line, sizeof(line), f)) {
        fprintf(stderr, "empty test file\n");
        return EXIT_FAILURE;
    }
    N = atoi(line);
    if (N <= 0 || me < 0 || me >= N) {
        fprintf(stderr, "invalid id %d for N=%d\n", me, N);
        return EXIT_FAILURE;
    }

    command *cmds = NULL;
    size_t ncmds = 0, cap = 0;
    while (fgets(line, sizeof(line), f)) {
        int id, arg;
        char op[16];
        if (sscanf(line, "%d %15s %d", &id, op, &arg) != 3)
            continue;
        int is_lock = (strcmp(op, "Lock") == 0);
        if (!is_lock && strcmp(op, "Wait") != 0)
            continue;
        if (is_lock) total_locks++;
        if (id != me) continue;
        if (ncmds == cap) {
            cap = cap ? cap * 2 : 16;
            cmds = realloc(cmds, cap * sizeof(*cmds));
            if (!cmds) die("realloc");
        }
        cmds[ncmds].is_lock = is_lock;
        cmds[ncmds].arg = arg;
        ncmds++;
    }
    fclose(f);

    req_lc    = malloc((size_t)N * sizeof(*req_lc));
    ack_ts    = calloc((size_t)N, sizeof(*ack_ts));
    rel_count = calloc((size_t)N, sizeof(*rel_count));
    long *need = calloc((size_t)N, sizeof(*need));   /* cumulative waits */
    if (!req_lc || !ack_ts || !rel_count || !need) die("alloc");
    for (int j = 0; j < N; j++) req_lc[j] = -1;

    setup_network();

    for (size_t c = 0; c < ncmds; c++) {
        if (!cmds[c].is_lock) {
            int j = cmds[c].arg;
            if (j >= 0 && j < N) need[j]++;
        } else {
            lock_acquire(need);
            run_critical(cmds[c].arg);
            lock_release();
        }
    }

    /* Keep serving the others until every Lock of the file was released. */
    pthread_mutex_lock(&g);
    while (total_rel < total_locks)
        pthread_cond_wait(&gcv, &g);
    pthread_mutex_unlock(&g);

    /* Flush everything we still have to send (our last releases/acks). */
    for (int j = 0; j < N; j++) {
        if (j == me || peers[j].fd < 0) continue;
        pthread_mutex_lock(&peers[j].qmtx);
        while (peers[j].pending > 0)
            pthread_cond_wait(&peers[j].qcv, &peers[j].qmtx);
        pthread_mutex_unlock(&peers[j].qmtx);
    }

    return EXIT_SUCCESS;
}
