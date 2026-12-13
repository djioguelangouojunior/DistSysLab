/*
 * process.c - Verrou distribue avec horloges de Lamport (algorithme du TP 01)
 *
 * Usage : ./process <id> <fichier de test>
 *
 * Architecture :
 *   - maillage complet de connexions TCP : chaque processus i ecoute sur
 *     BASE_PORT + i, se connecte a tous les autres (out_fd, pour ENVOYER)
 *     et accepte N-1 connexions entrantes (in_fd, pour RECEVOIR).
 *   - 1 thread recepteur par pair + le thread principal (execute les commandes).
 *   - tout l'etat partage (horloge, file, acks) est protege par UN mutex.
 *   - on n'utilise que accept/connect/send/recv (donc hook.so les intercepte).
 */
#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <unistd.h>
#include <signal.h>
#include <pthread.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>

#define BASE_PORT 10000
#define MAX_PROCS 64

enum { MSG_REQ = 1, MSG_ACK = 2, MSG_REL = 3 };

/* Message sur le fil : 3 entiers 32 bits en ordre reseau */
typedef struct { uint32_t type, lc, pid; } msg_t;
/* Entree de la file : (horloge, id du demandeur) */
typedef struct { uint32_t lc, pid; } req_t;

static int N, me;

/* ---------- Etat partage (protege par mtx) ---------- */
static pthread_mutex_t mtx = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  cv  = PTHREAD_COND_INITIALIZER;

static uint32_t lc = 0;                 /* horloge de Lamport locale        */
static req_t    queue[MAX_PROCS];       /* file triee par ordre total (=>)  */
static int      qlen = 0;
static uint32_t ack_ts[MAX_PROCS];      /* plus grand ts d'ack recu de j    */
static int      releases_seen[MAX_PROCS]; /* nb de Rel recus de j (+ soi)   */
static int      total_releases = 0;     /* pour la terminaison              */
static int      total_locks = 0;        /* nb de "Lock" dans tout le fichier*/
static uint32_t my_lc = 0;              /* horloge de ma requete courante   */

static int out_fd[MAX_PROCS], in_fd[MAX_PROCS];

/* ---------- Entrees/sorties fiables ---------- */
static int send_all(int fd, const void *buf, size_t len) {
    const char *p = buf;
    while (len > 0) {
        ssize_t r = send(fd, p, len, MSG_NOSIGNAL);
        if (r <= 0) return -1;
        p += r; len -= r;
    }
    return 0;
}

static int recv_all(int fd, void *buf, size_t len) {
    char *p = buf;
    while (len > 0) {
        ssize_t r = recv(fd, p, len, 0);
        if (r <= 0) return -1;          /* 0 = pair ferme, <0 = erreur */
        p += r; len -= r;
    }
    return 0;
}

/* ---------- File d'attente (ordre total) ---------- */
static int before(req_t a, req_t b) {   /* a => b */
    return a.lc < b.lc || (a.lc == b.lc && a.pid < b.pid);
}

static void queue_insert(uint32_t l, uint32_t pid) {
    req_t r = { l, pid };
    int i = qlen++;
    while (i > 0 && before(r, queue[i - 1])) { queue[i] = queue[i - 1]; i--; }
    queue[i] = r;
}

static void queue_remove(uint32_t pid) {
    for (int i = 0; i < qlen; i++)
        if (queue[i].pid == pid) {
            memmove(&queue[i], &queue[i + 1], (qlen - i - 1) * sizeof(req_t));
            qlen--;
            return;
        }
}

/* ---------- Envoi (mtx DOIT etre tenu : serialise les send) ---------- */
static void send_msg(int to, uint32_t type, uint32_t ts) {
    msg_t m = { htonl(type), htonl(ts), htonl(me) };
    send_all(out_fd[to], &m, sizeof m);
}

static void broadcast(uint32_t type, uint32_t ts) {
    for (int j = 0; j < N; j++)
        if (j != me) send_msg(j, type, ts);
}

/* ---------- Thread recepteur (un par pair) ---------- */
static void *receiver(void *arg) {
    int j = (int)(intptr_t)arg;
    msg_t m;
    while (recv_all(in_fd[j], &m, sizeof m) == 0) {
        uint32_t type = ntohl(m.type), ts = ntohl(m.lc);

        pthread_mutex_lock(&mtx);
        lc = (lc > ts ? lc : ts) + 1;               /* regle de reception */
        switch (type) {
        case MSG_REQ:                               /* 2. Receive Request */
            queue_insert(ts, j);
            send_msg(j, MSG_ACK, ++lc);
            break;
        case MSG_ACK:
            if (ts > ack_ts[j]) ack_ts[j] = ts;
            break;
        case MSG_REL:                               /* 4. Receive Release */
            queue_remove(j);
            releases_seen[j]++;
            total_releases++;
            break;
        }
        pthread_cond_broadcast(&cv);
        pthread_mutex_unlock(&mtx);
    }
    return NULL;
}

/* ---------- Le verrou ---------- */
static int granted(void) {                          /* 5. Grant Resource */
    if (qlen == 0 || queue[0].pid != (uint32_t)me) return 0;
    for (int j = 0; j < N; j++)
        if (j != me && ack_ts[j] <= my_lc) return 0;
    return 1;
}

static void lock_acquire(void) {
    pthread_mutex_lock(&mtx);
    my_lc = ++lc;                                   /* 1. Request */
    queue_insert(my_lc, me);
    broadcast(MSG_REQ, my_lc);
    while (!granted()) pthread_cond_wait(&cv, &mtx);
    pthread_mutex_unlock(&mtx);
}

static void lock_release(void) {
    pthread_mutex_lock(&mtx);                       /* 3. Release */
    queue_remove(me);
    broadcast(MSG_REL, ++lc);
    releases_seen[me]++;
    total_releases++;
    pthread_cond_broadcast(&cv);
    pthread_mutex_unlock(&mtx);
}

/* ---------- Reseau ---------- */
static int make_socket(void) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) { perror("socket"); exit(1); }
    return fd;
}

static void setup_network(void) {
    int lfd = make_socket(), yes = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes);

    struct sockaddr_in a;
    memset(&a, 0, sizeof a);
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    a.sin_port = htons(BASE_PORT + me);
    if (bind(lfd, (struct sockaddr *)&a, sizeof a) < 0) { perror("bind"); exit(1); }
    if (listen(lfd, MAX_PROCS) < 0) { perror("listen"); exit(1); }

    /* Connexions sortantes : on reessaie tant que le pair n'ecoute pas */
    for (int j = 0; j < N; j++) {
        if (j == me) continue;
        struct sockaddr_in b = a;
        b.sin_port = htons(BASE_PORT + j);
        for (;;) {
            int fd = make_socket();
            if (connect(fd, (struct sockaddr *)&b, sizeof b) == 0) { out_fd[j] = fd; break; }
            close(fd);
            usleep(10000);
        }
        uint32_t id = htonl(me);                    /* poignee de main : mon id */
        if (send_all(out_fd[j], &id, sizeof id) < 0) { perror("send id"); exit(1); }
    }

    /* Connexions entrantes : le pair s'identifie par son id */
    for (int k = 0; k < N - 1; k++) {
        int fd = accept(lfd, NULL, NULL);
        uint32_t id;
        if (fd < 0 || recv_all(fd, &id, sizeof id) < 0) { perror("accept"); exit(1); }
        in_fd[ntohl(id)] = fd;
    }
    close(lfd);
}

/* ---------- Lecture du fichier de test ---------- */
typedef struct { int is_lock; int arg; } cmd_t;

static cmd_t *read_commands(const char *path, int *ncmds) {
    FILE *f = fopen(path, "r");
    if (!f) { perror("fopen test file"); exit(1); }
    char line[256];
    int cap = 16, n = 0, i, x;
    cmd_t *cmds = malloc(cap * sizeof *cmds);

    if (!fgets(line, sizeof line, f) || sscanf(line, "%d", &N) != 1) {
        fprintf(stderr, "fichier de test invalide\n"); exit(1);
    }
    while (fgets(line, sizeof line, f)) {
        int is_lock;
        if (sscanf(line, "%d Lock %d", &i, &x) == 2) is_lock = 1;
        else if (sscanf(line, "%d Wait %d", &i, &x) == 2) is_lock = 0;
        else continue;
        if (is_lock) total_locks++;             /* toutes commandes, tous processus */
        if (i != me) continue;
        if (n == cap) cmds = realloc(cmds, (cap *= 2) * sizeof *cmds);
        cmds[n].is_lock = is_lock;
        cmds[n].arg = x;
        n++;
    }
    fclose(f);
    *ncmds = n;
    return cmds;
}

int main(int argc, char **argv) {
    if (argc != 3) { fprintf(stderr, "Usage: %s <id> <file>\n", argv[0]); return 1; }
    me = atoi(argv[1]);
    signal(SIGPIPE, SIG_IGN);

    int ncmds;
    cmd_t *cmds = read_commands(argv[2], &ncmds);
    if (N > MAX_PROCS || me < 0 || me >= N) { fprintf(stderr, "id invalide\n"); return 1; }

    setup_network();
    for (int j = 0; j < N; j++) {
        if (j == me) continue;
        pthread_t t;
        pthread_create(&t, NULL, receiver, (void *)(intptr_t)j);
        pthread_detach(t);
    }

    int wait_count[MAX_PROCS] = { 0 };          /* Wait cumules par pair */
    for (int c = 0; c < ncmds; c++) {
        if (!cmds[c].is_lock) {                 /* "me Wait j" */
            if (cmds[c].arg >= 0 && cmds[c].arg < N) wait_count[cmds[c].arg]++;
            continue;
        }
        /* "me Lock X" : d'abord respecter les Wait, puis demander le verrou */
        pthread_mutex_lock(&mtx);
        for (;;) {
            int ok = 1;
            for (int j = 0; j < N; j++)
                if (releases_seen[j] < wait_count[j]) ok = 0;
            if (ok) break;
            pthread_cond_wait(&cv, &mtx);
        }
        pthread_mutex_unlock(&mtx);

        lock_acquire();
        char cmd[64];
        snprintf(cmd, sizeof cmd, "./critical %d %d", me, cmds[c].arg);
        if (system(cmd) != 0) fprintf(stderr, "critical a echoue\n");
        lock_release();
    }

    /* Terminaison : on reste en vie (pour repondre aux Req des autres)
     * jusqu'a avoir vu autant de Release que de Lock dans le fichier. */
    pthread_mutex_lock(&mtx);
    while (total_releases < total_locks) pthread_cond_wait(&cv, &mtx);
    pthread_mutex_unlock(&mtx);
    return 0;
}