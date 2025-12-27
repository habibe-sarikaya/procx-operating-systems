#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
#include <fcntl.h>
#include <signal.h>
#include <pthread.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <semaphore.h>
#include <time.h>
#include <mqueue.h>

/* IMPORTANT: IPC object names kept the same (project/spec compatibility) */
#define SHM_NAME "/procx_shm"
#define SEM_NAME "/procx_sem"

#define MQ_BASE_NAME "/procx_mq"
#define MQ_NAME_MAX  64

#define MAX_PROCESSES 50
#define MAX_CLIENTS   32
#define CMD_MAX       256

typedef enum { RUNMODE_ATTACHED = 0, RUNMODE_DETACHED = 1 } RunMode;
typedef enum { RUNSTAT_RUNNING  = 0, RUNSTAT_TERMINATED = 1 } RunStatus;

typedef struct {
    pid_t pid;
    pid_t owner_pid;
    char command[CMD_MAX];
    RunMode mode;
    RunStatus status;
    time_t start_time;
    int is_active;
} ProcEntry;

typedef struct {
    ProcEntry processes[MAX_PROCESSES];
    int process_count;

    pid_t clients[MAX_CLIENTS];
    int client_count;
} GlobalState;

typedef struct {
    int command;        // 1 start, 2 terminate
    pid_t sender_pid;
    pid_t target_pid;
} IpcPacket;

enum { OP_START = 1, OP_TERMINATE = 2 };

static volatile sig_atomic_t s_alive = 1;

static int s_shm_fd = -1;
static GlobalState *s_state = NULL;
static sem_t *s_sem = SEM_FAILED;

static pthread_t s_th_monitor;
static pthread_t s_th_ipc;

static mqd_t s_mq_rx = (mqd_t)-1;
static char s_my_mq_name[MQ_NAME_MAX];

static char **parse_cmdline_to_argv(const char *cmdline, int *argc_out);
static void free_argv(char **argv);

static void sig_handler(int sig) {
    (void)sig;
    s_alive = 0;
}

static void fatal(const char *msg) {
    perror(msg);
    exit(EXIT_FAILURE);
}

static void shm_lock(void) {
    if (sem_wait(s_sem) == -1) fatal("sem_wait");
}

static void shm_unlock(void) {
    if (sem_post(s_sem) == -1) fatal("sem_post");
}

static void format_queue_name(pid_t pid, char out[MQ_NAME_MAX]) {
    snprintf(out, MQ_NAME_MAX, "%s_%d", MQ_BASE_NAME, (int)pid);
}

static void ipc_setup(void) {
    // POSIX semaphore
    s_sem = sem_open(SEM_NAME, O_CREAT, 0666, 1);
    if (s_sem == SEM_FAILED) fatal("sem_open");

    // POSIX shared memory
    s_shm_fd = shm_open(SHM_NAME, O_CREAT | O_RDWR, 0666);
    if (s_shm_fd == -1) fatal("shm_open");

    struct stat st;
    if (fstat(s_shm_fd, &st) == -1) fatal("fstat");

    if ((size_t)st.st_size < sizeof(GlobalState)) {
        if (ftruncate(s_shm_fd, sizeof(GlobalState)) == -1) fatal("ftruncate");
    }

    s_state = mmap(NULL, sizeof(GlobalState), PROT_READ | PROT_WRITE, MAP_SHARED, s_shm_fd, 0);
    if (s_state == MAP_FAILED) fatal("mmap");

    // sanitize shared memory if corrupted
    shm_lock();
    if (s_state->process_count < 0 || s_state->process_count > MAX_PROCESSES ||
        s_state->client_count  < 0 || s_state->client_count  > MAX_CLIENTS) {
        memset(s_state, 0, sizeof(GlobalState));
    }
    shm_unlock();

    // POSIX MQ per-client: /procx_mq_<pid>
    format_queue_name(getpid(), s_my_mq_name);

    // ensure no stale queue with same name
    (void)mq_unlink(s_my_mq_name);

    struct mq_attr attr;
    memset(&attr, 0, sizeof(attr));
    attr.mq_maxmsg  = 10;
    attr.mq_msgsize = sizeof(IpcPacket);

    s_mq_rx = mq_open(s_my_mq_name, O_CREAT | O_RDONLY | O_NONBLOCK, 0666, &attr);
    if (s_mq_rx == (mqd_t)-1) fatal("mq_open (read)");
}

static void client_add(pid_t me) {
    shm_lock();
    for (int i = 0; i < s_state->client_count; i++) {
        if (s_state->clients[i] == me) {
            shm_unlock();
            return;
        }
    }
    if (s_state->client_count < MAX_CLIENTS) {
        s_state->clients[s_state->client_count++] = me;
    }
    shm_unlock();
}

static void client_remove(pid_t me) {
    shm_lock();
    for (int i = 0; i < s_state->client_count; i++) {
        if (s_state->clients[i] == me) {
            s_state->clients[i] = s_state->clients[s_state->client_count - 1];
            s_state->client_count--;
            break;
        }
    }
    shm_unlock();
}

static void ipc_broadcast(int cmd, pid_t sender, pid_t target_pid) {
    pid_t clients[MAX_CLIENTS];
    int n = 0;

    shm_lock();
    n = s_state->client_count;
    if (n > MAX_CLIENTS) n = MAX_CLIENTS;
    for (int i = 0; i < n; i++) clients[i] = s_state->clients[i];
    shm_unlock();

    for (int i = 0; i < n; i++) {
        pid_t cpid = clients[i];
        if (cpid <= 0) continue;

        char qname[MQ_NAME_MAX];
        format_queue_name(cpid, qname);

        mqd_t mq = mq_open(qname, O_WRONLY | O_NONBLOCK);
        if (mq == (mqd_t)-1) {
            // Client may have exited; ignore
            continue;
        }

        IpcPacket m;
        m.command    = cmd;
        m.sender_pid = sender;
        m.target_pid = target_pid;

        (void)mq_send(mq, (const char*)&m, sizeof(m), 0);
        (void)mq_close(mq);
    }
}

static int proc_add(pid_t pid, pid_t owner, const char *cmd, RunMode mode) {
    int added = 0;
    shm_lock();

    for (int i = 0; i < MAX_PROCESSES; i++) {
        if (!s_state->processes[i].is_active) {
            s_state->processes[i].pid = pid;
            s_state->processes[i].owner_pid = owner;

            // avoids strncpy truncation warning and guarantees NUL-termination
            snprintf(s_state->processes[i].command, CMD_MAX, "%s", cmd);

            s_state->processes[i].mode = mode;
            s_state->processes[i].status = RUNSTAT_RUNNING;
            s_state->processes[i].start_time = time(NULL);
            s_state->processes[i].is_active = 1;

            s_state->process_count++;
            added = 1;
            break;
        }
    }

    shm_unlock();
    return added;
}

static void proc_remove(pid_t pid) {
    shm_lock();
    for (int i = 0; i < MAX_PROCESSES; i++) {
        if (s_state->processes[i].is_active && s_state->processes[i].pid == pid) {
            s_state->processes[i].is_active = 0;
            if (s_state->process_count > 0) s_state->process_count--;
            break;
        }
    }
    shm_unlock();
}

static void kill_attached_owned(pid_t owner) {
    shm_lock();
    for (int i = 0; i < MAX_PROCESSES; i++) {
        ProcEntry *p = &s_state->processes[i];
        if (p->is_active && p->owner_pid == owner && p->mode == RUNMODE_ATTACHED) {
            (void)kill(p->pid, SIGTERM);
        }
    }
    shm_unlock();
}

static char **parse_cmdline_to_argv(const char *cmdline, int *argc_out) {
    char *buf = strdup(cmdline);
    if (!buf) return NULL;

    int cap = 16, argc = 0;
    char **argv = calloc(cap, sizeof(char*));
    if (!argv) { free(buf); return NULL; }

    char *saveptr = NULL;
    char *tok = strtok_r(buf, " \t\r\n", &saveptr);
    while (tok) {
        if (argc + 1 >= cap) {
            cap *= 2;
            char **tmp = realloc(argv, cap * sizeof(char*));
            if (!tmp) { free_argv(argv); free(buf); return NULL; }
            argv = tmp;
        }
        argv[argc++] = strdup(tok);
        tok = strtok_r(NULL, " \t\r\n", &saveptr);
    }
    argv[argc] = NULL;

    free(buf);
    if (argc_out) *argc_out = argc;
    return argv;
}

static void free_argv(char **argv) {
    if (!argv) return;
    for (int i = 0; argv[i]; i++) free(argv[i]);
    free(argv);
}

static void ui_run_program(void) {
    char cmdline[CMD_MAX];
    printf("Enter the command to run: ");
    fflush(stdout);

    if (!fgets(cmdline, sizeof(cmdline), stdin)) return;
    cmdline[strcspn(cmdline, "\n")] = 0;
    if (strlen(cmdline) == 0) {
        printf("[ERROR] Empty command.\n");
        return;
    }

    int mode_in = 0;
    printf("Choose running mode (0: Attached, 1: Detached): ");
    fflush(stdout);
    if (scanf("%d", &mode_in) != 1) {
        while (getchar() != '\n') {}
        printf("[ERROR] Invalid input.\n");
        return;
    }
    while (getchar() != '\n') {}
    RunMode mode = (mode_in == 1) ? RUNMODE_DETACHED : RUNMODE_ATTACHED;

    int argc = 0;
    char **argv = parse_cmdline_to_argv(cmdline, &argc);
    if (!argv || argc == 0) {
        printf("[ERROR] Failed to parse command.\n");
        free_argv(argv);
        return;
    }

    pid_t child = fork();
    if (child < 0) {
        perror("fork");
        free_argv(argv);
        return;
    }

    if (child == 0) {
        if (mode == RUNMODE_DETACHED) {
            (void)setsid();
            int devnull = open("/dev/null", O_RDWR);
            if (devnull != -1) {
                dup2(devnull, STDIN_FILENO);
                dup2(devnull, STDOUT_FILENO);
                dup2(devnull, STDERR_FILENO);
                if (devnull > 2) close(devnull);
            }
        }
        execvp(argv[0], argv);
        perror("execvp");
        _exit(127);
    }

    if (!proc_add(child, getpid(), cmdline, mode)) {
        printf("[WARN] Process table full. (max %d)\n", MAX_PROCESSES);
    } else {
        printf("[SUCCESS] Process started: PID %d\n", child);
        ipc_broadcast(OP_START, getpid(), child);
    }

    free_argv(argv);
}

static void ui_list_programs(void) {
    shm_lock();

    printf("╔═══════════════════════════════════════════════════════════════╗\n");
    printf("║ RUNNING PROGRAMS                                              ║\n");
    printf("╠═══════════════════════════════════════════════════════════════╣\n");
    printf("║ PID     │ Command                    │ Mode     │ Owner   │ Time  ║\n");
    printf("╠═══════════════════════════════════════════════════════════════╣\n");

    int total = 0;
    time_t now = time(NULL);

    for (int i = 0; i < MAX_PROCESSES; i++) {
        ProcEntry *p = &s_state->processes[i];
        if (!p->is_active) continue;

        long elapsed = (long)difftime(now, p->start_time);
        const char *mode_s = (p->mode == RUNMODE_DETACHED) ? "Detached" : "Attached";

        char cmd_show[25];
        snprintf(cmd_show, sizeof(cmd_show), "%-.24s", p->command);

        printf("║ %-6d │ %-24s │ %-8s │ %-7d │ %-4lds ║\n",
               p->pid, cmd_show, mode_s, p->owner_pid, elapsed);
        total++;
    }

    printf("╚═══════════════════════════════════════════════════════════════╝\n");
    printf("Total: %d processes\n", total);

    shm_unlock();
}

static void ui_terminate_program(void) {
    pid_t pid;
    printf("Process PID to terminate: ");
    fflush(stdout);

    if (scanf("%d", &pid) != 1) {
        while (getchar() != '\n') {}
        printf("[ERROR] Invalid PID.\n");
        return;
    }
    while (getchar() != '\n') {}

    if (kill(pid, SIGTERM) == -1) {
        printf("[ERROR] kill(SIGTERM) failed for PID %d: %s\n", pid, strerror(errno));
    } else {
        printf("[INFO] Signal SIGTERM sent to Process %d\n", pid);
    }

    // proc_remove(pid);
    ipc_broadcast(OP_TERMINATE, getpid(), pid);
}

static void *th_monitor_fn(void *arg) {
    (void)arg;
    pid_t me = getpid();

    while (s_alive) {
        pid_t to_remove[MAX_PROCESSES];
        int n_remove = 0;

        shm_lock();
        for (int i = 0; i < MAX_PROCESSES; i++) {
            ProcEntry *p = &s_state->processes[i];
            if (!p->is_active) continue;

            int dead = 0;

            if (p->owner_pid == me) {
                int st = 0;
                pid_t r = waitpid(p->pid, &st, WNOHANG);
                if (r == p->pid) {
                    dead = 1;
                } else if (r == -1 && errno == ECHILD) {
                    if (kill(p->pid, 0) == -1 && errno == ESRCH) dead = 1;
                }
            } else {
                if (kill(p->pid, 0) == -1 && errno == ESRCH) dead = 1;
            }

            if (dead) to_remove[n_remove++] = p->pid;
        }
        shm_unlock();

        for (int i = 0; i < n_remove; i++) {
            pid_t pid = to_remove[i];
            printf("[MONITOR] Process %d was terminated\n", pid);
            proc_remove(pid);
            ipc_broadcast(OP_TERMINATE, me, pid);
        }

        for (int i = 0; i < 20 && s_alive; i++) usleep(100000);
    }

    return NULL;
}

static void *th_ipc_fn(void *arg) {
    (void)arg;

    while (s_alive) {
        IpcPacket m;
        ssize_t r = mq_receive(s_mq_rx, (char*)&m, sizeof(m), NULL);
        if (r >= 0) {
            if (m.sender_pid == getpid()) continue;

            if (m.command == OP_START) {
                printf("[IPC] New process started: PID %d\n", m.target_pid);
            } else if (m.command == OP_TERMINATE) {
                printf("[IPC] Process terminated: PID %d\n", m.target_pid);
            }
        } else {
            if (errno != EAGAIN) {
                // ignore and continue
            }
            usleep(200000);
        }
    }
    return NULL;
}

static void ui_print_menu(void) {
    printf("╔════════════════════════════════════╗\n");
    printf("║ ProcX v1.0                         ║\n");
    printf("╠════════════════════════════════════╣\n");
    printf("║ 1. Run a new program               ║\n");
    printf("║ 2. List running programs           ║\n");
    printf("║ 3. Terminate a program             ║\n");
    printf("║ 0. Exit                            ║\n");
    printf("╚════════════════════════════════════╝\n");
}

static void app_cleanup(void) {
    pid_t me = getpid();

    kill_attached_owned(me);
    client_remove(me);

    if (s_mq_rx != (mqd_t)-1) mq_close(s_mq_rx);
    mq_unlink(s_my_mq_name);

    if (s_state && s_state != MAP_FAILED) munmap(s_state, sizeof(GlobalState));
    if (s_shm_fd != -1) close(s_shm_fd);
    if (s_sem != SEM_FAILED) sem_close(s_sem);
}

int main(void) {
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = sig_handler;
    sigaction(SIGINT,  &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGHUP,  &sa, NULL);

    ipc_setup();
    client_add(getpid());

    if (pthread_create(&s_th_monitor, NULL, th_monitor_fn, NULL) != 0) fatal("pthread_create monitor");
    if (pthread_create(&s_th_ipc, NULL, th_ipc_fn, NULL) != 0) fatal("pthread_create ipc");

    while (s_alive) {
        ui_print_menu();
        printf("Your choice: ");
        fflush(stdout);

        int choice;
        if (scanf("%d", &choice) != 1) {
            while (getchar() != '\n') {}
            continue;
        }
        while (getchar() != '\n') {}

        switch (choice) {
            case 1: ui_run_program(); break;
            case 2: ui_list_programs(); break;
            case 3: ui_terminate_program(); break;
            case 0: s_alive = 0; break;
            default: printf("[ERROR] Invalid choice.\n"); break;
        }
    }

    pthread_join(s_th_monitor, NULL);
    pthread_join(s_th_ipc, NULL);

    app_cleanup();
    return 0;
}
