#ifndef MONITOR_C
#define MONITOR_C

// ============================================================================
// monitor.c — background sampler that records CPU and memory usage so the
// fork / thread / select servers can be compared fairly.
//
// Writes metrics_<label>.csv every SAMPLE_SECONDS with columns:
//     Timestamp, CPU_Usage_Pct, VmRSS_KB, PSS_KB
// (Column names are unchanged so existing plotting scripts still work.)
// ============================================================================

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <time.h>
#include <pthread.h>
#include <dirent.h>
#include <sys/types.h>
#include <sys/resource.h>

// Sampling interval in milliseconds. Overridable at run time via the
// MONITOR_INTERVAL_MS environment variable: the default of 2 s gives only a
// handful of points across a 20 s benchmark, so run_bench.sh lowers it to
// produce usable curves without changing the code.
#define DEFAULT_SAMPLE_MS 2000

static long sample_interval_ms(void) {
    const char *env = getenv("MONITOR_INTERVAL_MS");
    if (env) {
        long v = atol(env);
        if (v >= 100 && v <= 60000) return v;   // clamp to something sane
    }
    return DEFAULT_SAMPLE_MS;
}

// ---------------------------------------------------------------------------
// CPU accounting.
//
// FIX: the original walked /proc and summed utime+stime for the parent plus
// its *currently living* direct children. When a forked child exited, its
// ticks vanished from the total, so `curr_ticks - prev_ticks` went negative and
// the CSV showed negative CPU percentages. It also missed grandchildren and
// mis-parsed any process whose comm field contains a space.
//
// getrusage() is monotonic and much simpler: RUSAGE_SELF covers this process
// and all its threads (thread/select servers), RUSAGE_CHILDREN accumulates the
// time of every child that has been reaped (fork server).
//
// NOTE: RUSAGE_CHILDREN only counts children that were waited for. The fork
// server therefore installs a real SIGCHLD handler calling waitpid() — setting
// SIGCHLD to SIG_IGN would auto-reap and silently discard their CPU time.
// ---------------------------------------------------------------------------
static double tv_to_sec(struct timeval tv) {
    return (double)tv.tv_sec + (double)tv.tv_usec / 1e6;
}

static double cpu_seconds_total(void) {
    struct rusage self, kids;
    double total = 0.0;
    if (getrusage(RUSAGE_SELF, &self) == 0)
        total += tv_to_sec(self.ru_utime) + tv_to_sec(self.ru_stime);
    if (getrusage(RUSAGE_CHILDREN, &kids) == 0)
        total += tv_to_sec(kids.ru_utime) + tv_to_sec(kids.ru_stime);
    return total;
}

// ---------------------------------------------------------------------------
// Memory accounting.
//
// VmRSS counts every resident page in full, so summing it over a process tree
// double-counts the pages children share with the parent — which is exactly
// the copy-on-write text, libc and the mmap'd client table. PSS divides each
// shared page by the number of processes mapping it, so summing PSS across the
// tree gives a true total.
//
// FIX: the original summed VmRSS across the tree (over-counted) but read PSS
// from the parent alone (under-counted), so neither column was usable for the
// fork-vs-thread comparison. Both are now summed over the same tree.
// ---------------------------------------------------------------------------
static long read_proc_field(const char *path, const char *key) {
    FILE *f = fopen(path, "r");
    if (!f) return 0;
    char line[256];
    long val = 0;
    size_t keylen = strlen(key);
    while (fgets(line, sizeof(line), f)) {
        if (strncmp(line, key, keylen) == 0) {
            if (sscanf(line + keylen, " %ld", &val) != 1) val = 0;
            break;
        }
    }
    fclose(f);
    return val;
}

static long read_pid_vmrss(pid_t pid) {
    char path[64];
    snprintf(path, sizeof(path), "/proc/%d/status", pid);
    return read_proc_field(path, "VmRSS:");
}

static long read_pid_pss(pid_t pid) {
    char path[64];
    snprintf(path, sizeof(path), "/proc/%d/smaps_rollup", pid);
    return read_proc_field(path, "Pss:");
}

static pid_t read_pid_ppid(pid_t pid) {
    char path[64];
    snprintf(path, sizeof(path), "/proc/%d/status", pid);
    long v = read_proc_field(path, "PPid:");
    return (pid_t)v;
}

// Sum a per-pid metric over root_pid and every process descended from it.
// Walking /proc once and following PPid links catches grandchildren too, which
// the original single-level scan missed.
static long sum_over_tree(pid_t root_pid, long (*metric)(pid_t)) {
    long total = metric(root_pid);

    DIR *proc = opendir("/proc");
    if (!proc) return total;

    struct dirent *entry;
    while ((entry = readdir(proc)) != NULL) {
        if (entry->d_name[0] < '1' || entry->d_name[0] > '9') continue;
        pid_t pid = (pid_t)atoi(entry->d_name);
        if (pid == root_pid) continue;

        // Climb the parent chain (bounded, so a stale/looping entry can't hang
        // the monitor thread).
        pid_t p = pid;
        for (int depth = 0; depth < 16; depth++) {
            p = read_pid_ppid(p);
            if (p <= 1) break;             // reached init, not our subtree
            if (p == root_pid) { total += metric(pid); break; }
        }
    }
    closedir(proc);
    return total;
}

// ---------------------------------------------------------------------------
// Sampling thread.
// ---------------------------------------------------------------------------
void *monitor_thread(void *arg) {
    const char *server_label = (const char *)arg;
    char filename[64];
    snprintf(filename, sizeof(filename), "metrics_%s.csv", server_label);

    FILE *csv = fopen(filename, "w");
    if (!csv) return NULL;
    fprintf(csv, "Timestamp,CPU_Usage_Pct,VmRSS_KB,PSS_KB\n");
    fclose(csv);

    pid_t our_pid = getpid();
    long interval_ms = sample_interval_ms();

    double prev_cpu = cpu_seconds_total();
    struct timespec prev_ts;
    clock_gettime(CLOCK_MONOTONIC, &prev_ts);

    while (1) {
        usleep((useconds_t)interval_ms * 1000);

        struct timespec now_ts;
        clock_gettime(CLOCK_MONOTONIC, &now_ts);
        double wall_sec = (double)(now_ts.tv_sec  - prev_ts.tv_sec)
                        + (double)(now_ts.tv_nsec - prev_ts.tv_nsec) / 1e9;

        double curr_cpu = cpu_seconds_total();
        double used_sec = curr_cpu - prev_cpu;
        if (used_sec < 0.0) used_sec = 0.0;   // defensive; should not happen now

        // Can exceed 100 on a multi-core machine (200% == two full cores).
        double cpu_pct = (wall_sec > 0.0) ? (used_sec / wall_sec) * 100.0 : 0.0;

        long vmrss = sum_over_tree(our_pid, read_pid_vmrss);
        long pss   = sum_over_tree(our_pid, read_pid_pss);

        csv = fopen(filename, "a");
        if (csv) {
            fprintf(csv, "%ld,%.2f,%ld,%ld\n", (long)time(NULL), cpu_pct, vmrss, pss);
            fclose(csv);
        }

        prev_cpu = curr_cpu;
        prev_ts  = now_ts;
    }
    return NULL;
}

void start_monitor(const char *server_type) {
    pthread_t tid;
    // The label is always a string literal from main(), so passing the pointer
    // straight through is safe — it outlives the thread.
    if (pthread_create(&tid, NULL, monitor_thread, (void *)server_type) == 0)
        pthread_detach(tid);
}

#endif // MONITOR_C
