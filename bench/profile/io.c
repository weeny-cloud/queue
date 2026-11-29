// Linux measurement build only. Observe libc calls without tracing every socket syscall.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <time.h>
#include <unistd.h>

struct metric { uint64_t calls, elapsed_ns, errors, buckets[32]; };
enum { FILE_SYNC, DATA_SYNC, FS_SYNC, MAPPED_FILE_SYNC, READ_AT, READ_AT64, N };
static struct metric *metrics;
static int (*next_fsync)(int), (*next_fdatasync)(int), (*next_syncfs)(int);
static int (*next_msync)(void *, size_t, int);
static ssize_t (*next_pread)(int, void *, size_t, off_t);
static ssize_t (*next_pread64)(int, void *, size_t, off64_t);

__attribute__((constructor)) static void setup(void) {
    next_fsync = dlsym(RTLD_NEXT, "fsync");
    next_fdatasync = dlsym(RTLD_NEXT, "fdatasync");
    next_syncfs = dlsym(RTLD_NEXT, "syncfs");
    next_msync = dlsym(RTLD_NEXT, "msync");
    next_pread = dlsym(RTLD_NEXT, "pread");
    next_pread64 = dlsym(RTLD_NEXT, "pread64");
    if (!next_fsync || !next_fdatasync || !next_syncfs || !next_msync ||
        !next_pread || !next_pread64) _exit(121);
    const char *path = getenv("BENCH_IO_FILE");
    if (!path) return;
    int fd = open(path, O_RDWR | O_CREAT | O_EXCL, 0644);
    size_t size = N * sizeof(*metrics);
    if (fd < 0 || ftruncate(fd, size)) _exit(122);
    metrics = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (metrics == MAP_FAILED) _exit(123);
    close(fd);
}
static uint64_t timestamp(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}
static void record(int op, uint64_t start, int failed) {
    int saved = errno;
    uint64_t elapsed = timestamp() - start;
    uint64_t us = elapsed / 1000;
    unsigned b = us ? 64u - __builtin_clzll(us) : 0u;
    if (b > 31) b = 31;
    __atomic_fetch_add(&metrics[op].calls, 1, __ATOMIC_RELAXED);
    __atomic_fetch_add(&metrics[op].elapsed_ns, elapsed, __ATOMIC_RELAXED);
    __atomic_fetch_add(&metrics[op].buckets[b], 1, __ATOMIC_RELAXED);
    if (failed) __atomic_fetch_add(&metrics[op].errors, 1, __ATOMIC_RELAXED);
    errno = saved;
}
#define MEASURE(op, call) do { \
    if (!metrics) return (call); \
    uint64_t start = timestamp(); \
    __typeof__(call) result = (call); \
    record(op, start, result < 0); \
    return result; \
} while (0)

int fsync(int fd) { MEASURE(FILE_SYNC, next_fsync(fd)); }
int fdatasync(int fd) { MEASURE(DATA_SYNC, next_fdatasync(fd)); }
int syncfs(int fd) { MEASURE(FS_SYNC, next_syncfs(fd)); }
int msync(void *p, size_t size, int flags) {
    if (!(flags & MS_SYNC)) return next_msync(p, size, flags);
    MEASURE(MAPPED_FILE_SYNC, next_msync(p, size, flags));
}
ssize_t pread(int fd, void *p, size_t n, off_t offset) {
    MEASURE(READ_AT, next_pread(fd, p, n, offset));
}
ssize_t pread64(int fd, void *p, size_t n, off64_t offset) {
    MEASURE(READ_AT64, next_pread64(fd, p, n, offset));
}
