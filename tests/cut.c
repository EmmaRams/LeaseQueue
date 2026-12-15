// LD_PRELOAD library for the private lq_cut test hook ONLY.
// Drop the current unsynced append by restoring the last synced file length.
// A phase-3 crash preserves the write but loses the response.
#include <stdlib.h>
#include <unistd.h>
static long count;
void lq_cut(int fd, long long base, int phase) {
    const char *target = getenv("LQ_CUT");
    if (!target || ++count != strtol(target, NULL, 10)) return;
    if (phase == 2 && (ftruncate(fd, base) != 0 || fsync(fd) != 0))
        _exit(98);
    _exit(90 + phase);
}
