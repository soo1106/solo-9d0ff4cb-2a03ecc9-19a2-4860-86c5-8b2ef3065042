/*
 * trigger_send.c — 触发程序 Linux ELF 样例（发送端 / 排查对照工具）
 *
 * 模拟光电检具产线上的“触发程序”：向检具进程发送带编号的信号。
 * 关键现象：只要目标进程存在且权限允许，sigqueue()/kill() 就返回 0，
 * 触发程序因此每次都报告“发送成功”；但普通信号在接收端暂停期间
 * 会被内核合并，发送成功 != 检具实际拍到。
 *
 * 用法：
 *   trigger_send <pid> <normal|realtime> [<sigqueue|kill>] <id> [<id> ...]
 *
 * 示例（配合 gauge_receiver 手工实验）：
 *   ./gauge_receiver --mode normal &            # 记下打印的 pid
 *   ./trigger_send <pid> normal sigqueue 11 12 21 22
 *
 * 每条发送输出一行 JSON；任一发送失败则以退出码 1 结束。
 */

#define _GNU_SOURCE
#include <errno.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

int main(int argc, char **argv) {
    if (argc < 5) {
        fprintf(stderr,
                "usage: %s <pid> <normal|realtime> <sigqueue|kill> "
                "<id> [<id> ...]\n",
                argv[0]);
        return 2;
    }

    pid_t pid = (pid_t)atoi(argv[1]);
    int realtime = !strcmp(argv[2], "realtime");
    int use_kill = !strcmp(argv[3], "kill");
    if (strcmp(argv[2], "normal") && !realtime) {
        fprintf(stderr, "bad mode '%s' (want normal|realtime)\n", argv[2]);
        return 2;
    }
    if (strcmp(argv[3], "sigqueue") && !use_kill) {
        fprintf(stderr, "bad transport '%s' (want sigqueue|kill)\n", argv[3]);
        return 2;
    }

    int sig = realtime ? SIGRTMIN : SIGUSR1;
    int failures = 0;

    for (int i = 4; i < argc; i++) {
        int id = atoi(argv[i]);
        int rc = -1;
        int saved_errno = 0;
        const char *method = use_kill ? "kill" : "sigqueue";

        if (use_kill) {
            rc = kill(pid, sig);
            saved_errno = errno;
        } else {
            union sigval val;
            val.sival_int = id;
            rc = sigqueue(pid, sig, val);
            saved_errno = errno;
        }

        int ok = (rc == 0);
        if (!ok) {
            failures++;
        }
        printf("{\"event\":\"send\",\"id\":%d,\"pid\":%d,\"signal\":%d,"
               "\"signal_name\":\"%s\",\"method\":\"%s\",\"ok\":%s,"
               "\"rc\":%d,\"errno\":%d,\"error\":\"%s\"}\n",
               id, (int)pid, sig, realtime ? "SIGRTMIN" : "SIGUSR1",
               method, ok ? "true" : "false", rc, saved_errno,
               ok ? "" : strerror(saved_errno));
        fflush(stdout);
    }

    return failures == 0 ? 0 : 1;
}
