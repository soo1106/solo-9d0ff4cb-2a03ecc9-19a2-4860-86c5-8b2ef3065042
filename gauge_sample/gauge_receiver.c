/*
 * gauge_receiver.c — 光电检具 Linux ELF 样例（接收端 / 被测对象）
 *
 * 用途：
 *   模拟一台“光电检具”的触发接收程序。排查服务（diagnose_api）每轮
 *   启动一个本进程，通过 stdin 命令控制其“暂停接收 / 恢复排空”，
 *   并以信号方式向它发送带编号的触发：
 *
 *     - --mode normal   : 普通信号 SIGUSR1(10)。标准信号不排队，
 *                         暂停（信号阻塞）期间重复发送会被内核合并，
 *                         只保留第一个待决实例的 siginfo（编号 11）。
 *     - --mode realtime : 实时信号 SIGRTMIN(34)。实时信号排队，
 *                         每个 sigqueue 实例都会按发送顺序投递。
 *
 *   触发编号通过 sigqueue() 的 union sigval.sival_int 携带。
 *
 * 协议（stdout 输出 JSON Lines，每行一个事件；同时追加到
 *   --state-dir/receipts.jsonl）：
 *     {"event":"ready", ...}            进程启动、信号已阻塞
 *     {"event":"paused", ...}           进入暂停接收状态，等待 RESUME
 *     {"event":"received","order":N,"id":ID,...}   按实收顺序
 *     {"event":"exit_before_drain",...} 模拟排空前崩溃退出
 *     {"event":"drained","received_count":N,"received_order":[...]}
 *
 * stdin 命令（行文本）：
 *     RESUME   开始排空（sigtimedwait 循环取走待决信号）
 *     PING     回 {"event":"pong"}
 *     QUIT     退出
 *
 * 编译：见同目录 Makefile 或 scripts/build_elf.sh
 *   gcc -O2 -Wall -Wextra -std=c11 -D_GNU_SOURCE \
 *       -o gauge_receiver gauge_receiver.c
 */

#define _GNU_SOURCE
#include <errno.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#define MAX_ORDER_IDS 4096

static int g_exit_before_drain = 0;
static int g_drain_idle_ms = 400;
static FILE *g_receipt_log = NULL;

static long now_monotonic_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long)ts.tv_sec * 1000L + ts.tv_nsec / 1000000L;
}

/* 输出一行 JSON 事件到 stdout（立即 flush），并镜像到收据日志。 */
static void emit_event(const char *json) {
    fputs(json, stdout);
    fputc('\n', stdout);
    fflush(stdout);
    if (g_receipt_log != NULL) {
        fputs(json, g_receipt_log);
        fputc('\n', g_receipt_log);
        fflush(g_receipt_log);
    }
}

static void emitf(const char *fmt, ...) {
    char buf[2048];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(buf, sizeof(buf), fmt, ap);
    va_end(ap);
    emit_event(buf);
}

/* 兜底：被 SIGTERM/SIGINT 终止时也留下一行事件（write 是异步信号安全的）。 */
static void on_terminate(int sig) {
    const char msg[] = "{\"event\":\"signal_terminated\"}\n";
    ssize_t r = write(STDOUT_FILENO, msg, sizeof(msg) - 1);
    (void)r;
    _exit(128 + sig);
}

static void usage(const char *prog) {
    fprintf(stderr,
            "usage: %s [--mode normal|realtime] [--state-dir DIR]\n"
            "                 [--exit-before-drain] [--drain-idle-ms MS]\n"
            "                 [--help]\n",
            prog);
}

int main(int argc, char **argv) {
    const char *mode = "normal";
    const char *state_dir = NULL;

    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--mode") && i + 1 < argc) {
            mode = argv[++i];
        } else if (!strcmp(argv[i], "--state-dir") && i + 1 < argc) {
            state_dir = argv[++i];
        } else if (!strcmp(argv[i], "--exit-before-drain")) {
            g_exit_before_drain = 1;
        } else if (!strcmp(argv[i], "--drain-idle-ms") && i + 1 < argc) {
            g_drain_idle_ms = atoi(argv[++i]);
            if (g_drain_idle_ms < 10) g_drain_idle_ms = 10;
            if (g_drain_idle_ms > 10000) g_drain_idle_ms = 10000;
        } else if (!strcmp(argv[i], "--help") || !strcmp(argv[i], "-h")) {
            usage(argv[0]);
            return 0;
        } else {
            fprintf(stderr, "unknown argument: %s\n", argv[i]);
            usage(argv[0]);
            return 2;
        }
    }

    int is_realtime = !strcmp(mode, "realtime");
    if (strcmp(mode, "normal") && !is_realtime) {
        fprintf(stderr, "invalid --mode '%s' (want normal|realtime)\n", mode);
        return 2;
    }

    const int trig_sig = is_realtime ? SIGRTMIN : SIGUSR1;
    const char *sig_name = is_realtime ? "SIGRTMIN" : "SIGUSR1";

    if (state_dir != NULL) {
        char path[4096];
        snprintf(path, sizeof(path), "%s/receipts.jsonl", state_dir);
        g_receipt_log = fopen(path, "a");
        if (g_receipt_log == NULL) {
            /* 日志打不开不应影响信号实验本身，仅在 stderr 提示。 */
            fprintf(stderr, "gauge_receiver: cannot open %s: %s\n",
                    path, strerror(errno));
        }
    }

    struct sigaction term_sa;
    memset(&term_sa, 0, sizeof(term_sa));
    term_sa.sa_handler = on_terminate;
    sigemptyset(&term_sa.sa_mask);
    sigaction(SIGTERM, &term_sa, NULL);
    sigaction(SIGINT, &term_sa, NULL);

    /*
     * 关键：在发布 ready 之前就阻塞触发信号。此后发送方的 sigqueue
     * 全部进入“待决”状态——普通信号被内核合并，实时信号逐条排队。
     * 排空阶段用 sigtimedwait 在保持阻塞的同时取走待决信号
     * （这是 sigwait 系列的标准用法，避免解除阻塞后按默认处置终止）。
     */
    sigset_t trig_set;
    sigemptyset(&trig_set);
    sigaddset(&trig_set, trig_sig);
    if (sigprocmask(SIG_BLOCK, &trig_set, NULL) != 0) {
        fprintf(stderr, "sigprocmask(BLOCK) failed: %s\n", strerror(errno));
        return 1;
    }

    emitf("{\"event\":\"ready\",\"pid\":%d,\"mode\":\"%s\","
          "\"signal\":%d,\"signal_name\":\"%s\",\"ts_ms\":%ld}",
          (int)getpid(), mode, trig_sig, sig_name, now_monotonic_ms());
    emitf("{\"event\":\"paused\",\"phase\":\"receiving_paused\","
          "\"blocked_signal\":%d,\"signal_name\":\"%s\"}",
          trig_sig, sig_name);

    /* 等待排查服务下达 RESUME（也接受 PING/QUIT）。 */
    char line[256];
    int resumed = 0;
    while (fgets(line, sizeof(line), stdin) != NULL) {
        /* 去掉行尾空白 */
        size_t len = strlen(line);
        while (len > 0 && (line[len - 1] == '\n' || line[len - 1] == '\r' ||
                           line[len - 1] == ' ' || line[len - 1] == '\t')) {
            line[--len] = '\0';
        }
        if (!strcmp(line, "RESUME")) {
            resumed = 1;
            break;
        } else if (!strcmp(line, "PING")) {
            emit_event("{\"event\":\"pong\"}");
        } else if (!strcmp(line, "QUIT")) {
            emit_event("{\"event\":\"quit\"}");
            return 0;
        }
    }

    if (!resumed) {
        if (feof(stdin)) {
            emit_event("{\"event\":\"stdin_closed\",\"action\":\"exit\"}");
        }
        return 0;
    }

    emitf("{\"event\":\"resuming\",\"mode\":\"%s\",\"signal\":%d,"
          "\"drain_idle_ms\":%d,\"exit_before_drain\":%d,\"ts_ms\":%ld}",
          mode, trig_sig, g_drain_idle_ms, g_exit_before_drain,
          now_monotonic_ms());

    static int received_ids[MAX_ORDER_IDS];
    int order = 0;
    struct timespec idle_to;
    idle_to.tv_sec = g_drain_idle_ms / 1000;
    idle_to.tv_nsec = (long)(g_drain_idle_ms % 1000) * 1000000L;

    for (;;) {
        siginfo_t info;
        memset(&info, 0, sizeof(info));
        int rc = sigtimedwait(&trig_set, &info, &idle_to);
        if (rc < 0) {
            if (errno == EAGAIN) {
                /* 空闲超时：本轮待决信号已排空。 */
                break;
            }
            if (errno == EINTR) {
                continue;
            }
            emitf("{\"event\":\"drain_error\",\"error\":\"%s\",\"errno\":%d}",
                  strerror(errno), errno);
            break;
        }

        int trigger_id = info.si_value.sival_int;
        order++;
        if (order <= MAX_ORDER_IDS) {
            received_ids[order - 1] = trigger_id;
        }
        emitf("{\"event\":\"received\",\"order\":%d,\"id\":%d,"
              "\"signal\":%d,\"si_code\":%d,\"sender_pid\":%d,"
              "\"ts_ms\":%ld}",
              order, trigger_id, rc, (int)info.si_code,
              (int)info.si_pid, now_monotonic_ms());

        /*
         * 故障注入：样例接收端在“确认排空”之前退出（模拟检具进程
         * 崩溃/被看门狗杀掉）。排查服务因此不能把未收到的编号判为
         * 合并，只能保留为“待核”。
         */
        if (g_exit_before_drain && order >= 1) {
            emitf("{\"event\":\"exit_before_drain\",\"reason\":"
                  "\"simulated_receiver_crash\","
                  "\"received_so_far\":%d,\"ts_ms\":%ld}",
                  order, now_monotonic_ms());
            fflush(stdout);
            if (g_receipt_log != NULL) {
                fflush(g_receipt_log);
            }
            _exit(2);
        }
    }

    /* 构造实收顺序数组 JSON。 */
    char order_json[4096];
    int pos = snprintf(order_json, sizeof(order_json), "[");
    for (int i = 0; i < order && pos < (int)sizeof(order_json) - 8; i++) {
        pos += snprintf(order_json + pos, sizeof(order_json) - (size_t)pos,
                       "%s%d", i == 0 ? "" : ",", received_ids[i]);
    }
    if (order > 0) {
        snprintf(order_json + pos, sizeof(order_json) - (size_t)pos, "]");
    } else {
        snprintf(order_json, sizeof(order_json), "[]");
    }

    emitf("{\"event\":\"drained\",\"received_count\":%d,"
          "\"received_order\":%s,\"ts_ms\":%ld}",
          order, order_json, now_monotonic_ms());

    if (g_receipt_log != NULL) {
        fclose(g_receipt_log);
        g_receipt_log = NULL;
    }
    return 0;
}
