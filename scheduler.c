#include "headers.h"

static int mq_id;
static SchedulingAlgorithm algo;
static int quantum, totalCount;

static PCB *all[MAX_PROCESSES];
static int allCount = 0, doneCount = 0;

static PCB *running = NULL;
static int qLeft = 0, rrLast = 0;

static FILE *log_file;
static float sumWTA = 0, sumWait = 0, sumWTA2 = 0;
static int sumRun = 0, finishT = 0;

typedef struct Node {
    PCB *p;
    struct Node *next;
} Node;

static Node *rq = NULL;

/* ---------- Ready Queue ---------- */
static bool before(PCB *a, PCB *b)
{
    if (algo == HPF) {
        if (a->priority != b->priority) return a->priority < b->priority;
        return a->arrivalTime < b->arrivalTime;
    }
    // SJN
    if (a->runningTime != b->runningTime) return a->runningTime < b->runningTime;
    return a->arrivalTime < b->arrivalTime;
}

static void rq_push(PCB *p)
{
    Node *n = (Node *)malloc(sizeof(Node));
    n->p = p; n->next = NULL;

    if (!rq) { rq = n; return; }

    // RR => FIFO
    if (algo == RR) {
        Node *t = rq;
        while (t->next) t = t->next;
        t->next = n;
        return;
    }

    // HPF/SJN => ordered insert
    if (before(p, rq->p)) { n->next = rq; rq = n; return; }

    Node *cur = rq;
    while (cur->next && !before(p, cur->next->p)) cur = cur->next;
    n->next = cur->next;
    cur->next = n;
}

static PCB *rq_pop(void)
{
    if (!rq) return NULL;
    Node *n = rq;
    PCB *p = n->p;
    rq = rq->next;
    free(n);
    return p;
}

/* ---------- Logging / Perf ---------- */
static void logEvent(PCB *p, const char *state, int t)
{
    fprintf(log_file, "At time %d process %d %s arr %d total %d remain %d wait %d",
            t, p->id, state, p->arrivalTime, p->runningTime, p->remainingTime, p->waitingTime);

    if (strcmp(state, "finished") == 0) {
        int TA = t - p->arrivalTime;
        float WTA = (float)TA / (float)p->runningTime;
        fprintf(log_file, " TA %d WTA %.2f", TA, WTA);

        sumWTA += WTA;
        sumWait += p->waitingTime;
        sumWTA2 += WTA * WTA;
        sumRun += p->runningTime;
    }

    fputc('\n', log_file);
    fflush(log_file);
}

static void writePerf(void)
{
    FILE *f = fopen("scheduler.perf", "w");
    if (!f) { perror("scheduler.perf"); return; }

    float cpu = (finishT > 0) ? ((float)sumRun / (float)finishT) * 100.0f : 0.0f;
    float avgWTA = 0, avgWait = 0, std = 0;

    if (doneCount > 0) {
        avgWTA = sumWTA / doneCount;
        avgWait = sumWait / doneCount;
        float var = (sumWTA2 / doneCount) - (avgWTA * avgWTA);
        if (var > 0) std = sqrt(var);
    }

    fprintf(f, "CPU utilization = %.2f%%\n", cpu);
    fprintf(f, "Avg WTA = %.2f\n", avgWTA);
    fprintf(f, "Avg Waiting = %.2f\n", avgWait);
    fprintf(f, "Std WTA = %.2f\n", std);
    fclose(f);
}

/* ---------- Context switch ---------- */
static void switchTo(PCB *oldP, PCB *newP, int t)
{
    if (oldP && oldP->state == RUNNING) {
        kill(oldP->pid, SIGSTOP);
        oldP->state = STOPPED;

        int ran = t - oldP->lastStopTime;
        oldP->remainingTime -= ran;
        if (oldP->remainingTime < 0) oldP->remainingTime = 0;

        logEvent(oldP, "stopped", t);

        if (oldP->remainingTime > 0) {
            oldP->lastStopTime = t;
            rq_push(oldP);
        }
    }

    if (!newP) { running = NULL; return; }

    if (!newP->started) {
        newP->started = true;
        newP->startTime = t;
        newP->waitingTime = t - newP->arrivalTime;
        logEvent(newP, "started", t);
    } else {
        newP->waitingTime += (t - newP->lastStopTime);
        logEvent(newP, "resumed", t);
    }

    kill(newP->pid, SIGCONT);
    newP->state = RUNNING;
    newP->lastStopTime = t;
    running = newP;

    if (algo == RR) { qLeft = quantum; rrLast = t; }
}

/* ---------- Scheduling ---------- */
static void schedHPF(int t)
{
    PCB *best = (rq ? rq->p : NULL);
    if (!best) return;

    if (running && running->state == RUNNING) {
        if (best->priority < running->priority) {
            rq_pop();
            switchTo(running, best, t);
        }
    } else {
        rq_pop();
        switchTo(NULL, best, t);
    }
}

static void schedSJN(int t)
{
    if (running && running->state == RUNNING) return;
    PCB *p = rq_pop();
    if (p) switchTo(NULL, p, t);
}

static void schedRR(int t)
{
    if (running && running->state == RUNNING) {
        int ran = t - rrLast;
        if (ran >= qLeft) {
            PCB *n = rq_pop();
            if (n) switchTo(running, n, t);
            else { qLeft = quantum; rrLast = t; }
        }
        return;
    }

    PCB *p = rq_pop();
    if (p) switchTo(NULL, p, t);
}

/* ---------- Receive + Termination ---------- */
static void recvNew(int t)
{
    struct msgbuff msg;

    while (msgrcv(mq_id, &msg, sizeof(msg.pData), 0, IPC_NOWAIT) != -1) {
        PCB *p = (PCB *)calloc(1, sizeof(PCB));
        p->id = msg.pData.id;
        p->arrivalTime = msg.pData.arrivalTime;
        p->priority = msg.pData.priority;
        p->runningTime = msg.pData.runningTime;
        p->remainingTime = p->runningTime;
        p->startTime = p->finishTime = -1;
        p->lastStopTime = t;
        p->state = READY;
        p->started = false;

        pid_t pid = fork();
        if (pid == 0) {
            char s[12];
            sprintf(s, "%d", p->runningTime);
            execl("./process.out", "process.out", s, NULL);
            perror("exec process");
            exit(1);
        } else if (pid > 0) {
            kill(pid, SIGSTOP);
            p->pid = pid;
            all[allCount++] = p;
            rq_push(p);
            printf("Process %d arrived at time %d\n", p->id, t);
        } else {
            perror("fork process");
            free(p);
        }
    }
}

static void checkDone(int t)
{
    int status;
    pid_t pid;

    while ((pid = waitpid(-1, &status, WNOHANG)) > 0) {
        for (int i = 0; i < allCount; i++) {
            if (all[i]->pid == pid) {
                all[i]->state = FINISHED;
                all[i]->finishTime = t;
                all[i]->remainingTime = 0;
                logEvent(all[i], "finished", t);
                doneCount++;
                if (running == all[i]) running = NULL;
                break;
            }
        }
    }
}

int main(int argc, char *argv[])
{
    initializeClock();

    if (argc < 4) {
        printf("Usage: scheduler <algorithm> <quantum> <total_processes>\n");
        releaseClock(false);
        return 1;
    }

    algo = (SchedulingAlgorithm)atoi(argv[1]);
    quantum = atoi(argv[2]);
    totalCount = atoi(argv[3]);

    printf("Scheduler started with algorithm %d, quantum %d, expecting %d processes\n",
           algo, quantum, totalCount);

    mq_id = msgget(MSGKEY, 0666);
    if (mq_id == -1) { perror("msgget"); releaseClock(false); return 1; }

    log_file = fopen("scheduler.log", "w");
    if (!log_file) { perror("scheduler.log"); releaseClock(false); return 1; }
    fprintf(log_file, "#At time x process y state arr w total z remain y wait k\n");

    int last = -1;
    while (doneCount < totalCount) {
        int t = getCurrentTime();
        if (t != last) {
            last = t;
            checkDone(t);
            recvNew(t);

            if (algo == HPF) schedHPF(t);
            else if (algo == SJN) schedSJN(t);
            else schedRR(t);
        }
        usleep(50000);
    }

    checkDone(getCurrentTime());
    finishT = getCurrentTime();

    fclose(log_file);
    writePerf();
    printf("Scheduler finished successfully.\n");

    releaseClock(false);
    return 0;
}
