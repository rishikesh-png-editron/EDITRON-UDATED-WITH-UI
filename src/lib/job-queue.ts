/**
 * In-process job limiter for heavy work (AI cut, transcription, rendering).
 *
 * The server has only a few CPU cores. Without a limit, every user request
 * starts its own Python/ffmpeg process at the same time, which slows everyone
 * down and can run the server out of memory. This module lets at most
 * MAX_CONCURRENT_JOBS heavy jobs run at once; the rest wait in line (FIFO).
 * When the line is already MAX_QUEUED_JOBS long, new requests are refused
 * with a "server busy" error so the caller can retry later.
 *
 * All API routes run inside one Node.js process, so one shared limiter here
 * covers every route that uses it.
 *
 * Settings (environment variables):
 *   MAX_CONCURRENT_JOBS  how many heavy jobs may run at once (default 2, one per CPU core on a KVM 2)
 *   MAX_QUEUED_JOBS      how many jobs may wait in line (default 20)
 *   JOB_QUEUE_WAIT_MS    longest time a job may wait for its turn (default 30 min)
 */

function readPositiveInt(name: string, fallback: number): number {
  const raw = process.env[name];
  const value = raw ? parseInt(raw, 10) : NaN;
  return Number.isFinite(value) && value > 0 ? value : fallback;
}

export class QueueFullError extends Error {
  readonly retryAfterSeconds: number;
  constructor(message: string, retryAfterSeconds = 60) {
    super(message);
    this.name = "QueueFullError";
    this.retryAfterSeconds = retryAfterSeconds;
  }
}

type Waiter = {
  resolve: () => void;
  reject: (err: Error) => void;
  timer: ReturnType<typeof setTimeout> | null;
};

export class JobLimiter {
  private running = 0;
  private readonly waiting: Waiter[] = [];

  constructor(
    private readonly maxConcurrent: number,
    private readonly maxQueued: number,
    private readonly maxWaitMs: number
  ) {}

  /** Number of jobs running right now and waiting in line. */
  stats() {
    return {
      running: this.running,
      waiting: this.waiting.length,
      maxConcurrent: this.maxConcurrent,
      maxQueued: this.maxQueued,
    };
  }

  /** Run `job` when a slot is free. Throws QueueFullError if the line is full or the wait is too long. */
  async run<T>(job: () => Promise<T>): Promise<T> {
    await this.acquire();
    try {
      return await job();
    } finally {
      this.release();
    }
  }

  private acquire(): Promise<void> {
    if (this.running < this.maxConcurrent) {
      this.running++;
      return Promise.resolve();
    }
    if (this.waiting.length >= this.maxQueued) {
      return Promise.reject(
        new QueueFullError("The server is busy processing other videos. Please try again in a few minutes.")
      );
    }
    return new Promise<void>((resolve, reject) => {
      const waiter: Waiter = { resolve, reject, timer: null };
      waiter.timer = setTimeout(() => {
        const index = this.waiting.indexOf(waiter);
        if (index !== -1) this.waiting.splice(index, 1);
        reject(new QueueFullError("Waited too long for a free processing slot. Please try again."));
      }, this.maxWaitMs);
      this.waiting.push(waiter);
    });
  }

  private release(): void {
    const next = this.waiting.shift();
    if (next) {
      // Hand the slot straight to the next job; `running` stays the same.
      if (next.timer) clearTimeout(next.timer);
      next.resolve();
    } else {
      this.running--;
    }
  }
}

// One shared limiter per server process. Kept on globalThis so Next.js
// hot reload in development does not create a second one.
const globalForQueue = globalThis as unknown as { __editronJobLimiter?: JobLimiter };

export const heavyJobs: JobLimiter =
  globalForQueue.__editronJobLimiter ??
  (globalForQueue.__editronJobLimiter = new JobLimiter(
    readPositiveInt("MAX_CONCURRENT_JOBS", 2),
    readPositiveInt("MAX_QUEUED_JOBS", 20),
    readPositiveInt("JOB_QUEUE_WAIT_MS", 30 * 60 * 1000)
  ));
