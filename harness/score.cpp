#include <math.h>
#include <sched.h>
#include <stdio.h>
#include <time.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <map>
#include <mutex>
#include <thread>
#include <utility>
#include <vector>
#ifndef __MACH__
  #include <sys/mman.h>
#endif

#ifdef __MACH__
  #include <mach/clock.h>
  #include <mach/mach.h>
#endif

#include <pthread.h>
#include <unistd.h>

#include <chrono>

#include "bench.h"
#include "cpu_topology.h"
#include "engine.h"
#include "limits.h"
#include "score_feed.h"
#include "spsc_queue.h"
#include "types.h"

void feed(unsigned begin, unsigned end);
long long timediff(struct timespec start, struct timespec end);
void print_cpuaffinity();
void current_utc_time(struct timespec* ts);

// CPU selection (which physical core gets the producer/consumer) lives in
// cpu_topology.h, shared with shard.h's per-shard core pinning. See that
// header for why CPU 0 and SMT siblings of busy IRQ handlers are avoided.
#ifndef __MACH__
using cputopo::pick_cpu;
#endif

// ---------------------------------------------------------------------------
// Timer overhead.
//
// Measured region is bracketed by two clock reads, so their cost gets
// added to every sample and counted as engine latency. On this box
// clock_gettime() costs ~15 ns/call, ~30 ns on a batch whose mean is
// ~72 ns. Two fifths of the reported mean is the act of measuring.
//
// calibrate_timer_ns() measures that cost so the report can state it
// instead of hiding it. rdtsc (~6.5 ns/call) is the default bracket,
// less observer effect than clock_gettime; QC_TIMER=gettime switches
// back for comparison. Either way the overhead is reported, not hidden.
static bool g_use_tsc = true;
static double g_tsc_ns_per_tick = 0.0;
static double g_timer_overhead_ns = 0.0;

static inline uint64_t rdtsc_now() {
  unsigned lo, hi;
  __asm__ __volatile__("lfence\n\trdtsc" : "=a"(lo), "=d"(hi));
  return ((uint64_t)hi << 32) | lo;
}


/* Mean cost of one back-to-back pair of clock reads, in ns. */
static double calibrate_timer_ns() {
  const int kIters = 200000;
  struct timespec a, b;
  clock_gettime(CLOCK_MONOTONIC, &a);
  for (int i = 0; i < kIters; ++i) {
    struct timespec t;
    current_utc_time(&t);
    current_utc_time(&t);
  }
  clock_gettime(CLOCK_MONOTONIC, &b);
  return (double)((b.tv_sec - a.tv_sec) * 1000000000LL +
                  (b.tv_nsec - a.tv_nsec)) /
         (double)kIters;
}


/* Seconds-per-tick for the invariant TSC, against CLOCK_MONOTONIC. */
static void calibrate_tsc() {
  struct timespec a, b;
  clock_gettime(CLOCK_MONOTONIC, &a);
  const uint64_t t0 = rdtsc_now();
  struct timespec sleep_for_ts = {0, 50000000L}; /* 50 ms */
  nanosleep(&sleep_for_ts, nullptr);
  const uint64_t t1 = rdtsc_now();
  clock_gettime(CLOCK_MONOTONIC, &b);
  const double ns =
      (double)((b.tv_sec - a.tv_sec) * 1000000000LL + (b.tv_nsec - a.tv_nsec));
  g_tsc_ns_per_tick = ns / (double)(t1 - t0);
}


void current_utc_time(struct timespec* ts) {
#ifdef __MACH__  // OS X does not have clock_gettime, use clock_get_time
  clock_serv_t cclock;
  mach_timespec_t mts;
  host_get_clock_service(mach_host_self(), CALENDAR_CLOCK, &cclock);
  clock_get_time(cclock, &mts);
  mach_port_deallocate(mach_task_self(), cclock);
  ts->tv_sec = mts.tv_sec;
  ts->tv_nsec = mts.tv_nsec;
#else
  clock_gettime(CLOCK_MONOTONIC_RAW, ts);
#endif
}


/* This script provides indicative unofficial score.
   Lowest score wins.

   Run Ubuntu 10.10 with the kernel option isocpus=1
   and match "Detailed information about judging
   platform", on the challenge webpage, to make this as
   close to the judging environment as possible.

   The benchmark runs the full feed `replays` times against a freshly
   initialized book, measuring:
     1. per-batch latency (the official-ish score: 0.5 * (mean + sd)),
     2. hardware counters per replay (cycles, instructions, branches,
        branch misses, cache misses) when perf is available,
     3. a stabilized whole-pipeline measurement via counters::bench,
        which repeats the run until enough samples/warm-up time is
        collected (more data, less noise).

   Feed path: a dedicated producer thread publishes each replay of the raw
   feed into a lock-free SPSC ring buffer (spsc_queue.h); the consumer (the
   matching engine) drains it batch by batch. A per-replay rendezvous
   (go/ready flags) keeps the producer ahead of the consumer, so the measured
   region is the pure consumer-side drain (pop + dispatch) of pre-staged
   messages, excluding producer/feed latency.
*/

void execution(t_execution exec) {};


// Number of replays of the full feed: more replays => more samples and
// a tighter, more stable estimate of the latency distribution.
static const int kReplays = 500;
// Orders delivered to the engine per measurement batch.
static const int kMsgBatchSize = 10;
// Full-feed warm-up replays before any measurement starts.
static const int kWarmupReplays = 20;

// ---------------------------------------------------------------------------
// SPSC feed plumbing.
//
// A dedicated producer thread publishes a whole replay of the raw feed
// into a lock-free SPSC ring buffer (spsc_queue.h). The consumer (matching
// engine) drains it batch by batch. A per-replay rendezvous (go/ready)
// keeps the producer ahead of the consumer, so the measured region is
// pure consumer-side drain (pop + dispatch) of pre-staged messages, no
// producer/feed latency, no cross-thread scheduling jitter.
// ---------------------------------------------------------------------------

static SpscBatchQueue<t_order, 65536> g_feed_queue;
static std::atomic<bool> g_producer_stop{false};


// Producer rendezvous. Producer blocks on a condition variable instead of
// polling with sleep_for(100us). A sleeping poller re-arms a hrtimer ~10k
// times/sec on its core for the whole measured region, and those
// interrupts show up as jitter in the consumer's batch latencies (they
// perturb the shared uncore, wakeups are scheduler activity next door).
// Parked on a futex, the producer is genuinely idle while we measure.
static std::mutex g_rendezvous_mtx;
static std::condition_variable g_rendezvous_cv;
static bool g_replay_go = false;     // consumer -> producer: stage a replay
static bool g_replay_ready = false;  // producer -> consumer: replay staged

/* Producer thread: publishes one replay of the raw feed per rendezvous. */
void producer_main(int raw_feed_len) {
  const int publish_len = (raw_feed_len / kMsgBatchSize) * kMsgBatchSize;
  for (;;) {
    {
      std::unique_lock<std::mutex> lock(g_rendezvous_mtx);
      g_rendezvous_cv.wait(lock, [] {
        return g_replay_go || g_producer_stop.load(std::memory_order_relaxed);
      });
      if (g_producer_stop.load(std::memory_order_relaxed)) return;
      g_replay_go = false;
    }
    for (int i = 0; i < publish_len; i += kMsgBatchSize) {
      while (!g_feed_queue.publish(raw_feed + i, kMsgBatchSize)) {
      } /* bounded; spins only if full */
    }
    {
      std::lock_guard<std::mutex> lock(g_rendezvous_mtx);
      g_replay_ready = true;
    }
    g_rendezvous_cv.notify_one();
  }
}


/* Stage a whole replay into the SPSC (producer rendezvous). Not timed. */
void stage_replay() {
  {
    std::lock_guard<std::mutex> lock(g_rendezvous_mtx);
    g_replay_go = true;
  }
  g_rendezvous_cv.notify_one();
  {
    std::unique_lock<std::mutex> lock(g_rendezvous_mtx);
    g_rendezvous_cv.wait(lock, [] { return g_replay_ready; });
    g_replay_ready = false;
  }
}


/* Drain one batch from the pre-staged replay. Timed.
   Zero-copy fast path: dispatch straight out of the SPSC buffer (peek/skip)
   so each message is read once instead of copied to a stack array first.
   A batch that wraps the ring falls back to the copying consume(). */
void drain_feed_batch() {
  uint32_t cnt = 0;
  const t_order* batch = g_feed_queue.peek(kMsgBatchSize, &cnt);
  if (batch != nullptr && cnt == kMsgBatchSize) {
    /* Pull the next batch's lines into this core's caches while we
       dispatch the current one. */
    g_feed_queue.prefetch_ahead(kMsgBatchSize, kMsgBatchSize);
    for (int k = 0; k < kMsgBatchSize; ++k) {
      if (batch[k].price == 0) {
        cancel(batch[k].size);
      } else {
        limit(batch[k]);
      }
    }
    g_feed_queue.skip(kMsgBatchSize);
  } else {
    t_order buf[kMsgBatchSize];
    while (!g_feed_queue.consume(buf, kMsgBatchSize)) {
    } /* pre-staged, so the consume succeeds immediately */
    for (int k = 0; k < kMsgBatchSize; ++k) {
      if (buf[k].price == 0) {
        cancel(buf[k].size);
      } else {
        limit(buf[k]);
      }
    }
  }
}


/* Feed [begin, end) to the engine through the SPSC, batch by batch. */
void feed(unsigned begin, unsigned end) {
  stage_replay();
  for (unsigned i = begin; i + kMsgBatchSize <= end; i += kMsgBatchSize) {
    drain_feed_batch();
  }
}


#ifndef __MACH__
// Best-effort isolation of the measured thread. Each of these targets a
// specific outlier source seen in the sample stream. None changes what
// the engine does.
//
// Without them a single ~1 ms sample among 1.79M can dominate `sd`
// outright: one 1,081,840 ns outlier contributes sqrt((1081840 - mean)^2
// / 1787500) ~= 810 ns of standard deviation on its own, ten times the
// mean. Score is 0.5 * (mean + sd), so that one sample outweighs the
// entire matching engine.
static void isolate_measured_thread() {
  /* Fault in and pin down every page we own, so no minor fault, THP
     promotion or reclaim event lands inside the measured region. */
  if (mlockall(MCL_CURRENT | MCL_FUTURE) != 0) {
    printf("note: mlockall failed (%s), expect occasional fault outliers\n",
           strerror(errno));
  }

  /* Run ahead of ordinary tasks so the scheduler cannot preempt a batch.
     Needs CAP_SYS_NICE or a non-zero RLIMIT_RTPRIO; degrade quietly. */
  struct sched_param sp;
  sp.sched_priority = 80;
  if (sched_setscheduler(0, SCHED_FIFO, &sp) != 0) {
    printf(
        "note: SCHED_FIFO unavailable (%s), run as root or raise "
        "RLIMIT_RTPRIO for a stabler sd\n",
        strerror(errno));
  }
}


#endif

int main() {
  print_cpuaffinity();
#ifndef __MACH__
  isolate_measured_thread();
#endif
  const int raw_feed_len = sizeof(raw_feed) / sizeof(t_order);
  const int batches_per_replay = raw_feed_len / kMsgBatchSize;
  const size_t samples = (size_t)kReplays * batches_per_replay;

  // Start the feed producer thread (kept running through warm-up, the
  // measured replays and the stabilized whole-pipeline measurement).
  std::thread producer(producer_main, raw_feed_len);

  // Pin the producer to a dedicated core so it never steals the consumer's
  // core (which would flush its caches and create spurious outliers).
#ifndef __MACH__
  const int consumer_cpu = pick_cpu("QC_CONSUMER_CPU", 0);
  const int producer_cpu = pick_cpu("QC_PRODUCER_CPU", 1);
  printf("consumer cpu: %d, producer cpu: %d\n", consumer_cpu, producer_cpu);

  cpu_set_t pset;
  CPU_ZERO(&pset);
  CPU_SET(producer_cpu, &pset);
  pthread_setaffinity_np(producer.native_handle(), sizeof(pset), &pset);

  // Pin the consumer (this thread) to another dedicated core as well, so the
  // scheduler cannot migrate it mid-run and flush its caches.
  cpu_set_t cset;
  CPU_ZERO(&cset);
  CPU_SET(consumer_cpu, &cset);
  sched_setaffinity(0, sizeof(cset), &cset);
#endif

  // Timer selection and calibration, after pinning so the numbers reflect
  // the core the measurement actually runs on.
  {
    const char* timer = getenv("QC_TIMER");
    g_use_tsc = (timer == nullptr || strcmp(timer, "gettime") != 0);
    if (g_use_tsc) {
      calibrate_tsc();
      const uint64_t a = rdtsc_now();
      const int kIters = 200000;
      for (int i = 0; i < kIters; ++i) {
        (void)rdtsc_now();
        (void)rdtsc_now();
      }
      const uint64_t b = rdtsc_now();
      g_timer_overhead_ns =
          (double)(b - a) * g_tsc_ns_per_tick / (double)kIters;
    } else {
      g_timer_overhead_ns = calibrate_timer_ns();
    }
  }

  // ------------------------------------------------------------------
  // Warm-up: run the full pipeline a few times so caches, branch
  // predictors and TLB state reflect steady-state behavior.
  // ------------------------------------------------------------------
  for (int j = 0; j < kWarmupReplays; ++j) {
    init();
    feed(0, raw_feed_len);
    destroy();
  }

  // ------------------------------------------------------------------
  // Batch-level latency distribution + per-replay hardware counters.
  // Every replay re-initializes the book, so all samples are measured
  // against a clean state, exactly like the judging harness.
  // ------------------------------------------------------------------
  // 14 MB of sample storage. Touch every page before the measured loop: the
  // first store to a fresh page takes a minor fault (and, with transparent
  // huge pages, a 2 MB zeroing fault), which lands in the middle of the run
  // and perturbs the samples around it.
  std::vector<long long> late(samples);
  for (size_t i = 0; i < samples; i += 512) late[i] = 1;
  std::fill(late.begin(), late.end(), 0);

  counters::event_collector collector;
  std::vector<counters::event_count> replay_counts;
  replay_counts.reserve(kReplays);
  const bool have_counters = collector.has_events();

  struct timespec begin;
  struct timespec end;
  for (int j = 0; j < kReplays; ++j) {
    init();
    stage_replay(); /* untimed: producer pre-stages the whole replay */
    collector.start();
    if (g_use_tsc) {
      for (int i = kMsgBatchSize; i < raw_feed_len; i += kMsgBatchSize) {
        const uint64_t t0 = rdtsc_now();
        drain_feed_batch(); /* timed: consumer-side pop + dispatch */
        const uint64_t t1 = rdtsc_now();
        late[(long long)j * batches_per_replay + (i / kMsgBatchSize - 1)] =
            (long long)((double)(t1 - t0) * g_tsc_ns_per_tick);
      }
    } else {
      for (int i = kMsgBatchSize; i < raw_feed_len; i += kMsgBatchSize) {
        current_utc_time(&begin);
        drain_feed_batch(); /* timed: consumer-side pop + dispatch */
        current_utc_time(&end);
        late[(long long)j * batches_per_replay + (i / kMsgBatchSize - 1)] =
            timediff(begin, end);
      }
    }
    replay_counts.push_back(collector.end());
    destroy();
  }

  // --- latency statistics: mean / sd / min / max ---------------------
  long long late_total = 0LL;
  long long late_min = late[0];
  long long late_max = late[0];
  for (size_t i = 0; i < samples; ++i) {
    late_total += late[i];
    if (late[i] < late_min) late_min = late[i];
    if (late[i] > late_max) late_max = late[i];
  }
  double late_mean = ((double)late_total) / ((double)samples);
  double late_sqtotal = 0.0;
  for (size_t i = 0; i < samples; ++i) {
    double centered = ((double)late[i]) - late_mean;
    late_sqtotal += centered * centered;
  }
  double late_sd = sqrt(late_sqtotal / (double)samples);
  double score = 0.5 * (late_mean + late_sd);

  printf("hardware counters: %s\n", have_counters ? "enabled" : "unavailable");
  printf("replays: %d, batches/replay: %d, samples: %zu\n",
         kReplays,
         batches_per_replay,
         samples);
  printf(
      "mean(batch latency) = %1.2f ns, sd = %1.2f ns, min = %lld ns, max = "
      "%lld ns\n",
      late_mean,
      late_sd,
      late_min,
      late_max);
  printf("You scored %1.2f (0.5 * (mean + sd)). Try to minimize this.\n",
         score);
  printf("  timer overhead: %1.2f ns/batch (%1.0f%% of the mean) via %s\n",
         g_timer_overhead_ns,
         100.0 * g_timer_overhead_ns / late_mean,
         g_use_tsc ? "rdtsc" : "clock_gettime");
  printf("  mean net of timer: %1.2f ns/batch (%1.3f ns/order)\n",
         late_mean - g_timer_overhead_ns,
         (late_mean - g_timer_overhead_ns) / kMsgBatchSize);

  // --- robust view of the same samples ------------------------------------
  // `sd` is not a property of the engine: it is quadratic in the worst
  // outlier, so one preempted batch in 1.79M samples can multiply the score
  // by ten while the matching code is byte-for-byte identical. Percentiles
  // show what the engine actually does; the trimmed score shows what the
  // official number would be on an idle machine. Report both, and treat the
  // official score as reproducible only when trimmed and untrimmed agree.
  {
    std::vector<long long> sorted(late);
    std::sort(sorted.begin(), sorted.end());
    const size_t n = sorted.size();
    const long long p50 = sorted[n / 2];
    const long long p90 = sorted[(n * 90) / 100];
    const long long p99 = sorted[(n * 99) / 100];
    const long long p999 = sorted[(n * 999) / 1000];
    const long long p9999 = sorted[(n * 9999) / 10000];

    /* Same statistic, over the lowest 99.9% of samples. */
    const size_t keep = (n * 999) / 1000;
    long long ttotal = 0;
    for (size_t i = 0; i < keep; ++i) ttotal += sorted[i];
    const double tmean = (double)ttotal / (double)keep;
    double tsq = 0.0;
    for (size_t i = 0; i < keep; ++i) {
      const double c = (double)sorted[i] - tmean;
      tsq += c * c;
    }
    const double tsd = sqrt(tsq / (double)keep);

    printf(
        "  percentiles: p50 %lld | p90 %lld | p99 %lld | p99.9 %lld | p99.99 "
        "%lld ns\n",
        p50,
        p90,
        p99,
        p999,
        p9999);
    /* Throughput implied by each latency percentile: a batch of
       kMsgBatchSize orders taking that long, back to back. Not a
       measured aggregate rate. This is what each percentile's latency
       implies about instantaneous per-batch throughput, for comparison
       against the mean-derived M orders/s figure. */
    printf(
        "  throughput @ percentile (orders/batch=%d): p50 %1.2f M/s | p90 "
        "%1.2f M/s"
        " | p99 %1.2f M/s | p99.9 %1.2f M/s | p99.99 %1.2f M/s\n",
        kMsgBatchSize,
        kMsgBatchSize * 1000.0 / p50,
        kMsgBatchSize * 1000.0 / p90,
        kMsgBatchSize * 1000.0 / p99,
        kMsgBatchSize * 1000.0 / p999,
        kMsgBatchSize * 1000.0 / p9999);
    printf("  trimmed (99.9%%): mean %1.2f ns, sd %1.2f ns -> score %1.2f\n",
           tmean,
           tsd,
           0.5 * (tmean + tsd));
  }

  // --- per-replay hardware counters from the same runs ----------------
  if (have_counters) {
    counters::event_aggregate agg;
    for (size_t j = 0; j < replay_counts.size(); ++j) agg << replay_counts[j];
    printf("per-replay: mean %1.0f ns | cycles %1.0f | instr %1.0f",
           agg.elapsed_ns(),
           agg.cycles(),
           agg.instructions());
    if (agg.cycles() > 0)
      printf(" | IPC %1.3f", agg.instructions() / agg.cycles());
    printf(" | branches %1.0f | br-miss %1.0f",
           agg.branches(),
           agg.branch_misses());
    if (agg.branches() > 0)
      printf(" (%1.3f%%)", 100.0 * agg.branch_misses() / agg.branches());
    printf(" | cache-miss %1.0f\n", agg.cache_misses());
  }

  // ------------------------------------------------------------------
  // Stabilized whole-pipeline measurement via counters::bench.
  // bench() repeats the callable in a tight inner loop when a single
  // call is too fast to time reliably, and collects `min_repeat` outer
  // samples (growing the count until `min_time_ns` of warm-up has been
  // spent). This yields best / average / worst plus perf counters.
  // ------------------------------------------------------------------
  counters::bench_parameter params;
  params.min_repeat = 50;             // at least 50 measured replays
  params.min_time_ns = 500000000ULL;  // keep sampling until ~0.5 s
  params.max_repeat = 100000;         // guard against runaway growth
  params.min_time_per_inner_ns = 30000;

  counters::event_aggregate whole = counters::bench(
      [&]() {
        init();
        feed(0, raw_feed_len);
        destroy();
      },
      params);

  printf("full replay via bench.h: %d samples, inner x%d\n",
         whole.iteration_count(),
         whole.inner_iteration_count());
  printf("  mean %1.0f ns | fastest %1.0f ns | worst %1.0f ns\n",
         whole.elapsed_ns(),
         whole.fastest_elapsed_ns(),
         whole.worst.elapsed_ns());
  if (have_counters) {
    printf("  mean cycles %1.0f | instr %1.0f",
           whole.cycles(),
           whole.instructions());
    if (whole.cycles() > 0)
      printf(" | IPC %1.3f", whole.instructions() / whole.cycles());
    printf(" | branches %1.0f | br-miss %1.0f",
           whole.branches(),
           whole.branch_misses());
    if (whole.branches() > 0)
      printf(" (%1.3f%%)", 100.0 * whole.branch_misses() / whole.branches());
    printf(" | cache-miss %1.0f\n", whole.cache_misses());
  }

  // Stop the producer and reap the thread.
  {
    std::lock_guard<std::mutex> lock(g_rendezvous_mtx);
    g_producer_stop.store(true, std::memory_order_relaxed);
  }
  g_rendezvous_cv.notify_one(); /* wake the parked producer so it exits */
  producer.join();

  return 0;
}


long long timediff(struct timespec start, struct timespec end) {
  struct timespec temp;
  if ((end.tv_nsec - start.tv_nsec) < 0) {
    temp.tv_sec = end.tv_sec - start.tv_sec - 1;
    temp.tv_nsec = 1000000000 + end.tv_nsec - start.tv_nsec;
  } else {
    temp.tv_sec = end.tv_sec - start.tv_sec;
    temp.tv_nsec = end.tv_nsec - start.tv_nsec;
  }
  return (temp.tv_sec * 1000000000) + temp.tv_nsec;
}


void print_cpuaffinity() {
#ifndef __MACH__
  cpu_set_t mask;
  CPU_ZERO(&mask);
  unsigned int len = sizeof(mask);
  if (sched_getaffinity(0, len, &mask) < 0) {
    perror("sched_getaffinity");
  }
  printf("allowed CPUs: %d\n", CPU_COUNT(&mask));
#endif
}
