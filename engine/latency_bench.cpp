// Per-call latency for each real OrderBook operation, individually timed
// (not batched like bench.cpp/score.cpp). This repo has exactly 2 public
// mutating operations: limit() (add, may match inline) and cancel().
// There is no modify/replace and no separate match() or getOrder() API -
// see PERFORMANCE.md's TODO item 11 and the gateway section's order-id
// gap. Measuring those here would mean benchmarking code that doesn't
// exist.
//
// 3 phases, each on a fresh OrderBook, rdtsc-timed per call:
//   1. Add, resting (no cross): bid side only.
//   2. Cancel: cancels the orders phase 1 just inserted.
//   3. Add, crossing (1 match): a resting ask at price P size S, then a
//      bid at price P size S that consumes exactly that 1 resting order.
//      Only the crossing call is timed; the resting setup call is not.
//
// Single-call timing (default, no flags) showed the per-call cost is a
// handful of discrete rdtsc-tick values, not a continuous spread: TSC
// quantization (lfence;rdtsc granularity), not a smooth distribution -
// report() prints that discrete value table rather than fabricating a
// fine-grained histogram over a gap that isn't there.
//
// The lfence;rdtsc pair itself costs real time - measureTimerOverheadNs()
// reports it so "mean op cost" isn't silently inflated by the timer
// measuring it.
//
// --dist-svg <path> instead runs a second, batched measurement (see the
// kDistBatch comment below) and writes a real per-order distribution to
// an SVG file. RAW_BATCH_SEQ=1 (with --dist-svg) dumps the individual
// per-call ticks of phase 3's first batch to stderr - a perturbing
// diagnostic (it reintroduces per-call lfence overhead) for inspecting
// whether a batch's fast/slow split looks patterned, not for the real
// measurement.

#include <sched.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "order_book.h"
#include "types.h"

void execution(t_execution exec) { (void)exec; }

namespace {

constexpr int kSamples = 200000;
constexpr size_t kRestingDepthCap =
    8;  // phase 1: bound FIFO depth, see header comment

static inline uint64_t rdtsc_now() {
  unsigned lo, hi;
  __asm__ __volatile__("lfence\n\trdtsc" : "=a"(lo), "=d"(hi));
  return (static_cast<uint64_t>(hi) << 32) | lo;
}

// Seconds-per-tick for the invariant TSC, against CLOCK_MONOTONIC.
// Same calibration harness/score.cpp uses.
double calibrateTscNsPerTick() {
  struct timespec a, b;
  clock_gettime(CLOCK_MONOTONIC, &a);
  const uint64_t t0 = rdtsc_now();
  struct timespec sleep_for = {0, 50000000L};  // 50 ms
  nanosleep(&sleep_for, nullptr);
  const uint64_t t1 = rdtsc_now();
  clock_gettime(CLOCK_MONOTONIC, &b);
  const double ns = static_cast<double>((b.tv_sec - a.tv_sec) * 1000000000LL +
                                        (b.tv_nsec - a.tv_nsec));
  return ns / static_cast<double>(t1 - t0);
}

// Cost of the rdtsc pair itself: two back-to-back reads, nothing between.
double measureTimerOverheadNs(double ns_per_tick, int samples) {
  std::vector<uint64_t> ticks(static_cast<size_t>(samples));
  for (int i = 0; i < samples; ++i) {
    const uint64_t t0 = rdtsc_now();
    const uint64_t t1 = rdtsc_now();
    ticks[static_cast<size_t>(i)] = t1 - t0;
  }
  std::sort(ticks.begin(), ticks.end());
  const uint64_t median = ticks[ticks.size() / 2];
  return static_cast<double>(median) * ns_per_tick;
}

t_order makeOrder(t_side side, t_price price, t_size size) {
  t_order o{};
  o.symbol = Field{'A', 'A', 'P', 'L'};
  o.trader = Field{'B', 'E', 'N', 'C'};
  o.side = side;
  o.price = price;
  o.size = size;
  return o;
}

struct Result {
  const char* name;
  std::map<uint64_t, uint64_t> tickCounts;  // raw tick delta -> occurrences
  uint64_t total = 0;

  void add(uint64_t ticks) {
    ++tickCounts[ticks];
    ++total;
  }
};

// Report the actual discrete value table: every tick value that accounts
// for >=0.05% of samples gets its own row, ns-converted; everything below
// that (scheduler/interrupt noise, individually rare) folds into one tail
// row with its own count and max. This is the real distribution - most of
// it lives in 2-4 rows, and the tail row is exactly the part a smooth
// N-bin histogram would smear into noise.
void report(const Result& r, double ns_per_tick, double timerOverheadNs) {
  const double mean_ticks = [&] {
    double s = 0;
    for (auto& [t, c] : r.tickCounts) s += static_cast<double>(t * c);
    return s / static_cast<double>(r.total);
  }();
  const double mean_ns = mean_ticks * ns_per_tick;
  const double net_ns = mean_ns - timerOverheadNs;
  printf("%s\n", r.name);
  printf("  mean %.2f ns (net of ~%.2f ns timer: %.2f ns)   %.1f M ops/sec\n",
         mean_ns,
         timerOverheadNs,
         net_ns,
         1e3 / mean_ns);

  std::vector<std::pair<uint64_t, uint64_t>> rows(r.tickCounts.begin(),
                                                  r.tickCounts.end());
  std::sort(rows.begin(), rows.end(), [](auto& a, auto& b) {
    return a.second > b.second;
  });

  uint64_t tailCount = 0;
  uint64_t tailMaxTicks = 0;
  for (auto& [ticks, count] : rows) {
    const double frac =
        static_cast<double>(count) / static_cast<double>(r.total);
    if (frac >= 0.0005) {
      printf("  %8.2f ns  x%-8llu (%5.2f%%)\n",
             static_cast<double>(ticks) * ns_per_tick,
             static_cast<unsigned long long>(count),
             frac * 100.0);
    } else {
      tailCount += count;
      tailMaxTicks = std::max(tailMaxTicks, ticks);
    }
  }
  if (tailCount > 0) {
    printf(
        "  tail (scheduler/interrupt noise): x%llu (%.3f%%), max %.2f ns\n",
        static_cast<unsigned long long>(tailCount),
        100.0 * static_cast<double>(tailCount) / static_cast<double>(r.total),
        static_cast<double>(tailMaxTicks) * ns_per_tick);
  }
  printf("\n");
}

// Emit ready-to-embed SVG <rect> bars for this result: log10(count) height,
// one bar per row above the 0.05%% cutoff plus one "tail" bar. Geometry is
// computed here, not by hand in the write-up, so a wrong bar height is a
// bug in this function, not a copy-paste arithmetic slip.
void emitSvgRows(const Result& r,
                 double ns_per_tick,
                 double plotX,
                 double plotY,
                 double plotW,
                 double plotH) {
  std::vector<std::pair<uint64_t, uint64_t>> rows(r.tickCounts.begin(),
                                                  r.tickCounts.end());
  std::sort(rows.begin(), rows.end(), [](auto& a, auto& b) {
    return a.first < b.first;
  });

  std::vector<std::pair<double, uint64_t>> bars;  // ns, count
  uint64_t tailCount = 0;
  for (auto& [ticks, count] : rows) {
    const double frac =
        static_cast<double>(count) / static_cast<double>(r.total);
    if (frac >= 0.0005) {
      bars.emplace_back(static_cast<double>(ticks) * ns_per_tick, count);
    } else {
      tailCount += count;
    }
  }
  if (tailCount > 0) bars.emplace_back(-1.0, tailCount);  // -1 = tail marker

  uint64_t maxCount = 0;
  for (auto& [ns, count] : bars) maxCount = std::max(maxCount, count);
  const double logMax = std::log10(static_cast<double>(maxCount));

  const double barW = plotW / static_cast<double>(bars.size()) * 0.6;
  const double gap = plotW / static_cast<double>(bars.size());
  for (size_t i = 0; i < bars.size(); ++i) {
    const double logC = std::log10(static_cast<double>(bars[i].second));
    const double h = plotH * (logC / logMax);
    const double x = plotX + gap * static_cast<double>(i) + (gap - barW) / 2.0;
    const double y = plotY + plotH - h;
    if (bars[i].first < 0) {
      printf(
          "<rect class=\"bar-tail\" x=\"%.1f\" y=\"%.1f\" width=\"%.1f\" "
          "height=\"%.1f\"><title>tail: %llu</title></rect>\n",
          x,
          y,
          barW,
          h,
          static_cast<unsigned long long>(bars[i].second));
    } else {
      printf(
          "<rect class=\"bar\" x=\"%.1f\" y=\"%.1f\" width=\"%.1f\" "
          "height=\"%.1f\"><title>%.2f ns: %llu</title></rect>\n",
          x,
          y,
          barW,
          h,
          bars[i].first,
          static_cast<unsigned long long>(bars[i].second));
    }
    printf(
        "<text class=\"bar-label\" x=\"%.1f\" y=\"%.1f\">%s</text>\n",
        x + barW / 2.0,
        plotY + plotH + 12,
        bars[i].first < 0
            ? "tail"
            : (std::to_string(static_cast<int>(bars[i].first)) + "ns").c_str());
  }
}

// A single rdtsc read has an ~10ns floor (the lfence;rdtsc pair itself,
// see measureTimerOverheadNs) and the op underneath it is cheaper than
// that, so per-call timing only ever sees a handful of quantized tick
// values (see the single-call report() above) - that is real, but it
// is the timer's resolution, not the op's actual variance.
//
// To see the real per-order variance, time a whole batch of kDistBatch
// calls with one rdtsc pair around the batch and divide by kDistBatch,
// like harness/score.cpp's own batch-latency number. A batch's ns/order
// is a sum of kDistBatch per-call costs, each one of the ~2 quantized
// tick values from the single-call table above - so the batch outcome
// has a HARD ceiling of kDistBatch+1 distinct achievable values (0 to
// kDistBatch calls landing on the slower tick). Bin count must stay
// under that ceiling or most bins are guaranteed empty regardless of
// sample count - that isn't a lack of data, it's the actual finite
// support of a Binomial-mixture distribution. kDistBatch is picked
// large enough (500+1 achievable values) that a 200-bin histogram
// doesn't hit that ceiling; buildHistogram's caller also clamps to the
// observed distinct count as a second safety net.
// Order ids are a monotonic counter, never reused (order_book.cpp's
// curOrderID_), and size_/trader_/next_ are fixed arrays sized
// kMaxNumOrders (constants.h) - so total limit() calls on one OrderBook
// instance must stay well under kMaxNumOrders. Phase 3 calls limit()
// twice per batched order (untimed resting ask + timed crossing bid), so
// it is the binding constraint: 2 * kDistOrders + warm-up must clear
// kMaxNumOrders with real margin.
// kDistBatch bigger -> finer step size (10ns/kDistBatch) AND a wider
// achievable-sum range for low-variance phases (cancel, crossing), whose
// distinct-bin count was capped low (28-30 distinct) and PROVEN sample-
// count-independent: it stayed at 28-30 across a 300 -> 30,000,000 batch
// range (100000x). That confirms the ceiling is set by kDistBatch, not
// by sample count - so this round raises kDistBatch 3x (3000 -> 9000)
// instead of adding more samples again. Batch counts below are divided
// by the same 3x to hold total orders/phase - and runtime - about where
// they were.
constexpr int kDistBatch = 9000;
constexpr int kDistNumBatches = 2000000;  // phase 1 (add, no cross)
// Cancel and add-crossing are both tighter distributions than phase 1
// (stddev/mean ~4-9x smaller - see the panel comparison from an earlier
// pass), so they get 5x the batches: more raw points for the KDE, and
// deeper tail exploration for the same distinct-value ceiling.
constexpr int kDistNumBatchesHi =
    10000000;  // phase 2 (cancel), phase 3 (add crossing)

// Order ids never get reused (order_book.cpp's curOrderID_ only
// increments) and size_/trader_/next_ are fixed arrays sized
// kMaxNumOrders (constants.h, 2000000) - one OrderBook instance cannot
// outlive that many limit() calls. kDistBatch*kDistNumBatches alone is
// 9x that, and phase 3 calls limit() twice per sample, so a single book
// cannot cover a full run. Each phase below rotates to a fresh OrderBook
// every time it is about to cross kOrdersPerBookMargin allocations - the
// measurement is per-batch and independent of book history, so a swap
// between batches changes nothing about what is being measured.
constexpr int kOrdersPerBookMargin = 1900000;

struct DistStats {
  double mean = 0, stddev = 0, min = 0, max = 0;
  double p1 = 0, p10 = 0, p25 = 0, p50 = 0, p75 = 0, p90 = 0, p99 = 0, p999 = 0;
};

DistStats computeStats(std::vector<double> v) {  // by value: sorts its own copy
  std::sort(v.begin(), v.end());
  DistStats s;
  s.min = v.front();
  s.max = v.back();
  double sum = 0;
  for (double x : v) sum += x;
  s.mean = sum / static_cast<double>(v.size());
  double sq = 0;
  for (double x : v) sq += (x - s.mean) * (x - s.mean);
  s.stddev = std::sqrt(sq / static_cast<double>(v.size()));
  auto pct = [&](double p) {
    return v[static_cast<size_t>(p * static_cast<double>(v.size() - 1))];
  };
  s.p1 = pct(0.01);
  s.p10 = pct(0.10);
  s.p25 = pct(0.25);
  s.p50 = pct(0.50);
  s.p75 = pct(0.75);
  s.p90 = pct(0.90);
  s.p99 = pct(0.99);
  s.p999 = pct(0.999);
  return s;
}

struct HistBin {
  double lo, hi;
  uint64_t count = 0;
};

// How many distinct values actually occur in [lo, hi]. Caps the bin
// count so a small achievable-value space (see kDistBatch comment above)
// can't be over-subdivided into empty bins.
int countDistinctInRange(const std::vector<double>& v, double lo, double hi) {
  std::vector<double> in;
  in.reserve(v.size());
  for (double x : v) {
    if (x >= lo && x <= hi) in.push_back(x);
  }
  std::sort(in.begin(), in.end());
  if (in.empty()) return 0;
  int distinct = 1;
  for (size_t i = 1; i < in.size(); ++i) {
    if (in[i] - in[i - 1] > 1e-9) ++distinct;
  }
  return distinct;
}

// "Nice" step (1/2/2.5/5 x 10^k) close to range/targetTicks - the
// standard chart-axis rounding so tick labels land on round numbers
// instead of arbitrary fractions of whatever range the data happened to
// produce.
double niceStep(double range, int targetTicks) {
  if (range <= 0) return 1.0;
  const double rough = range / static_cast<double>(targetTicks);
  const double mag = std::pow(10.0, std::floor(std::log10(rough)));
  const double norm = rough / mag;
  double step;
  if (norm < 1.5) {
    step = 1.0;
  } else if (norm < 2.25) {
    step = 2.0;
  } else if (norm < 3.5) {
    step = 2.5;
  } else if (norm < 7.5) {
    step = 5.0;
  } else {
    step = 10.0;
  }
  return step * mag;
}

// Linear histogram over [lo, hi], both already nice-rounded outward from
// real percentiles by the caller. Samples outside on either side are
// counted (not smeared into the edge bins) so the plotted range stays
// about the real bulk and nothing is silently dropped.
std::vector<HistBin> buildHistogram(const std::vector<double>& v,
                                    int nbins,
                                    double lo,
                                    double hi,
                                    uint64_t* below,
                                    uint64_t* above) {
  std::vector<HistBin> bins(static_cast<size_t>(nbins));
  const double w = (hi - lo) / static_cast<double>(nbins);
  for (int i = 0; i < nbins; ++i) {
    bins[static_cast<size_t>(i)] = {lo + static_cast<double>(i) * w,
                                    lo + static_cast<double>(i + 1) * w,
                                    0};
  }
  *below = 0;
  *above = 0;
  for (double x : v) {
    if (x < lo) {
      ++*below;
      continue;
    }
    if (x > hi) {
      ++*above;
      continue;
    }
    int idx = static_cast<int>((x - lo) / w);
    idx = std::clamp(idx, 0, nbins - 1);
    ++bins[static_cast<size_t>(idx)].count;
  }
  return bins;
}

std::string fmt2(double v) {
  char buf[32];
  snprintf(buf, sizeof(buf), "%.2f", v);
  return buf;
}

// Percent formatter that stays in fixed-point (never switches to
// "3.33e-06%" scientific notation) and drops trailing zeros - gridlines
// are always exact 1/2/5 x 10^k values, so "10.00%"/"5.00%"/"0.500%"
// carry no information their zeros didn't already give away; "10%"/"5%"/
// "0.5%" is the same number with less noise.
std::string fmtFreqPct(double pct) {
  char buf[32];
  const int decimals =
      pct >= 1.0 ? 2 : (pct >= 0.01 ? 3 : (pct >= 0.0001 ? 5 : 7));
  snprintf(buf, sizeof(buf), "%.*f", decimals, pct);
  std::string s(buf);
  if (s.find('.') != std::string::npos) {
    while (s.back() == '0') s.pop_back();
    if (s.back() == '.') s.pop_back();
  }
  return s + "%";
}

// Small break-glyph (two parallel diagonal ticks) sitting just below the
// x-axis at the clipped edge, with its count label on its own row below
// the "ns/order" title - both are vertically clear of the y-axis
// frequency labels (which live inside [py, py+ph]) and of the panel
// title, instead of floating at the top where they collided with both.
void writeBreakMark(FILE* f,
                    double x,
                    double axisY,
                    double labelY,
                    bool atRight,
                    const std::string& label) {
  const double dx = atRight ? 1.0 : -1.0;
  fprintf(f,
          "<line class=\"axis-line\" x1=\"%.1f\" y1=\"%.1f\" x2=\"%.1f\" "
          "y2=\"%.1f\"/>\n",
          x - dx * 6,
          axisY - 4,
          x + dx * 2,
          axisY + 8);
  fprintf(f,
          "<line class=\"axis-line\" x1=\"%.1f\" y1=\"%.1f\" x2=\"%.1f\" "
          "y2=\"%.1f\"/>\n",
          x - dx * 1,
          axisY - 4,
          x + dx * 7,
          axisY + 8);
  fprintf(f,
          "<text class=\"axis-label\" x=\"%.1f\" y=\"%.1f\" "
          "text-anchor=\"%s\">%s</text>\n",
          x,
          labelY,
          atRight ? "end" : "start",
          label.c_str());
}

// One panel: filled step-histogram over a nice-rounded [p1, p99] range,
// nice 1/2/5-per-decade frequency y-axis, and p50/p90/p99 markers. All
// geometry (pixel coordinates) is computed here from the real bin
// counts, not placed by hand afterward.
void writeDistPanel(FILE* f,
                    const char* title,
                    const std::vector<HistBin>& bins,
                    uint64_t below,
                    uint64_t above,
                    const DistStats& stats,
                    double px,
                    double py,
                    double pw,
                    double ph,
                    int numBatches,
                    bool withKde) {
  uint64_t maxCount = 1;
  for (auto& b : bins) maxCount = std::max(maxCount, b.count);
  const double total = static_cast<double>(numBatches);

  fprintf(f,
          "<text x=\"%.1f\" y=\"%.1f\" class=\"panel-title\">%s</text>\n",
          px,
          py - 32,
          title);
  fprintf(
      f,
      "<text class=\"axis-title\" x=\"%.1f\" y=\"%.1f\" text-anchor=\"end\" "
      "transform=\"rotate(-90 %.1f %.1f)\">frequency (log)</text>\n",
      px - 75,
      py,
      px - 75,
      py);

  fprintf(f,
          "<line class=\"axis-line\" x1=\"%.1f\" y1=\"%.1f\" x2=\"%.1f\" "
          "y2=\"%.1f\"/>\n",
          px,
          py + ph,
          px + pw,
          py + ph);
  fprintf(f,
          "<line class=\"axis-line\" x1=\"%.1f\" y1=\"%.1f\" x2=\"%.1f\" "
          "y2=\"%.1f\"/>\n",
          px,
          py,
          px,
          py + ph);

  // Log y-axis on frequency (count/total), gridlines at nice 1/2/5 x 10^k
  // values (the standard log-axis convention) instead of raw count
  // decades - "16.67%, 1.67%, 0.167%" reads as noise, "10%, 1%, 0.1%"
  // doesn't. Range is capped to kMaxDecadeSpan decades below the top so
  // one bin with a single stray hit can't stretch the axis across 6+
  // decades and crush every real bin into the top few pixels.
  constexpr int kMaxDecadeSpan = 3;
  const double topFreq = (static_cast<double>(maxCount) * 1.25) / total;
  const double topExp = std::ceil(std::log10(topFreq));
  const double bottomExp = topExp - kMaxDecadeSpan;

  auto logv = [](double freq) { return std::log10(freq); };
  const double logMax = logv(topFreq);
  const double logMin = logv(std::pow(10.0, bottomExp));

  for (double e = bottomExp; e <= topExp + 1e-9; e += 1.0) {
    for (double m : {1.0, 2.0, 5.0}) {
      const double freq = m * std::pow(10.0, e);
      if (freq > topFreq * 1.0001) continue;
      const double frac =
          std::clamp((logv(freq) - logMin) / (logMax - logMin), 0.0, 1.0);
      const double y = py + ph - frac * ph;
      fprintf(f,
              "<line class=\"grid\" x1=\"%.1f\" y1=\"%.1f\" x2=\"%.1f\" "
              "y2=\"%.1f\"/>\n",
              px,
              y,
              px + pw,
              y);
      fprintf(f,
              "<text class=\"axis-label\" x=\"%.1f\" y=\"%.1f\" "
              "text-anchor=\"end\">%s</text>\n",
              px - 10,
              y + 3,
              fmtFreqPct(freq * 100.0).c_str());
    }
  }

  const double lo = bins.front().lo, hi = bins.back().hi;
  auto xOf = [&](double v) { return px + (v - lo) / (hi - lo) * pw; };
  auto yOf = [&](uint64_t c) {
    if (c == 0) return py + ph;
    const double freq = static_cast<double>(c) / total;
    const double frac =
        std::clamp((logv(freq) - logMin) / (logMax - logMin), 0.0, 1.0);
    return py + ph - frac * ph;
  };

  std::string path =
      "M " + fmt2(xOf(bins.front().lo)) + " " + fmt2(py + ph) + " ";
  for (auto& b : bins) {
    path += "L " + fmt2(xOf(b.lo)) + " " + fmt2(yOf(b.count)) + " ";
    path += "L " + fmt2(xOf(b.hi)) + " " + fmt2(yOf(b.count)) + " ";
  }
  path += "L " + fmt2(xOf(bins.back().hi)) + " " + fmt2(py + ph) + " Z";
  fprintf(f, "<path class=\"hist-area\" d=\"%s\"/>\n", path.c_str());

  // Gaussian KDE overlay, binned: each histogram bin is treated as a
  // weighted point mass at its center (bandwidth is picked large enough
  // relative to bin width that this approximation is accurate), summed
  // over ~200 evaluation points. Bandwidth is Silverman's rule over the
  // in-range sample count - more raw batches means a narrower, more
  // resolved bandwidth, which is why this is only worth drawing for the
  // phases with enough samples (see kDistNumBatchesHi).
  if (withKde) {
    const uint64_t nInRange = static_cast<uint64_t>(total) - below - above;
    if (nInRange > 1) {
      const double bw = std::max(
          1.06 * stats.stddev * std::pow(static_cast<double>(nInRange), -0.2),
          (hi - lo) / static_cast<double>(bins.size()));
      // kdeCount(x) = binWidth/(bw*sqrt(2*pi)) * sum_i count_i * exp(-0.5*z_i^2)
      // is the expected bin count a smooth density would produce at x -
      // directly comparable to the histogram's own bar heights, with the
      // 1/n from the density and the *n back from "expected count" having
      // already cancelled (no separate n term needed here).
      const double norm = (bins.front().hi - bins.front().lo) /
                          (bw * std::sqrt(2.0 * 3.14159265358979323846));
      constexpr int kKdePoints = 220;
      std::string kdePath;
      for (int k = 0; k < kKdePoints; ++k) {
        const double x = lo + (hi - lo) * static_cast<double>(k) /
                                  static_cast<double>(kKdePoints - 1);
        double kernelSum = 0;
        for (auto& b : bins) {
          const double center = (b.lo + b.hi) / 2.0;
          const double z = (x - center) / bw;
          kernelSum += static_cast<double>(b.count) * std::exp(-0.5 * z * z);
        }
        const double kdeCount = kernelSum * norm;
        const double px2 = xOf(x);
        const double py2 = yOf(static_cast<uint64_t>(std::llround(kdeCount)));
        kdePath += (k == 0 ? "M " : "L ") + fmt2(px2) + " " + fmt2(py2) + " ";
      }
      fprintf(f, "<path class=\"kde-line\" d=\"%s\"/>\n", kdePath.c_str());
    }
  }

  // x-axis ticks: one per bin-width-aligned nice step (buildHistogram's
  // caller picks bin width as a sub-multiple of this same step), so tick
  // marks and bin edges coincide instead of crossing at arbitrary points.
  const double xStep = niceStep(hi - lo, 7);
  for (double v = lo; v <= hi + xStep * 1e-6; v += xStep) {
    const double x = xOf(v);
    fprintf(f,
            "<line class=\"axis-tick\" x1=\"%.1f\" y1=\"%.1f\" x2=\"%.1f\" "
            "y2=\"%.1f\"/>\n",
            x,
            py + ph,
            x,
            py + ph + 4);
    fprintf(f,
            "<text class=\"axis-label\" x=\"%.1f\" y=\"%.1f\" "
            "text-anchor=\"middle\">%.2f</text>\n",
            x,
            py + ph + 16,
            v);
  }
  fprintf(f,
          "<text class=\"axis-title\" x=\"%.1f\" y=\"%.1f\" "
          "text-anchor=\"middle\">ns/order</text>\n",
          px + pw / 2,
          py + ph + 30);

  // Percentile markers: p50/p90/p99 only - p1/p99 already set the plot
  // range itself, and p10/p99.9 were redundant with p50/p90 and the
  // break-mark annotation respectively.
  struct Pctl {
    double v;
    const char* label;
  };
  const Pctl pctls[] = {
      {stats.p50, "p50"}, {stats.p90, "p90"}, {stats.p99, "p99"}};
  for (const auto& p : pctls) {
    if (p.v < lo || p.v > hi) continue;
    const double x = xOf(p.v);
    fprintf(f,
            "<line class=\"marker\" x1=\"%.1f\" y1=\"%.1f\" x2=\"%.1f\" "
            "y2=\"%.1f\"/>\n",
            x,
            py,
            x,
            py + ph);
    fprintf(f,
            "<text class=\"marker-label\" x=\"%.1f\" y=\"%.1f\">%s</text>\n",
            x,
            py - 10,
            p.label);
  }

  // The plot deliberately clips at [p1, p99] (see kDistBatch/buildHistogram
  // comments) - real samples exist on both sides, they just are not what
  // this range is drawn to resolve. Mark both cuts with a break glyph
  // instead of letting the axis just stop with no explanation.
  if (below > 0) {
    writeBreakMark(f,
                   px,
                   py + ph,
                   py + ph + 44,
                   false,
                   std::to_string(below) + " below p1");
  }
  if (above > 0) {
    writeBreakMark(f,
                   px + pw,
                   py + ph,
                   py + ph + 44,
                   true,
                   std::to_string(above) +
                       " above p99 (incl p99.9 = " + fmt2(stats.p999) + ")");
  }
}

void writeDistSvg(const char* path,
                  const char* titles[3],
                  const std::vector<double> perOrderNs[3]) {
  // One file per phase (was one file, 3 stacked panels) - each phase is
  // an independent measurement, so nothing is lost splitting them, and a
  // reader who only cares about one operation isn't handed the other two.
  static const char* kSlugs[3] = {"add_no_cross", "cancel", "add_crossing"};
  const std::string basePath(path);
  const size_t dot = basePath.find_last_of('.');
  const std::string stem =
      dot == std::string::npos ? basePath : basePath.substr(0, dot);
  const std::string ext =
      dot == std::string::npos ? ".svg" : basePath.substr(dot);

  for (int i = 0; i < 3; ++i) {
    const std::string outPath = stem + "_" + kSlugs[i] + ext;
    FILE* f = fopen(outPath.c_str(), "w");
    if (!f) {
      perror("fopen");
      continue;
    }

    const DistStats stats = computeStats(perOrderNs[i]);
    const int numBatches = i == 0 ? kDistNumBatches : kDistNumBatchesHi;
    const bool withKde = true;  // all 3 phases now, for consistency

    // Plot range is [p1, p99] (not [min, p999]): 98% of the mass, nice-
    // rounded outward so bin edges land on tick marks. min/p99.9 are
    // order statistics that drift outward as sample count grows, which
    // is exactly why they made bad plot bounds - see the writeDistPanel
    // comment. Both tails are still counted (below/above) and marked.
    const double xStep = niceStep(stats.p99 - stats.p1, 7);
    const double lo = std::floor(stats.p1 / xStep) * xStep;
    const double hi = std::ceil(stats.p99 / xStep) * xStep;

    const int distinct = countDistinctInRange(perOrderNs[i], lo, hi);
    const int desiredBins = std::clamp(distinct, 10, 400);
    const double rawBinWidth = (hi - lo) / static_cast<double>(desiredBins);
    const int subdiv =
        std::max(1, static_cast<int>(std::lround(xStep / rawBinWidth)));
    const double binWidth = xStep / subdiv;
    const int nbins =
        std::max(1, static_cast<int>(std::lround((hi - lo) / binWidth)));

    uint64_t below = 0, above = 0;
    const std::vector<HistBin> bins =
        buildHistogram(perOrderNs[i], nbins, lo, hi, &below, &above);

    constexpr double W = 900, panelH = 220, marginTop = 60, marginBottom = 70;
    constexpr double H = marginTop + panelH + marginBottom;

    fprintf(f, "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    fprintf(
        f,
        "<svg xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 %.0f %.0f\" "
        "font-family=\"IBM Plex Mono, ui-monospace, monospace\">\n",
        W,
        H);
    fprintf(
        f,
        "<style>\n"
        "  .bg { fill: #ffffff; }\n"
        "  .panel-title { font-size: 13px; font-weight: 600; fill: #1a1a1a; }\n"
        "  .axis-line { stroke: #1a1a1a; stroke-width: 1; }\n"
        "  .axis-tick { stroke: #1a1a1a; stroke-width: 1; }\n"
        "  .axis-label { font-size: 9px; fill: #555555; }\n"
        "  .axis-title { font-size: 10px; fill: #555555; }\n"
        "  .grid { stroke: #e4e4e4; stroke-width: 1; }\n"
        "  .hist-area { fill: #3b6ea5; fill-opacity: 0.85; stroke: #234a72; "
        "stroke-width: 1; }\n"
        "  .marker { stroke: #1a1a1a; stroke-width: 1; stroke-dasharray: 3 2; "
        "}\n"
        "  .marker-label { font-size: 9px; fill: #1a1a1a; text-anchor: middle; "
        "}\n"
        "  .kde-line { fill: none; stroke: #c0392b; stroke-width: 1.5; }\n"
        "</style>\n");
    fprintf(
        f,
        "<rect class=\"bg\" x=\"0\" y=\"0\" width=\"%.0f\" height=\"%.0f\"/>\n",
        W,
        H);

    writeDistPanel(f,
                   titles[i],
                   bins,
                   below,
                   above,
                   stats,
                   105,
                   marginTop,
                   W - 175,
                   panelH,
                   numBatches,
                   withKde);

    fprintf(f, "</svg>\n");
    fclose(f);
    fprintf(stderr, "wrote %s\n", outPath.c_str());

    // Distribution text moved out of the SVG (readme copy, not a chart
    // element) - printed here instead of drawn.
    printf(
        "%s: %d batches x %d orders/batch, %d distinct sums in [p1,p99], %d "
        "bins\n"
        "  mean %.3f ns  stddev %.3f  p1 %.3f  p10 %.3f  p25 %.3f  p50 %.3f  "
        "p75 %.3f  p90 %.3f  p99 %.3f  "
        "p99.9 %.3f\n"
        "  plotted range [%.3f, %.3f]  %llu below p1  %llu above p99 "
        "(off-scale, excluded from the plot)\n\n",
        titles[i],
        numBatches,
        kDistBatch,
        distinct,
        nbins,
        stats.mean,
        stats.stddev,
        stats.p1,
        stats.p10,
        stats.p25,
        stats.p50,
        stats.p75,
        stats.p90,
        stats.p99,
        stats.p999,
        lo,
        hi,
        static_cast<unsigned long long>(below),
        static_cast<unsigned long long>(above));
  }
}

}  // namespace

int main(int argc, char** argv) {
  const bool svgMode = argc > 1 && std::strcmp(argv[1], "--svg") == 0;
  const char* distSvgPath = nullptr;
  for (int i = 1; i < argc - 1; ++i) {
    if (std::strcmp(argv[i], "--dist-svg") == 0) distSvgPath = argv[i + 1];
  }

#ifndef __MACH__
  cpu_set_t set;
  CPU_ZERO(&set);
  CPU_SET(2, &set);
  sched_setaffinity(0, sizeof(set), &set);
#endif

  const double ns_per_tick = calibrateTscNsPerTick();
  const double timerOverheadNs = measureTimerOverheadNs(ns_per_tick, 50000);

  // Phase 1: add, resting, no cross. Depth capped, see header comment.
  Result addNoCross{"add (no cross)", {}, 0};
  {
    auto book = std::make_unique<OB::OrderBook>();
    book->initialize();
    std::deque<t_orderid> resting;
    auto maybeTrim = [&] {
      if (resting.size() >= kRestingDepthCap) {
        book->cancel(resting.front());
        resting.pop_front();
      }
    };
    for (int i = 0; i < 2000; ++i) {  // warm-up
      maybeTrim();
      resting.push_back(book->limit(makeOrder(0, 100, 10)));
    }
    for (int i = 0; i < kSamples; ++i) {
      maybeTrim();
      const t_order o = makeOrder(0, 100, 10);
      const uint64_t t0 = rdtsc_now();
      const t_orderid id = book->limit(o);
      const uint64_t t1 = rdtsc_now();
      resting.push_back(id);
      addNoCross.add(t1 - t0);
    }
  }

  // Phase 2: cancel. Fresh book, insert kSamples resting orders (untimed),
  // then cancel each one (timed).
  Result cancelOp{"cancel", {}, 0};
  {
    auto book = std::make_unique<OB::OrderBook>();
    book->initialize();
    std::vector<t_orderid> ids;
    ids.reserve(kSamples);
    for (int i = 0; i < kSamples; ++i) {
      ids.push_back(book->limit(makeOrder(0, 100, 10)));
    }
    for (int i = 0; i < kSamples; ++i) {
      const uint64_t t0 = rdtsc_now();
      book->cancel(ids[static_cast<size_t>(i)]);
      const uint64_t t1 = rdtsc_now();
      cancelOp.add(t1 - t0);
    }
  }

  // Phase 3: add, crossing, exactly 1 match. Resting ask setup is
  // untimed; only the crossing bid is timed. Book stays near-empty,
  // same depth regime as phase 1 now that phase 1 is capped.
  Result addCross{"add (1 match)", {}, 0};
  {
    auto book = std::make_unique<OB::OrderBook>();
    book->initialize();
    for (int i = 0; i < 2000; ++i) {  // warm-up
      book->limit(makeOrder(1, 100, 10));
      book->limit(makeOrder(0, 100, 10));
    }
    for (int i = 0; i < kSamples; ++i) {
      book->limit(makeOrder(1, 100, 10));  // resting ask, untimed
      const t_order bid = makeOrder(0, 100, 10);
      const uint64_t t0 = rdtsc_now();
      const t_orderid id = book->limit(bid);
      const uint64_t t1 = rdtsc_now();
      (void)id;
      addCross.add(t1 - t0);
    }
  }

  printf(
      "latency_bench: %d samples/phase, rdtsc, %.4f ns/tick, timer overhead "
      "%.2f ns (median)\n\n",
      kSamples,
      ns_per_tick,
      timerOverheadNs);
  report(addNoCross, ns_per_tick, timerOverheadNs);
  report(cancelOp, ns_per_tick, timerOverheadNs);
  report(addCross, ns_per_tick, timerOverheadNs);

  if (svgMode) {
    printf("--- svg bar geometry (same run as report above) ---\n");
    double y = 20;
    for (const Result* r : {&addNoCross, &cancelOp, &addCross}) {
      printf("<!-- %s -->\n", r->name);
      emitSvgRows(*r, ns_per_tick, 40, y, 560, 120);
      y += 160;
    }
  }

  if (distSvgPath) {
    std::vector<double> perOrderNs[3];

    // Phase 1, batched. Earlier version kept resting depth capped at
    // kRestingDepthCap via a bulk untimed trim (~600 cancel() calls)
    // immediately before every timed batch. That trim-then-insert code
    // path switch right at the timing boundary is a plausible extra
    // noise source (icache/branch-predictor transition) that phase 3
    // does not have - phase 3's untimed setup is the same limit() path
    // as its timed region, not a switch from cancel() back to limit().
    // No per-batch trim here: the book rotation below (needed anyway for
    // the id budget) is the only depth reset, so a batch's insert cost
    // is never preceded by an unrelated cancel burst.
    {
      perOrderNs[0].reserve(kDistNumBatches);
      const int batchesPerBook = kOrdersPerBookMargin / kDistBatch;
      int done = 0;
      while (done < kDistNumBatches) {
        auto book = std::make_unique<OB::OrderBook>();
        book->initialize();
        for (int i = 0; i < 2000; ++i)
          book->limit(makeOrder(0, 100, 10));  // warm-up
        const int epochEnd = std::min(kDistNumBatches, done + batchesPerBook);
        for (; done < epochEnd; ++done) {
          const uint64_t t0 = rdtsc_now();
          for (int k = 0; k < kDistBatch; ++k)
            book->limit(makeOrder(0, 100, 10));
          const uint64_t t1 = rdtsc_now();
          perOrderNs[0].push_back(static_cast<double>(t1 - t0) * ns_per_tick /
                                  kDistBatch);
        }
      }
    }

    // Phase 2, batched: pre-insert one book-epoch's worth of ids (untimed),
    // then cancel them in batches; rotate to a fresh book each epoch.
    {
      perOrderNs[1].reserve(kDistNumBatchesHi);
      const int batchesPerBook = kOrdersPerBookMargin / kDistBatch;
      int done = 0;
      while (done < kDistNumBatchesHi) {
        auto book = std::make_unique<OB::OrderBook>();
        book->initialize();
        const int epochEnd = std::min(kDistNumBatchesHi, done + batchesPerBook);
        const int epochBatches = epochEnd - done;
        std::vector<t_orderid> ids;
        ids.reserve(static_cast<size_t>(epochBatches) * kDistBatch);
        for (int i = 0; i < epochBatches * kDistBatch; ++i)
          ids.push_back(book->limit(makeOrder(0, 100, 10)));
        size_t idx = 0;
        for (; done < epochEnd; ++done) {
          const uint64_t t0 = rdtsc_now();
          for (int k = 0; k < kDistBatch; ++k) book->cancel(ids[idx++]);
          const uint64_t t1 = rdtsc_now();
          perOrderNs[1].push_back(static_cast<double>(t1 - t0) * ns_per_tick /
                                  kDistBatch);
        }
      }
    }

    // Phase 3, batched: kDistBatch resting asks (untimed), then kDistBatch
    // crossing bids timed as one block. 2 limit() calls per sample, so this
    // is the tightest rotation budget of the 3 phases.
    {
      perOrderNs[2].reserve(kDistNumBatchesHi);
      const int batchesPerBook = kOrdersPerBookMargin / (2 * kDistBatch);
      int done = 0;
      while (done < kDistNumBatchesHi) {
        auto book = std::make_unique<OB::OrderBook>();
        book->initialize();
        for (int i = 0; i < 2000; ++i) {
          book->limit(makeOrder(1, 100, 10));
          book->limit(makeOrder(0, 100, 10));
        }
        const int epochEnd = std::min(kDistNumBatchesHi, done + batchesPerBook);
        int epochPos = 0;
        for (; done < epochEnd; ++done, ++epochPos) {
          for (int k = 0; k < kDistBatch; ++k)
            book->limit(makeOrder(1, 100, 10));
          if (done == 0 && getenv("RAW_BATCH_SEQ")) {
            // Diagnostic: per-call ticks within one batch, to see if the
            // fast/slow split is iid-random or patterned. Reintroduces
            // per-call lfence overhead, so this is not used for the real
            // measurement - only to inspect the sequence shape.
            for (int k = 0; k < kDistBatch; ++k) {
              const uint64_t s0 = rdtsc_now();
              book->limit(makeOrder(0, 100, 10));
              const uint64_t s1 = rdtsc_now();
              fprintf(
                  stderr, "%llu ", static_cast<unsigned long long>(s1 - s0));
            }
            fprintf(stderr, "\n");
            continue;
          }
          const uint64_t t0 = rdtsc_now();
          for (int k = 0; k < kDistBatch; ++k)
            book->limit(makeOrder(0, 100, 10));
          const uint64_t t1 = rdtsc_now();
          const double val =
              static_cast<double>(t1 - t0) * ns_per_tick / kDistBatch;
          perOrderNs[2].push_back(val);
          // Diagnostic: does batch cost correlate with position since the
          // last book rotation (epochPos==0 is the first timed batch after
          // a fresh OrderBook + warm-up)? Investigating a secondary,
          // suspiciously narrow cluster near p90 in the real distribution.
          if (getenv("EPOCH_DUMP")) fprintf(stderr, "%d %.4f\n", epochPos, val);
        }
      }
    }

    const char* titles[3] = {"Add, resting (no cross) - batched, ns/order",
                             "Cancel - batched, ns/order",
                             "Add, crossing (1 match) - batched, ns/order"};
    writeDistSvg(distSvgPath, titles, perOrderNs);
    printf(
        "\nbatched means run lower than the single-call \"net of timer\" "
        "numbers above "
        "(e.g. add-no-cross ~3ns here vs ~7ns single-call): the per-call "
        "lfence;rdtsc pair "
        "serializes the pipeline every call, which is itself a measurement "
        "artifact, not "
        "just a fixed additive overhead. The batched number is the more honest "
        "one.\n");
  }
  return 0;
}
