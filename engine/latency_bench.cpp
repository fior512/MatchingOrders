// Per-call latency, individually timed (unlike batched bench.cpp/score.cpp).
// 3 phases: add no cross, cancel, add crossing (1 match). Only the timed
// call in each phase counts, setup is untimed.
//
// Single-call timing hits discrete rdtsc tick values, not a spread: TSC
// quantization, not real variance. report() prints that table as is.
// measureTimerOverheadNs() reports the lfence;rdtsc pair's own cost so it
// does not silently inflate the mean op cost.
//
// --dist-svg <path> instead batches (see kDistBatch below) for a real
// per-order distribution. RAW_BATCH_SEQ=1 dumps phase 3's first batch to
// stderr for inspection, reintroduces per-call overhead so not for real use.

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
constexpr size_t kRestingDepthCap = 8;  // phase 1: bound FIFO depth

static inline uint64_t rdtsc_now() {
  unsigned lo, hi;
  __asm__ __volatile__("lfence\n\trdtsc" : "=a"(lo), "=d"(hi));
  return (static_cast<uint64_t>(hi) << 32) | lo;
}

// Seconds per tick for the invariant TSC, calibrated against CLOCK_MONOTONIC.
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

// Rows for tick values >=0.05% of samples, ns-converted. Rest folds into
// one tail row (scheduler/interrupt noise) instead of a smeared histogram.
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

// SVG bars, log10(count) height, one per row above the 0.05% cutoff plus
// a tail bar. Geometry computed here, not hand-placed in the write-up.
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

// Single-call timing only sees timer quantization, not real variance
// (rdtsc floor ~10ns dwarfs the op). Batching kDistBatch calls under one
// rdtsc pair and dividing recovers real per-order variance.
// A batch's achievable sums are capped at kDistBatch+1 distinct values
// (finite Binomial-mixture support), so bin count must stay under that.
// kDistBatch=9000 clears 200 histogram bins with margin.
constexpr int kDistBatch = 9000;
constexpr int kDistNumBatches = 2000000;  // phase 1 (add, no cross)
// Cancel/crossing are tighter distributions (stddev/mean much smaller),
// so 5x the batches for more KDE points at the same value ceiling.
constexpr int kDistNumBatchesHi =
    10000000;  // phase 2 (cancel), phase 3 (add crossing)

// Order ids never reused, arrays sized kMaxNumOrders: one book cannot
// outlive that many limit() calls. Rotate to a fresh book at this margin.
constexpr int kOrdersPerBookMargin = 1900000;

struct DistStats {
  double mean = 0, stddev = 0, min = 0, max = 0;
  double p1 = 0, p10 = 0, p25 = 0, p50 = 0, p75 = 0, p90 = 0, p99 = 0, p999 = 0;
};

DistStats computeStats(std::vector<double> v) {  // by value, sorts own copy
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

// Distinct values in [lo, hi], caps bin count so a small achievable-value
// space isn't over-subdivided into empty bins.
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

// Nice step (1/2/2.5/5 x 10^k) near range/targetTicks so tick labels land
// on round numbers.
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

// Linear histogram over [lo, hi]. Out-of-range samples counted in
// below/above, not smeared into edge bins.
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

// Fixed-point percent, never scientific notation, trailing zeros trimmed.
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

// Break glyph at a clipped axis edge, label placed clear of y-axis
// labels and panel title.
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

// One panel: step-histogram over [p1, p99], log frequency y-axis,
// p50/p90/p99 markers. All geometry computed from real bin counts.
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

  // Log y-axis, gridlines at nice 1/2/5 x 10^k values. Capped to
  // kMaxDecadeSpan decades so one stray hit can't crush the real bins.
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

  // Gaussian KDE, each bin treated as a weighted point mass, Silverman's
  // rule bandwidth. Only worth drawing for phases with enough samples.
  if (withKde) {
    const uint64_t nInRange = static_cast<uint64_t>(total) - below - above;
    if (nInRange > 1) {
      const double bw = std::max(
          1.06 * stats.stddev * std::pow(static_cast<double>(nInRange), -0.2),
          (hi - lo) / static_cast<double>(bins.size()));
      // kdeCount(x) = binWidth/(bw*sqrt(2pi)) * sum count_i * exp(-0.5*z_i^2).
      // Comparable to histogram bar heights, 1/n and *n already cancel.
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

  // x-axis ticks at the same nice step bin width is a sub-multiple of, so
  // ticks and bin edges coincide.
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

  // p50/p90/p99 only: p1/p99 already set the plot range, p10/p99.9 were
  // redundant with p50/p90 and the break mark.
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

  // Plot clips at [p1, p99]. Real samples exist outside it, mark both
  // cuts with a break glyph instead of an unexplained axis stop.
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
  // One file per phase: each is an independent measurement.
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
    const bool withKde = true;

    // [p1, p99], not [min, p999]: min/p99.9 drift outward as sample count
    // grows, bad plot bounds. Both tails still counted and marked.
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

    // Text moved out of the SVG, printed here instead of drawn.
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

    // No per-batch depth trim: an earlier version's trim-then-insert
    // switch right at the timing boundary was an extra noise source.
    // Book rotation below is the only depth reset now.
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

    // Pre-insert one epoch's ids untimed, cancel in batches, rotate books.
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

    // 2 limit() calls per sample here, tightest rotation budget of the 3.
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
            // Diagnostic only: reintroduces per-call lfence overhead.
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
          // Diagnostic: batch cost vs position since last book rotation.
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
