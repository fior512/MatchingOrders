# watchcub profile. Generated 2026-08-25 12:41:21.
# Format: KEY=VALUE. # starts a comment.
# Not auto-loaded. Pass it: watchcub bench -p ./watchcub.profile
# Covers every setting bench can change. Edit any value below.
# Same keys as the CLI flags. This file replaces the bench preset.

# keep = full boost clocks (highest perf). off = fixed base clock (max reproducibility)
TURBO=keep

# on = floor ALL cores at PINFREQ_TARGET (all-core throughput). off = idle cores idle (max single-core boost)
# PERFORMANCE.md's Monitoring section documents this profile as the shared
# baseline for the whole suite (sharding/gateway/wal are genuinely
# multi-threaded, and rely on all-core pinning for stable A/B ratios) -
# on is correct here even though single-threaded latency_bench doesn't need it.
PINFREQ=on

# max = pin to scaling_max_freq, or a kHz number. Used only when PINFREQ=on
PINFREQ_TARGET=max

# hold = block deep C-states (lowest wake latency). keep = allow CC6 (frees single-core boost budget on Zen)
# hold, matching PERFORMANCE.md's documented convention (see PINFREQ above).
CSTATE=hold

# keep = leave hyperthreading as-is. off = disable SMT for the session
SMT=keep

# always | never | keep. Transparent hugepages mode
THP=always

# never | always | madvise | keep. Transparent hugepages defrag mode
THP_DEFRAG=never

# cpufreq governor for every policy, or keep to leave as-is
GOVERNOR=performance

# energy_performance_preference for every policy, or keep to leave as-is
EPP=performance

# vm.swappiness value, or keep to leave as-is
SWAPPINESS=1

# kernel.numa_balancing value, or keep to leave as-is
NUMA_BALANCING=0

# kernel.randomize_va_space value (0/1/2), or keep to leave as-is
ASLR=0

# kernel.nmi_watchdog value, or keep to leave as-is
NMI_WATCHDOG=0

# on = drop page cache once before bench. off = leave cache as-is
DROP_CACHES=on

# This box has an RTX 4070 Ti + Raphael iGPU, but every bench target here
# (latency_bench, bench_engine, score, ...) is CPU-only matching-engine code
# that never touches either GPU. Forcing persistence/max clocks on hardware
# the benchmark doesn't use just burns power/heat for no reproducibility gain
# - leave all GPU state alone.

# on|off|keep. NVIDIA persistence mode (nvidia-smi -pm)
NVIDIA_PERSIST=keep

# max = lock SM+mem clocks to their max. keep = leave clocks as-is
NVIDIA_CLOCK=keep

# value for power_dpm_force_performance_level (e.g. high, auto), or keep
AMDGPU_PERF=keep

# value for rocm-smi --setperflevel (e.g. high, auto), or keep
ROCM_PERF=keep

# dir. bench state save directory (--state=DIR / WATCHCUB_STATE)
STATE=/var/tmp/watchcub-state
