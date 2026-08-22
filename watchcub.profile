# watchcub profile - generated 2026-08-22 14:26:12
# KEY=VALUE, # comments ignored. Not auto-loaded: pass it with
#   watchcub bench -p ./watchcub.profile
#

# keep = full boost clocks (highest perf) | off = fixed base clock (max reproducibility)
# off: this repo lives on before/after A/B comparisons (PERFORMANCE.md),
# often re-run across separate sessions/days. A same-day sequential A/B
# already caught a false 19% win from thermal/scheduler drift once this
# session - fixed clocks remove that variable, worth the ~2% headline
# throughput ceiling.
TURBO=off

# on = floor ALL cores at max freq (all-core throughput) | off = idle cores idle (max single-core boost)
# on: most benches here are multi-core (bench_sharded up to 12 shards,
# gateway + bench_gateway_load, itch_traffic_gen). score.cpp/bench_engine
# are single-threaded and would prefer off (~2% higher single-core boost,
# see watchcub's README) - override with --pinfreq=off for those runs.
PINFREQ=on

# hold = block deep C-states (lowest wake latency) | keep = allow CC6 (frees single-core boost budget on Zen)
# hold: shard.h's idle-poll (spin_pause) and the gateway's epoll loop both
# depend on real wake latency being low and consistent - a core coming
# out of a deep C-state is exactly the kind of noise this repo's own A/B
# methodology exists to catch (see PERFORMANCE.md's idle-spin section).
CSTATE=hold

# keep = leave hyperthreading as-is | off = disable SMT for the session
# keep: cpu_topology.h already ranks physical cores by IRQ load and never
# hands out an SMT sibling of a busy core (see harness/cpu_topology.h) -
# the repo's own pinning logic handles SMT, disabling it here would just
# renumber CPUs under that logic for no added benefit.
SMT=keep

# always | never | keep - transparent hugepages mode
# always: matches this box's existing default. OrderBook's fixed arenas
# are tens of MB (kMaxNumOrders=2,000,000, see engine/constants.h) - large
# enough that fewer TLB misses over the price ladders/order arena plausibly
# helps, not measured either way, left at the safe default.
THP=always

# C - verify/run warn when hottest sensor reaches this
# 80: raised from the 65 default. This box's hottest sensor reads 62-71C
# during normal, non-benchmark idle/light-load moments (watchcub status,
# checked live) - the 65 default would false-fire constantly here.
TEMP_WARN=80

# percent - verify warns when used RAM exceeds this
MEM_MAX=40

# fraction of nproc - verify warns when 1-min load exceeds this
# 0.3: raised from 0.05. This is a daily-driver desktop, not a dedicated
# bench box - a plain watchcub verify moments ago read load 2.70 (0.05 x
# 12 cores = 0.6, would always warn here). 0.3 (3.6 absolute) still catches
# a real contending compile/benchmark job, not normal desktop background.
LOAD_MAX=0.3

# kB - verify warns when swap in use exceeds this
SWAP_MAX=65536

# kB - verify warns when dirty pages exceed this
DIRTY_MAX=102400

# fraction - run warns when benchmark core dips below this x its max
FREQ_DIP=0.97

# seconds - freq/temp sampling interval during run
SAMPLE=0.5
