# Resilio benchmark result

Generated: `2026-08-23T20:14:33.448571-04:00`

| Workers | Mean tasks/s | Speedup | Efficiency | Scheduling p95 | Queue p95 | Execution p95 | End-to-end p95 |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 105.045 | 1.000x | 1.000 | 572.187 ms | 3363.863 ms | 22.824 ms | 3753.098 ms |
| 2 | 122.417 | 1.165x | 0.583 | 459.709 ms | 2777.850 ms | 31.915 ms | 3118.906 ms |
| 4 | 117.483 | 1.118x | 0.280 | 364.384 ms | 2900.277 ms | 68.159 ms | 3257.719 ms |
| 8 | 114.098 | 1.086x | 0.136 | 501.262 ms | 2956.624 ms | 163.081 ms | 3433.907 ms |
| 16 | 98.267 | 0.935x | 0.058 | 359.761 ms | 3638.182 ms | 441.902 ms | 4085.526 ms |

Analysis: worker scaling is saturated at the measured control-plane/database boundary.

## Crash recovery

- Kill-to-success: `11.488 s`
- Lease-expiry-to-reclaim: `1255.418 ms`
- Attempts: `ABANDONED -> SUCCEEDED`

Raw per-task samples are retained in the adjacent JSON report.
