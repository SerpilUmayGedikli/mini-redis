**Environment**

- **platform**: Linux-6.18.44-fc-v880-x86_64-with-glibc2.39
- **python**: 3.13.18
- **cpu_count**: 2
- **machine**: x86_64
- **cpu_model**: Intel(R) Xeon(R) Processor @ 2.10GHz
- **mem_total**: 8216208 kB
- **value size**: 32 bytes, **keyspace**: 10000, **pipeline**: 1

| target | workload | clients | requests | duration (s) | ops/s | avg ms | p50 ms | p95 ms | p99 ms | max ms | errors |
|---|---|---|---|---|---|---|---|---|---|---|---|
| mini | set | 1 | 30000 | 3.172 | 9,458 | 0.098 | 0.092 | 0.131 | 0.189 | 1.249 | 0 |
| mini | get | 1 | 30000 | 3.151 | 9,520 | 0.098 | 0.089 | 0.128 | 0.228 | 5.446 | 0 |
| redis | set | 1 | 30000 | 1.928 | 15,557 | 0.057 | 0.057 | 0.077 | 0.124 | 1.761 | 0 |
| redis | get | 1 | 30000 | 1.907 | 15,735 | 0.057 | 0.054 | 0.078 | 0.117 | 4.082 | 0 |
