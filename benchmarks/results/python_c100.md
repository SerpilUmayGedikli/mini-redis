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
| mini | set | 100 | 30000 | 0.603 | 49,724 | 1.975 | 1.914 | 2.476 | 3.156 | 3.922 | 0 |
| mini | get | 100 | 30000 | 0.701 | 42,805 | 2.301 | 2.249 | 2.9 | 3.461 | 5.981 | 0 |
| redis | set | 100 | 30000 | 1.302 | 23,044 | 4.291 | 4.258 | 4.912 | 5.694 | 7.46 | 0 |
| redis | get | 100 | 30000 | 1.282 | 23,408 | 4.224 | 4.284 | 4.866 | 5.341 | 5.778 | 0 |
