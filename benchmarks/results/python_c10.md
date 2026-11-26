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
| mini | set | 10 | 30000 | 0.949 | 31,614 | 0.311 | 0.266 | 0.49 | 0.922 | 5.717 | 0 |
| mini | get | 10 | 30000 | 0.901 | 33,297 | 0.295 | 0.265 | 0.459 | 0.613 | 4.336 | 0 |
| redis | set | 10 | 30000 | 1.397 | 21,477 | 0.457 | 0.419 | 0.675 | 0.951 | 3.84 | 0 |
| redis | get | 10 | 30000 | 1.418 | 21,161 | 0.465 | 0.436 | 0.597 | 0.967 | 5.179 | 0 |
