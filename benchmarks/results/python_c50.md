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
| mini | set | 50 | 100000 | 2.09 | 47,851 | 1.038 | 0.978 | 1.461 | 1.944 | 4.293 | 0 |
| mini | get | 50 | 100000 | 2.303 | 43,419 | 1.144 | 1.025 | 2.005 | 2.483 | 5.062 | 0 |
| mini | mixed | 50 | 100000 | 2.218 | 45,080 | 1.102 | 1.037 | 1.467 | 1.935 | 6.593 | 0 |
| redis | set | 50 | 100000 | 4.293 | 23,296 | 2.135 | 2.077 | 2.83 | 3.376 | 9.276 | 0 |
| redis | get | 50 | 100000 | 4.429 | 22,581 | 2.204 | 2.109 | 2.966 | 3.308 | 7.422 | 0 |
| redis | mixed | 50 | 100000 | 4.408 | 22,685 | 2.192 | 2.096 | 2.955 | 3.84 | 15.425 | 0 |
