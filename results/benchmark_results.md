# Benchmark Results

N=200 jobs, series length=2000, MA window=20

| Framework | Workers | Jobs | Enqueue (s) | Total (s) | Jobs/sec |
|---|---|---|---|---|---|
| celery | 1 | 200 | 0.2259 | 0.4296 | 465.59 |
| celery | 4 | 200 | 0.2133 | 0.2485 | 804.71 |
| rq | 1 | 200 | 0.2621 | 1.7196 | 116.31 |
| rq | 4 | 200 | 0.3069 | 0.6253 | 319.82 |
