# rate-limiter-py

Thread-safe, standard-library Python rate limiting and concurrent workload telemetry. GPL-3.0-or-later.

## Run

Python 3.9 or newer; no pip dependencies.

```bash
python3 main.py --test
python3 main.py --dashboard --format text
python3 main.py --rate 100 --capacity 20 --requests 500 --workers 8 --format text
python3 main.py --algorithm sliding --rate 20 --capacity 10 --requests 50
python3 main.py --format csv --output results.csv
python3 main.py --format prometheus --output metrics.prom
```

The default command emits JSON. The dashboard updates on interactive stderr only and exits when the finite workload finishes. Ctrl-C cancels pending requests. `--timeout` is per request, not a global runtime limit. `--weight` sets token cost per request. `--no-color` disables ANSI colors.

## Library

```python
from main import RateLimiter

limiter = RateLimiter(10, 20)
if limiter.wait_for_tokens(2, max_wait_seconds=1):
    print(limiter.get_statistics())
```

The token bucket uses a monotonic clock, condition variable and FIFO queue. Nonblocking calls do not bypass queued requests. Reconfiguration is atomic with acquisition and cannot shrink capacity below a queued request. Cancellation is polled at up to 50 ms intervals, subject to scheduling. A zero timeout means an immediate attempt.

The sliding window limits weighted admissions over a rolling interval of capacity/rate seconds; configuration is immutable for this variant. The leaky bucket is a meter equivalent to the token bucket, not a paced output shaper. Statistics count immediate acquisition attempts separately from queued outcomes; `total_denied` includes initial unsuccessful attempts that may later succeed. Latency percentiles include successful and unsuccessful workload requests. Metrics export is a snapshot, not an HTTP server. The limiter is process-local, not distributed.

## Verification

Run `python3 main.py --test` for original and regression tests. Python 3.9 syntax compatibility is targeted; runtime testing on AlmaLinux is still required. Timing tests depend on OS scheduling.
