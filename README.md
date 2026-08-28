### Description

Python 3.12 cmdline utility that tries to find the max requests per second a remote HTTP server can handle a given requests.



### Usage

```
usage: rps_probe.py [-h] [--method METHOD] [--header 'K: V'] [--data DATA] [--timeout SECONDS] [--start-rate RPS] [--min-rate RPS] [--max-rate RPS] [--beta FACTOR] [--alpha-fraction FRAC] [--interval SECONDS] [--max-concurrency N] [--max-requests N] [--max-seconds SECONDS] [--tolerance FRACTION] [--safety-factor FACTOR] [--error-threshold FRACTION] [--max-retry-after SECONDS] [--convergence-peaks N] [--csv PATH] [--quiet]
                    url

Find the max sustainable requests/second for one URL. Only use against endpoints you are authorized to test.

positional arguments:
  url                   target URL

options:
  -h, --help            show this help message and exit
  --method METHOD       HTTP method (default GET)
  --header 'K: V'       request header, repeatable
  --data DATA           request body; implies POST
  --timeout SECONDS
  --start-rate RPS
  --min-rate RPS
  --max-rate RPS        hard ceiling; the probe never schedules above this
  --beta FACTOR         multiplicative decrease on throttle
  --alpha-fraction FRAC
                        additive increase, as a fraction of the first throttle rate
  --interval SECONDS    control interval
  --max-concurrency N   worker threads
  --max-requests N
  --max-seconds SECONDS
  --tolerance FRACTION
  --safety-factor FACTOR
  --error-threshold FRACTION
  --max-retry-after SECONDS
  --convergence-peaks N
  --csv PATH            write a per-interval log
  --quiet               print the verdict only
```


### Example

```
python rps_probe.py 'https://my.url.under.test' \
  --method GET \
  --timeout 3 \
  --start-rate 700 \
  --max-rate 1100 \
  --max-requests 100000 \
  --max-seconds 120 \
  --max-retry-after 3 \
  --max-concurrency 250 \
  --beta 0.7

rps_probe -> GET https://my.url.under.test
            cap 1100.0 rps, budget 100000 requests / 120s, 250 workers
            headers: none