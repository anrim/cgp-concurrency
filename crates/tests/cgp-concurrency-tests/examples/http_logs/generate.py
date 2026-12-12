"""Print a repeatable sample of the HTTP log example's five-column format."""

import argparse
import random

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--rows", type=int, default=120)
args = parser.parse_args()
if args.rows < 0:
    parser.error("--rows must be nonnegative")

rng = random.Random(42)
endpoints = [
    ("GET", "/cart", 200, 40),
    ("POST", "/cart", 201, 75),
    ("GET", "/health", 200, 5),
]
for index in range(args.rows):
    if (index + 1) % 50 == 0:
        print("incomplete log record")
        continue
    minute = 2 + index // 30
    seconds = minute * 60 + rng.randrange(60)
    method, route, status, typical_ms = rng.choice(endpoints)
    latency_ms = rng.randint(typical_ms // 2, typical_ms * 2)
    if rng.randrange(12) == 0:
        status = 503
        latency_ms += 100
    print(seconds, method, route, status, latency_ms)
