#!/usr/bin/env bash
# Count-Min Sketch against exact counting on one million fashion events.
# Writes sketch.csv and hyperloglog.csv in benchmarks/results/. Needs Docker and the packages of producer/requirements.txt.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p benchmarks/results && chmod 777 benchmarks/results
python3 producer/generate_data.py --records 1060000 --minutes 25 --seed 42 --out data/benchmark
docker compose build spark
docker compose run --rm --no-deps -v "$PWD/data/benchmark:/data:ro" -v "$PWD/benchmarks/results:/results" spark \
  /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 3g \
  --class seawithin.SketchBenchmark /opt/sea-within.jar /data/fashion_events.jsonl /results/sketch.csv /results/hyperloglog.csv
