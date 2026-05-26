from cassandra.cluster import Cluster
from cassandra import ConsistencyLevel
from uuid import uuid4
from datetime import datetime
import random
import time
import csv
import argparse
import statistics
from concurrent.futures import ThreadPoolExecutor, as_completed


CASSANDRA_HOSTS = ["192.168.56.101", "192.168.56.102"]
KEYSPACE = "product_reviews"

CONSISTENCY_MAP = {
    "ONE": ConsistencyLevel.ONE,
    "QUORUM": ConsistencyLevel.QUORUM,
    "ALL": ConsistencyLevel.ALL,
}


def percentile(values, p):
    if not values:
        return 0
    values = sorted(values)
    index = int((p / 100) * (len(values) - 1))
    return values[index]


def create_table(session):
    session.execute("""
        CREATE TABLE IF NOT EXISTS advanced_write_benchmark_reviews (
            product_id text,
            review_time timestamp,
            review_id uuid,
            reviewer_id text,
            rating int,
            summary text,
            review_text text,
            PRIMARY KEY (product_id, review_time, review_id)
        ) WITH CLUSTERING ORDER BY (review_time DESC, review_id ASC);
    """)


def execute_write(session, prepared_stmt, i):
    product_ids = [
        "B007WTAJTO",
        "BENCHMARK-PRODUCT-1",
        "BENCHMARK-PRODUCT-2",
        "BENCHMARK-PRODUCT-3",
        "BENCHMARK-PRODUCT-4"
    ]

    product_id = random.choice(product_ids)
    review_time = datetime.utcnow()
    review_id = uuid4()
    reviewer_id = f"advanced_benchmark_user_{i}"
    rating = random.randint(1, 5)
    summary = f"Advanced benchmark review {i}"
    review_text = "Synthetic benchmark review used for aggressive Cassandra write testing."

    start = time.perf_counter()

    try:
        session.execute(prepared_stmt, (
            product_id,
            review_time,
            review_id,
            reviewer_id,
            rating,
            summary,
            review_text
        ))
        end = time.perf_counter()
        return True, (end - start) * 1000, None

    except Exception as e:
        end = time.perf_counter()
        return False, (end - start) * 1000, str(e)


def run_benchmark(total_writes, concurrency, consistency_name, output_csv):
    consistency_level = CONSISTENCY_MAP[consistency_name]

    print("Connecting to Cassandra cluster...")
    cluster = Cluster(CASSANDRA_HOSTS)
    session = cluster.connect(KEYSPACE)

    create_table(session)

    prepared_stmt = session.prepare("""
        INSERT INTO advanced_write_benchmark_reviews
        (product_id, review_time, review_id, reviewer_id, rating, summary, review_text)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """)
    prepared_stmt.consistency_level = consistency_level

    print("\nAdvanced Write Benchmark")
    print(f"Total writes: {total_writes}")
    print(f"Concurrency: {concurrency}")
    print(f"Consistency level: {consistency_name}")
    print("Starting benchmark...\n")

    latencies = []
    errors = []
    successful = 0
    failed = 0

    benchmark_start = time.perf_counter()

    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        futures = [
            executor.submit(execute_write, session, prepared_stmt, i)
            for i in range(total_writes)
        ]

        for future in as_completed(futures):
            success, latency_ms, error = future.result()
            latencies.append(latency_ms)

            if success:
                successful += 1
            else:
                failed += 1
                errors.append(error)

    benchmark_end = time.perf_counter()
    duration = benchmark_end - benchmark_start
    throughput = successful / duration if duration > 0 else 0
    error_rate = (failed / total_writes) * 100 if total_writes > 0 else 0

    result = {
        "benchmark": "advanced_write",
        "total_operations": total_writes,
        "successful": successful,
        "failed": failed,
        "error_rate_percent": round(error_rate, 2),
        "duration_seconds": round(duration, 3),
        "throughput_ops_per_second": round(throughput, 2),
        "avg_latency_ms": round(statistics.mean(latencies), 3) if latencies else 0,
        "p50_latency_ms": round(percentile(latencies, 50), 3),
        "p95_latency_ms": round(percentile(latencies, 95), 3),
        "p99_latency_ms": round(percentile(latencies, 99), 3),
        "max_latency_ms": round(max(latencies), 3) if latencies else 0,
        "concurrency": concurrency,
        "consistency": consistency_name
    }

    print("Benchmark completed.")
    for key, value in result.items():
        print(f"{key}: {value}")

    if errors:
        print("\nSample errors:")
        for error in errors[:5]:
            print(error)

    with open(output_csv, "a", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=result.keys())

        if file.tell() == 0:
            writer.writeheader()

        writer.writerow(result)

    print(f"\nResult saved to: {output_csv}")

    cluster.shutdown()


def main():
    parser = argparse.ArgumentParser(description="Advanced Cassandra write benchmark")

    parser.add_argument("--writes", type=int, default=5000)
    parser.add_argument("--concurrency", type=int, default=20)
    parser.add_argument("--consistency", choices=["ONE", "QUORUM", "ALL"], default="ONE")
    parser.add_argument("--output", default="/vagrant/advanced_benchmark_results.csv")

    args = parser.parse_args()

    run_benchmark(
        total_writes=args.writes,
        concurrency=args.concurrency,
        consistency_name=args.consistency,
        output_csv=args.output
    )


if __name__ == "__main__":
    main()
