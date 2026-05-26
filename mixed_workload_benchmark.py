from cassandra.cluster import Cluster
from cassandra import ConsistencyLevel
from concurrent.futures import ThreadPoolExecutor, as_completed
from uuid import uuid4
from datetime import datetime
import random
import time
import statistics

CASSANDRA_HOSTS = ["192.168.56.101", "192.168.56.102"]
KEYSPACE = "product_reviews"

PRODUCT_PREFIX = "BENCH-PRODUCT"
WRITE_PRODUCT_PREFIX = "MIXED-WRITE-PRODUCT"

NUM_READ_PRODUCTS = 100
NUM_WRITE_PRODUCTS = 100

TOTAL_OPERATIONS = 10000
CONCURRENT_WORKERS = 30

READ_PERCENTAGE = 70
WRITE_PERCENTAGE = 30

CONSISTENCY = ConsistencyLevel.ONE

READ_PRODUCT_IDS = [f"{PRODUCT_PREFIX}-{i:04d}" for i in range(NUM_READ_PRODUCTS)]
WRITE_PRODUCT_IDS = [f"{WRITE_PRODUCT_PREFIX}-{i:04d}" for i in range(NUM_WRITE_PRODUCTS)]


def percentile(values, p):
    if not values:
        return 0
    values = sorted(values)
    index = int((p / 100) * (len(values) - 1))
    return values[index]


def run_operation(session, statements, i):
    operation_choice = random.randint(1, 100)

    if operation_choice <= READ_PERCENTAGE:
        operation_type = "read"
    else:
        operation_type = "write"

    start = time.time()

    try:
        if operation_type == "read":
            query_type = random.choice(["summary", "latest_reviews", "rating_filter"])
            product_id = random.choice(READ_PRODUCT_IDS)

            if query_type == "summary":
                rows = list(session.execute(statements["summary"], (product_id,)))

            elif query_type == "latest_reviews":
                rows = list(session.execute(statements["latest_reviews"], (product_id,)))

            else:
                rating = random.randint(1, 5)
                rows = list(session.execute(statements["rating_filter"], (product_id, rating)))

            end = time.time()

            return {
                "success": True,
                "operation_type": "read",
                "query_type": query_type,
                "latency_ms": (end - start) * 1000,
                "rows_returned": len(rows),
                "error": None
            }

        else:
            product_id = random.choice(WRITE_PRODUCT_IDS)

            session.execute(statements["insert"], (
                product_id,
                datetime.utcnow(),
                uuid4(),
                f"mixed_user_{random.randint(1, 1000000)}",
                random.randint(1, 5),
                f"Mixed benchmark review {i}",
                "Synthetic review generated during mixed workload benchmark."
            ))

            end = time.time()

            return {
                "success": True,
                "operation_type": "write",
                "query_type": None,
                "latency_ms": (end - start) * 1000,
                "rows_returned": 0,
                "error": None
            }

    except Exception as e:
        end = time.time()

        return {
            "success": False,
            "operation_type": operation_type,
            "query_type": None,
            "latency_ms": (end - start) * 1000,
            "rows_returned": 0,
            "error": str(e)
        }


def main():
    print("Connecting to Cassandra cluster...")
    cluster = Cluster(CASSANDRA_HOSTS)
    session = cluster.connect(KEYSPACE)

    session.execute("""
        CREATE TABLE IF NOT EXISTS mixed_workload_writes (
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

    summary_stmt = session.prepare("""
        SELECT product_id, total_reviews, average_rating
        FROM benchmark_product_rating_summary
        WHERE product_id = ?
    """)

    latest_stmt = session.prepare("""
        SELECT product_id, review_time, rating, reviewer_id, summary
        FROM benchmark_reviews_by_product
        WHERE product_id = ?
        LIMIT 20
    """)

    rating_stmt = session.prepare("""
        SELECT product_id, rating, review_time, reviewer_id, summary
        FROM benchmark_reviews_by_product_rating
        WHERE product_id = ? AND rating = ?
        LIMIT 20
    """)

    insert_stmt = session.prepare("""
        INSERT INTO mixed_workload_writes
        (product_id, review_time, review_id, reviewer_id, rating, summary, review_text)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """)

    for stmt in [summary_stmt, latest_stmt, rating_stmt, insert_stmt]:
        stmt.consistency_level = CONSISTENCY

    statements = {
        "summary": summary_stmt,
        "latest_reviews": latest_stmt,
        "rating_filter": rating_stmt,
        "insert": insert_stmt
    }

    print("\nStarting mixed workload benchmark...")
    print(f"Total operations: {TOTAL_OPERATIONS}")
    print(f"Concurrent workers: {CONCURRENT_WORKERS}")
    print(f"Read percentage: {READ_PERCENTAGE}%")
    print(f"Write percentage: {WRITE_PERCENTAGE}%")
    print(f"Consistency level: {CONSISTENCY}")

    results = []

    benchmark_start = time.time()

    with ThreadPoolExecutor(max_workers=CONCURRENT_WORKERS) as executor:
        futures = [
            executor.submit(run_operation, session, statements, i)
            for i in range(TOTAL_OPERATIONS)
        ]

        for future in as_completed(futures):
            results.append(future.result())

    benchmark_end = time.time()
    total_time = benchmark_end - benchmark_start

    successful = [r for r in results if r["success"]]
    failed = [r for r in results if not r["success"]]

    reads = [r for r in successful if r["operation_type"] == "read"]
    writes = [r for r in successful if r["operation_type"] == "write"]

    read_latencies = [r["latency_ms"] for r in reads]
    write_latencies = [r["latency_ms"] for r in writes]
    all_latencies = [r["latency_ms"] for r in successful]

    total_throughput = len(successful) / total_time if total_time > 0 else 0
    read_throughput = len(reads) / total_time if total_time > 0 else 0
    write_throughput = len(writes) / total_time if total_time > 0 else 0
    error_rate = (len(failed) / TOTAL_OPERATIONS) * 100

    print("\nMixed workload benchmark completed.")
    print(f"Total operations planned: {TOTAL_OPERATIONS}")
    print(f"Successful operations: {len(successful)}")
    print(f"Failed operations: {len(failed)}")
    print(f"Error rate: {error_rate:.2f}%")
    print(f"Total execution time: {total_time:.2f} seconds")
    print(f"Overall throughput: {total_throughput:.2f} operations/second")
    print(f"Read operations completed: {len(reads)}")
    print(f"Write operations completed: {len(writes)}")
    print(f"Read throughput: {read_throughput:.2f} reads/second")
    print(f"Write throughput: {write_throughput:.2f} writes/second")

    if all_latencies:
        print("\nOverall latency:")
        print(f"Average latency: {statistics.mean(all_latencies):.2f} ms")
        print(f"P50 latency: {percentile(all_latencies, 50):.2f} ms")
        print(f"P95 latency: {percentile(all_latencies, 95):.2f} ms")
        print(f"P99 latency: {percentile(all_latencies, 99):.2f} ms")
        print(f"Maximum latency: {max(all_latencies):.2f} ms")

    if read_latencies:
        print("\nRead latency:")
        print(f"Average read latency: {statistics.mean(read_latencies):.2f} ms")
        print(f"P95 read latency: {percentile(read_latencies, 95):.2f} ms")
        print(f"P99 read latency: {percentile(read_latencies, 99):.2f} ms")

    if write_latencies:
        print("\nWrite latency:")
        print(f"Average write latency: {statistics.mean(write_latencies):.2f} ms")
        print(f"P95 write latency: {percentile(write_latencies, 95):.2f} ms")
        print(f"P99 write latency: {percentile(write_latencies, 99):.2f} ms")

    if failed:
        print("\nSample errors:")
        for error in failed[:5]:
            print(error["error"])

    cluster.shutdown()


if __name__ == "__main__":
    main()
