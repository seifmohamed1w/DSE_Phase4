from cassandra.cluster import Cluster
from cassandra import ConsistencyLevel
from concurrent.futures import ThreadPoolExecutor, as_completed
import time
import random
import statistics

CASSANDRA_HOSTS = ["192.168.56.101", "192.168.56.102"]
KEYSPACE = "product_reviews"

PRODUCT_PREFIX = "BENCH-PRODUCT"
NUM_PRODUCTS = 100

TOTAL_QUERIES = 5000
CONCURRENT_WORKERS = 25
CONSISTENCY = ConsistencyLevel.ONE

PRODUCT_IDS = [f"{PRODUCT_PREFIX}-{i:04d}" for i in range(NUM_PRODUCTS)]


def percentile(values, p):
    if not values:
        return 0
    values = sorted(values)
    index = int((p / 100) * (len(values) - 1))
    return values[index]


def run_query(session, prepared_statements):
    product_id = random.choice(PRODUCT_IDS)
    query_type = random.choice([
        "summary",
        "latest_reviews",
        "rating_filter"
    ])

    start = time.time()

    try:
        if query_type == "summary":
            rows = list(session.execute(
                prepared_statements["summary"],
                (product_id,)
            ))

        elif query_type == "latest_reviews":
            rows = list(session.execute(
                prepared_statements["latest_reviews"],
                (product_id,)
            ))

        else:
            rating = random.randint(1, 5)
            rows = list(session.execute(
                prepared_statements["rating_filter"],
                (product_id, rating)
            ))

        end = time.time()

        return {
            "success": True,
            "query_type": query_type,
            "latency_ms": (end - start) * 1000,
            "rows_returned": len(rows),
            "error": None
        }

    except Exception as e:
        end = time.time()

        return {
            "success": False,
            "query_type": query_type,
            "latency_ms": (end - start) * 1000,
            "rows_returned": 0,
            "error": str(e)
        }


def main():
    print("Connecting to Cassandra cluster...")
    cluster = Cluster(CASSANDRA_HOSTS)
    session = cluster.connect(KEYSPACE)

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

    for stmt in [summary_stmt, latest_stmt, rating_stmt]:
        stmt.consistency_level = CONSISTENCY

    prepared_statements = {
        "summary": summary_stmt,
        "latest_reviews": latest_stmt,
        "rating_filter": rating_stmt
    }

    print("\nStarting advanced read benchmark...")
    print(f"Total queries: {TOTAL_QUERIES}")
    print(f"Concurrent workers: {CONCURRENT_WORKERS}")
    print(f"Products tested: {NUM_PRODUCTS}")
    print(f"Consistency level: {CONSISTENCY}")

    results = []

    benchmark_start = time.time()

    with ThreadPoolExecutor(max_workers=CONCURRENT_WORKERS) as executor:
        futures = [
            executor.submit(run_query, session, prepared_statements)
            for _ in range(TOTAL_QUERIES)
        ]

        for future in as_completed(futures):
            results.append(future.result())

    benchmark_end = time.time()
    total_time = benchmark_end - benchmark_start

    successful = [r for r in results if r["success"]]
    failed = [r for r in results if not r["success"]]
    latencies = [r["latency_ms"] for r in successful]

    throughput = len(successful) / total_time if total_time > 0 else 0
    error_rate = (len(failed) / TOTAL_QUERIES) * 100

    print("\nAdvanced read benchmark completed.")
    print(f"Total queries planned: {TOTAL_QUERIES}")
    print(f"Successful queries: {len(successful)}")
    print(f"Failed queries: {len(failed)}")
    print(f"Error rate: {error_rate:.2f}%")
    print(f"Total execution time: {total_time:.2f} seconds")
    print(f"Read throughput: {throughput:.2f} queries/second")

    if latencies:
        print(f"Average latency: {statistics.mean(latencies):.2f} ms")
        print(f"Minimum latency: {min(latencies):.2f} ms")
        print(f"Maximum latency: {max(latencies):.2f} ms")
        print(f"P50 latency: {percentile(latencies, 50):.2f} ms")
        print(f"P95 latency: {percentile(latencies, 95):.2f} ms")
        print(f"P99 latency: {percentile(latencies, 99):.2f} ms")

    print("\nBreakdown by query type:")

    for query_type in ["summary", "latest_reviews", "rating_filter"]:
        subset = [r for r in successful if r["query_type"] == query_type]
        subset_latencies = [r["latency_ms"] for r in subset]

        if subset_latencies:
            print(f"\n{query_type}")
            print(f"Queries: {len(subset)}")
            print(f"Average latency: {statistics.mean(subset_latencies):.2f} ms")
            print(f"P95 latency: {percentile(subset_latencies, 95):.2f} ms")
            print(f"P99 latency: {percentile(subset_latencies, 99):.2f} ms")

    if failed:
        print("\nSample errors:")
        for error in failed[:5]:
            print(error["error"])

    cluster.shutdown()


if __name__ == "__main__":
    main()
