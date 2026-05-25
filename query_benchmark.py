from cassandra.cluster import Cluster
import time
import statistics

CASSANDRA_HOSTS = ["192.168.56.101", "192.168.56.102"]
KEYSPACE = "product_reviews"
PRODUCT_ID = "B007WTAJTO"
ITERATIONS = 50

queries = {
    "product_summary": """
        SELECT product_id, total_reviews, average_rating,
               rating_1_count, rating_2_count, rating_3_count,
               rating_4_count, rating_5_count
        FROM product_rating_summary
        WHERE product_id = %s
    """,
    "latest_reviews_by_product": """
        SELECT product_id, review_time, rating, reviewer_id, summary
        FROM reviews_by_product
        WHERE product_id = %s
        LIMIT 10
    """,
    "five_star_reviews_by_product": """
        SELECT product_id, rating, review_time, reviewer_id, summary
        FROM reviews_by_product_rating
        WHERE product_id = %s AND rating = 5
        LIMIT 10
    """
}

def benchmark_query(session, query_name, query, params):
    latencies = []

    for _ in range(ITERATIONS):
        start_time = time.time()
        rows = list(session.execute(query, params))
        end_time = time.time()

        latency_ms = (end_time - start_time) * 1000
        latencies.append(latency_ms)

    print(f"\nBenchmark: {query_name}")
    print(f"Iterations: {ITERATIONS}")
    print(f"Rows returned in last run: {len(rows)}")
    print(f"Average latency: {statistics.mean(latencies):.2f} ms")
    print(f"Minimum latency: {min(latencies):.2f} ms")
    print(f"Maximum latency: {max(latencies):.2f} ms")

def main():
    print("Connecting to Cassandra cluster...")
    cluster = Cluster(CASSANDRA_HOSTS)
    session = cluster.connect(KEYSPACE)

    benchmark_query(
        session,
        "product_summary",
        queries["product_summary"],
        (PRODUCT_ID,)
    )

    benchmark_query(
        session,
        "latest_reviews_by_product",
        queries["latest_reviews_by_product"],
        (PRODUCT_ID,)
    )

    benchmark_query(
        session,
        "five_star_reviews_by_product",
        queries["five_star_reviews_by_product"],
        (PRODUCT_ID,)
    )

    cluster.shutdown()

if __name__ == "__main__":
    main()
