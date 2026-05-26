from cassandra.cluster import Cluster
from cassandra import ConsistencyLevel
from uuid import uuid4
from datetime import datetime, timedelta
import random
import time
import statistics

CASSANDRA_HOSTS = ["192.168.56.101", "192.168.56.102"]
KEYSPACE = "product_reviews"

NUM_PRODUCTS = 100
REVIEWS_PER_PRODUCT = 1000
TOTAL_ROWS = NUM_PRODUCTS * REVIEWS_PER_PRODUCT

CONSISTENCY = ConsistencyLevel.ONE

PRODUCT_PREFIX = "BENCH-PRODUCT"


def percentile(values, p):
    if not values:
        return 0
    values = sorted(values)
    index = int((p / 100) * (len(values) - 1))
    return values[index]


def main():
    print("Connecting to Cassandra cluster...")
    cluster = Cluster(CASSANDRA_HOSTS)
    session = cluster.connect(KEYSPACE)

    print("Creating aggressive benchmark tables...")

    session.execute("""
        CREATE TABLE IF NOT EXISTS benchmark_reviews_by_product (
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

    session.execute("""
        CREATE TABLE IF NOT EXISTS benchmark_reviews_by_product_rating (
            product_id text,
            rating int,
            review_time timestamp,
            review_id uuid,
            reviewer_id text,
            summary text,
            review_text text,
            PRIMARY KEY ((product_id, rating), review_time, review_id)
        ) WITH CLUSTERING ORDER BY (review_time DESC, review_id ASC);
    """)

    session.execute("""
        CREATE TABLE IF NOT EXISTS benchmark_product_rating_summary (
            product_id text PRIMARY KEY,
            total_reviews int,
            average_rating decimal,
            rating_1_count int,
            rating_2_count int,
            rating_3_count int,
            rating_4_count int,
            rating_5_count int
        );
    """)

    insert_by_product = session.prepare("""
        INSERT INTO benchmark_reviews_by_product
        (product_id, review_time, review_id, reviewer_id, rating, summary, review_text)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """)

    insert_by_product_rating = session.prepare("""
        INSERT INTO benchmark_reviews_by_product_rating
        (product_id, rating, review_time, review_id, reviewer_id, summary, review_text)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """)

    insert_summary = session.prepare("""
        INSERT INTO benchmark_product_rating_summary
        (product_id, total_reviews, average_rating,
         rating_1_count, rating_2_count, rating_3_count,
         rating_4_count, rating_5_count)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    """)

    insert_by_product.consistency_level = CONSISTENCY
    insert_by_product_rating.consistency_level = CONSISTENCY
    insert_summary.consistency_level = CONSISTENCY

    print("\nStarting dataset seeding...")
    print(f"Products: {NUM_PRODUCTS}")
    print(f"Reviews per product: {REVIEWS_PER_PRODUCT}")
    print(f"Total review rows planned: {TOTAL_ROWS}")
    print(f"Consistency level: {CONSISTENCY}")

    successful_rows = 0
    failed_rows = 0
    latencies = []

    benchmark_start = time.time()

    for product_index in range(NUM_PRODUCTS):
        product_id = f"{PRODUCT_PREFIX}-{product_index:04d}"

        rating_counts = {1: 0, 2: 0, 3: 0, 4: 0, 5: 0}
        rating_sum = 0

        for review_index in range(REVIEWS_PER_PRODUCT):
            review_id = uuid4()
            reviewer_id = f"user_{random.randint(1, 100000)}"
            rating = random.randint(1, 5)
            review_time = datetime.utcnow() - timedelta(minutes=random.randint(0, 500000))
            summary = f"Synthetic review {review_index} for {product_id}"
            review_text = "Synthetic benchmark review text for aggressive Cassandra testing."

            rating_counts[rating] += 1
            rating_sum += rating

            start = time.time()

            try:
                session.execute(insert_by_product, (
                    product_id,
                    review_time,
                    review_id,
                    reviewer_id,
                    rating,
                    summary,
                    review_text
                ))

                session.execute(insert_by_product_rating, (
                    product_id,
                    rating,
                    review_time,
                    review_id,
                    reviewer_id,
                    summary,
                    review_text
                ))

                end = time.time()
                latencies.append((end - start) * 1000)
                successful_rows += 1

            except Exception as e:
                failed_rows += 1
                print(f"Failed insert for {product_id}: {e}")

        average_rating = rating_sum / REVIEWS_PER_PRODUCT

        session.execute(insert_summary, (
            product_id,
            REVIEWS_PER_PRODUCT,
            average_rating,
            rating_counts[1],
            rating_counts[2],
            rating_counts[3],
            rating_counts[4],
            rating_counts[5]
        ))

        print(f"Seeded product {product_id} with {REVIEWS_PER_PRODUCT} reviews")

    benchmark_end = time.time()
    total_time = benchmark_end - benchmark_start

    throughput = successful_rows / total_time if total_time > 0 else 0
    error_rate = (failed_rows / TOTAL_ROWS) * 100

    print("\nLarge benchmark dataset seeding completed.")
    print(f"Products created: {NUM_PRODUCTS}")
    print(f"Total rows planned: {TOTAL_ROWS}")
    print(f"Successful review rows: {successful_rows}")
    print(f"Failed review rows: {failed_rows}")
    print(f"Error rate: {error_rate:.2f}%")
    print(f"Total execution time: {total_time:.2f} seconds")
    print(f"Write throughput: {throughput:.2f} reviews/second")

    if latencies:
        print(f"Average insert latency: {statistics.mean(latencies):.2f} ms")
        print(f"Minimum insert latency: {min(latencies):.2f} ms")
        print(f"Maximum insert latency: {max(latencies):.2f} ms")
        print(f"P50 insert latency: {percentile(latencies, 50):.2f} ms")
        print(f"P95 insert latency: {percentile(latencies, 95):.2f} ms")
        print(f"P99 insert latency: {percentile(latencies, 99):.2f} ms")

    cluster.shutdown()


if __name__ == "__main__":
    main()
