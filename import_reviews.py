from cassandra.cluster import Cluster
from cassandra.query import PreparedStatement
from decimal import Decimal
from uuid import uuid4
from datetime import datetime
import pandas as pd
import time

CSV_PATH = "/home/vagrant/.cache/kagglehub/datasets/mehmetisik/amazon-review/versions/1/amazon_review.csv"
CASSANDRA_HOSTS = ["192.168.56.101", "192.168.56.102"]
KEYSPACE = "product_reviews"

# Small enough for laptop demo. You can increase later for benchmarks.
LIMIT_ROWS = 15000


def to_timestamp(unix_value):
    try:
        return datetime.utcfromtimestamp(int(unix_value))
    except Exception:
        return datetime.utcnow()


def safe_text(value):
    if pd.isna(value):
        return ""
    return str(value)


def safe_rating(value):
    try:
        return int(float(value))
    except Exception:
        return 0


def main():
    print("Loading CSV dataset...")
    df = pd.read_csv(CSV_PATH)
    df = df.head(LIMIT_ROWS)

    print(f"Rows selected for import: {len(df)}")

    print("Connecting to Cassandra cluster...")
    cluster = Cluster(CASSANDRA_HOSTS)
    session = cluster.connect(KEYSPACE)

    insert_by_product = session.prepare("""
        INSERT INTO reviews_by_product
        (product_id, review_time, review_id, reviewer_id, rating, summary, review_text)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """)

    insert_by_product_rating = session.prepare("""
        INSERT INTO reviews_by_product_rating
        (product_id, rating, review_time, review_id, reviewer_id, summary, review_text)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """)

    summary_cache = {}

    start_time = time.time()
    inserted = 0

    for _, row in df.iterrows():
        product_id = safe_text(row["asin"])
        reviewer_id = safe_text(row["reviewerID"])
        rating = safe_rating(row["overall"])
        summary = safe_text(row["summary"])
        review_text = safe_text(row["reviewText"])
        review_time = to_timestamp(row["unixReviewTime"])
        review_id = uuid4()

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

        if product_id not in summary_cache:
            summary_cache[product_id] = {
                "count": 0,
                "sum": 0,
                "stars": {1: 0, 2: 0, 3: 0, 4: 0, 5: 0}
            }

        summary_cache[product_id]["count"] += 1
        summary_cache[product_id]["sum"] += rating

        if rating in summary_cache[product_id]["stars"]:
            summary_cache[product_id]["stars"][rating] += 1

        inserted += 1

    print("Writing product summary records...")

    for product_id, stats in summary_cache.items():
        avg_rating = Decimal(stats["sum"]) / Decimal(stats["count"])

        session.execute("""
            INSERT INTO product_rating_summary
            (product_id, total_reviews, average_rating,
             rating_1_count, rating_2_count, rating_3_count,
             rating_4_count, rating_5_count)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            product_id,
            stats["count"],
            avg_rating,
            stats["stars"][1],
            stats["stars"][2],
            stats["stars"][3],
            stats["stars"][4],
            stats["stars"][5]
        ))

    end_time = time.time()
    duration = end_time - start_time

    print("Import completed successfully.")
    print(f"Inserted review rows: {inserted}")
    print(f"Created product summaries: {len(summary_cache)}")
    print(f"Import execution time: {duration:.2f} seconds")
    print(f"Approximate throughput: {inserted / duration:.2f} reviews/second")

    cluster.shutdown()


if __name__ == "__main__":
    main()
