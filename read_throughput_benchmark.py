from cassandra.cluster import Cluster
import time

CASSANDRA_HOSTS = ["192.168.56.101", "192.168.56.102"]
KEYSPACE = "product_reviews"
PRODUCT_ID = "B007WTAJTO"
TOTAL_QUERIES = 300

QUERY = """
    SELECT product_id, review_time, rating, reviewer_id, summary
    FROM reviews_by_product
    WHERE product_id = %s
    LIMIT 10
"""

def main():
    print("Connecting to Cassandra cluster...")
    cluster = Cluster(CASSANDRA_HOSTS)
    session = cluster.connect(KEYSPACE)

    print(f"Running {TOTAL_QUERIES} read queries...")

    successful_queries = 0
    start_time = time.time()

    for _ in range(TOTAL_QUERIES):
        rows = list(session.execute(QUERY, (PRODUCT_ID,)))
        if rows:
            successful_queries += 1

    end_time = time.time()
    duration = end_time - start_time
    throughput = successful_queries / duration

    print("Read throughput benchmark completed.")
    print(f"Total queries: {TOTAL_QUERIES}")
    print(f"Successful queries: {successful_queries}")
    print(f"Total execution time: {duration:.2f} seconds")
    print(f"Read throughput: {throughput:.2f} queries/second")

    cluster.shutdown()

if __name__ == "__main__":
    main()
