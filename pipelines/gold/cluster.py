"""Fit a small, reproducible K-Means model over Gold customer features."""

import os

import duckdb
from sklearn.cluster import KMeans
from sklearn.preprocessing import StandardScaler


FEATURES = ("recency_days", "frequency", "monetary", "average_order_value", "product_diversity")


def main():
    database = os.environ.get("GOLD_DB_PATH", "/data/gold.duckdb")
    connection = duckdb.connect(database)
    try:
        rows = connection.sql(
            """
            select customer_id, recency_days, frequency, monetary,
                   average_order_value, product_diversity
            from main.customer_features
            """
        ).fetchall()
        if not rows:
            return
        n_clusters = min(4, max(2, len(rows)))
        values = [
            [0 if value is None else float(value) for value in row[1:]]
            for row in rows
        ]
        scaled = StandardScaler().fit_transform(values)
        labels = KMeans(n_clusters=n_clusters, random_state=42, n_init=10).fit_predict(scaled)
        connection.execute(
            """
            create table if not exists main.customer_segment_history (
                customer_id varchar,
                segmentation_date date,
                model_version varchar,
                cluster_id integer,
                recency_days integer,
                frequency integer,
                monetary decimal(16, 2),
                average_order_value decimal(16, 2),
                product_diversity integer
            )
            """
        )
        observation_date = max(row[0] for row in connection.sql(
            "select observation_date from main.customer_features"
        ).fetchall() if row[0] is not None)
        connection.execute(
            "delete from main.customer_segment_history where segmentation_date = ? and model_version = ?",
            [observation_date, "kmeans-v1"],
        )
        connection.executemany(
            """
            insert into main.customer_segment_history values (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (row[0], observation_date, "kmeans-v1", int(label), *row[1:])
                for row, label in zip(rows, labels)
            ],
        )
    finally:
        connection.close()


if __name__ == "__main__":
    main()
