from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import argparse


def create_spark_session(app_name="WikiEditorsCount", master="local[*]"):
    return SparkSession.builder.appName(app_name).master(master).getOrCreate()


def main(host, port, checkpoint_dir, output_mode="complete"):
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    lines = (
        spark.readStream
        .format("socket")
        .option("host", host)
        .option("port", port)
        .load()
    )

    # Each line is a username; count edits per user
    users = lines.select(col("value").alias("user"))
    counts = users.groupBy(col("user")).count().orderBy(col("count").desc())

    query = (
        counts.writeStream
        .outputMode(output_mode)
        .format("console")
        .option("truncate", False)
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Count Wikipedia editors from TCP forwarder")
    parser.add_argument("--host", type=str, default="localhost")
    parser.add_argument("--port", type=int, default=9999)
    parser.add_argument("--checkpoint", type=str, default="/tmp/checkpoint_wiki", help="Checkpoint dir")
    parser.add_argument("--output-mode", type=str, choices=["complete", "append", "update"], default="complete")
    args = parser.parse_args()
    main(args.host, args.port, args.checkpoint, args.output_mode)
