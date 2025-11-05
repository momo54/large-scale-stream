from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split, lower, col, window, current_timestamp
import argparse


def create_spark_session(app_name="StructuredWordCount", master="local[*]"):
    return SparkSession.builder.appName(app_name).master(master).getOrCreate()


def main(host, port, checkpoint_dir, output_mode="complete", window_duration=None, slide_duration=None):
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # Read text stream from TCP socket
    lines = (
        spark.readStream
        .format("socket")
        .option("host", host)
        .option("port", port)
        .load()
    )

    # Split into words, normalize to lower case and filter empties
    words = (
        lines.select(
            explode(split(lower(col("value")), "\\s+")).alias("word")
        ).where(col("word") != "")
    )

    if window_duration:
        # Count over sliding windows
        counts = (
            words.withColumn("timestamp", current_timestamp())
            .groupBy(window(col("timestamp"), window_duration, slide_duration), col("word"))
            .count()
            .orderBy(col("window"))
        )
    else:
        counts = (
            words.groupBy(col("word")).count().orderBy(col("count").desc())
        )

    query = (
        counts.writeStream
        .outputMode(output_mode)
        .format("console")
        .option("truncate", False)
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="PySpark Structured Streaming WordCount from TCP socket")
    parser.add_argument("--host", type=str, default="localhost", help="Host for socket source")
    parser.add_argument("--port", type=int, default=9999, help="Port for socket source")
    parser.add_argument("--checkpoint", type=str, default="/tmp/checkpoint_wordcount", help="Checkpoint directory")
    parser.add_argument("--output-mode", type=str, choices=["complete", "append", "update"], default="complete")
    parser.add_argument("--window", type=str, default=None, help="Window duration, e.g. 10 seconds or 1 minute")
    parser.add_argument("--slide", type=str, default=None, help="Slide duration for window, e.g. 5 seconds")

    args = parser.parse_args()
    # If user set window but not slide, use the same value for slide
    slide = args.slide if args.slide else args.window

    main(args.host, args.port, args.checkpoint, args.output_mode, args.window, slide)
