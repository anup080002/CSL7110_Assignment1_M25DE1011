import argparse
from pyspark.sql import SparkSession, functions as F


def empty_to_null(col):
    """Convert empty string to NULL (regexp_extract returns '' on no match)."""
    return F.when(F.length(F.trim(col)) == 0, F.lit(None)).otherwise(F.trim(col))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", required=True, help="Folder containing *.txt (e.g., /.../D184MB/D184MB)")
    parser.add_argument("--window", type=int, default=5, help="X-year window (default 5)")
    args = parser.parse_args()

    X = args.window

    spark = (SparkSession.builder
             .master("local[*]")
             .appName("CSL7110_Q12_AuthorInfluence")
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())

    spark.sparkContext.setLogLevel("ERROR")

    # 1) Load dataset into books_df(file_name, text)
    pattern = f"file://{args.data}/*.txt"
    rdd = spark.sparkContext.wholeTextFiles(pattern)

    books_df = (rdd.toDF(["path", "text"])
                  .withColumn("file_name", F.regexp_extract("path", r"([^/]+)$", 1))
                  .select("file_name", "text"))

    # 2) Extract Author and Release Date from HEADER region only
    header = F.substring(F.col("text"), 1, 5000)

    AUTHOR_RE = r"(?im)^Author:\s*(.+)\s*$"
    REL_RE    = r"(?im)^Release Date:\s*(.+)\s*$"

    meta = (books_df
        .withColumn("author_raw", F.regexp_extract(header, AUTHOR_RE, 1))
        .withColumn("release_date_raw", F.regexp_extract(header, REL_RE, 1))
        .withColumn("author", empty_to_null(F.col("author_raw")))
        .withColumn("release_date", empty_to_null(F.col("release_date_raw")))
        .drop("author_raw", "release_date_raw")
    )

    meta = meta.withColumn("year", F.regexp_extract(F.col("release_date"), r"(\d{4})", 1).cast("int"))

    meta_valid = (meta
        .where(F.col("author").isNotNull() & F.col("year").isNotNull())
        .select("file_name", "author", "year"))

    print("\n=== Metadata sample (author, year) ===")
    meta_valid.show(10, truncate=False)

    # Reduce duplicates (important for scalability)
    author_year = meta_valid.select("author", "year").distinct()

    # 3) Build edges using self-join
    a = author_year.select(F.col("author").alias("author1"),
                           F.col("year").alias("year1"))
    b = author_year.select(F.col("author").alias("author2"),
                           F.col("year").alias("year2"))

    edges = (a.join(b,
                    (F.col("year2") >= F.col("year1")) &
                    (F.col("year2") <= (F.col("year1") + F.lit(X))) &
                    (F.col("author1") != F.col("author2")),
                    how="inner")
               .select("author1", "author2")
               .distinct())

    print(f"\n=== Edge sample (author1 -> author2), window X={X} years ===")
    edges.show(10, truncate=False)

    # 4) Out-degree / In-degree
    out_degree = (edges.groupBy("author1")
                      .count()
                      .withColumnRenamed("count", "out_degree")
                      .orderBy(F.desc("out_degree"), F.asc("author1")))

    in_degree = (edges.groupBy("author2")
                     .count()
                     .withColumnRenamed("count", "in_degree")
                     .orderBy(F.desc("in_degree"), F.asc("author2")))

    print(f"\n=== Top-5 OUT-degree (influencing many), X={X} ===")
    out_degree.show(5, truncate=False)

    print(f"\n=== Top-5 IN-degree (influenced by many), X={X} ===")
    in_degree.show(5, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
