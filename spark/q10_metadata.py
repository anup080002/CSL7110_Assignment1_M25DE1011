from pyspark.sql import SparkSession, functions as F

# ------------------------
# Spark session
# ------------------------
spark = (SparkSession.builder
         .master("local[*]")
         .appName("CSL7110_Q10_Metadata")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())

spark.sparkContext.setLogLevel("ERROR")

# ------------------------
# Dataset path (WSL local filesystem)
# ------------------------
DATA_DIR = "/home/anup/CSL7110/Assignment1/data/D184MB/D184MB"
pattern = f"file://{DATA_DIR}/*.txt"

# ------------------------
# 4.2 Load dataset into books_df (one row per file)
# Schema required: (file_name: string, text: string)
# ------------------------
rdd = spark.sparkContext.wholeTextFiles(pattern)  # (full_path, file_text)

books_df = (rdd.toDF(["path", "text"])
              .withColumn("file_name", F.regexp_extract("path", r"([^/]+)$", 1))
              .select("file_name", "text"))

print("\n=== books_df.printSchema() ===")
books_df.printSchema()

print("\n=== books_df.show(5) ===")
books_df.show(5, truncate=80)

# ------------------------
# Task 10.1: Metadata extraction using regex on the header region
# ------------------------
header = F.substring(F.col("text"), 1, 5000)  # avoid false matches in the book body

TITLE_RE = r"(?im)^Title:\s*(.+)\s*$"
REL_RE   = r"(?im)^Release Date:\s*(.+)\s*$"
LANG_RE  = r"(?im)^Language:\s*(.+)\s*$"
ENC_RE   = r"(?im)^Character set encoding:\s*(.+)\s*$"

meta_df = (books_df
    .withColumn("title_raw",        F.regexp_extract(header, TITLE_RE, 1))
    .withColumn("release_date_raw", F.regexp_extract(header, REL_RE, 1))
    .withColumn("language_raw",     F.regexp_extract(header, LANG_RE, 1))
    .withColumn("encoding_raw",     F.regexp_extract(header, ENC_RE, 1))
)

def empty_to_null(colname):
    return F.when(F.length(F.trim(F.col(colname))) == 0, F.lit(None)).otherwise(F.trim(F.col(colname)))

meta_df = (meta_df
    .withColumn("title",        empty_to_null("title_raw"))
    .withColumn("release_date", empty_to_null("release_date_raw"))
    .withColumn("language",     empty_to_null("language_raw"))
    .withColumn("encoding",     empty_to_null("encoding_raw"))
    .drop("title_raw", "release_date_raw", "language_raw", "encoding_raw")
)

meta_df = meta_df.withColumn("release_year",
                             F.regexp_extract(F.col("release_date"), r"(\d{4})", 1).cast("int"))

print("\n=== Extracted metadata sample (10 rows) ===")
meta_df.select("file_name", "title", "release_date", "release_year", "language", "encoding") \
       .show(10, truncate=70)

# ------------------------
# Task 10.2: Analysis
# ------------------------
print("\n=== Books released each year (top 30 years shown) ===")
(meta_df
    .where(F.col("release_year").isNotNull())
    .groupBy("release_year").count()
    .orderBy("release_year")
).show(30, truncate=False)

print("\n=== Language counts (top 10) ===")
lang_counts = (meta_df
    .where(F.col("language").isNotNull())
    .groupBy("language").count()
    .orderBy(F.desc("count"))
)
lang_counts.show(10, truncate=False)

print("\n=== Most common language (top 1) ===")
lang_counts.show(1, truncate=False)

print("\n=== Average title length (characters) ===")
meta_df.select(F.avg(F.length("title")).alias("avg_title_length_chars")).show(truncate=False)

spark.stop()
