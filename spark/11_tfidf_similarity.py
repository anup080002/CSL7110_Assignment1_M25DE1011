import os
# Python 3.12 fix for pyspark.ml (distutils shim)
os.environ.setdefault("SETUPTOOLS_USE_DISTUTILS", "local")
import setuptools  # noqa: F401

import argparse
import math

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType

from pyspark.ml import Pipeline
from pyspark.ml.feature import RegexTokenizer, StopWordsRemover, HashingTF, IDF


def sparse_dict_and_norm(vec):
    """
    Return (index->value dict, L2 norm) for a vector.
    HashingTF/IDF typically produce SparseVector, but we also support DenseVector.
    """
    if hasattr(vec, "indices") and hasattr(vec, "values"):  # SparseVector
        d = dict(zip(vec.indices, vec.values))
        norm = math.sqrt(sum(float(v) * float(v) for v in vec.values))
        return d, norm

    # Dense fallback
    arr = vec.toArray()
    d = {i: float(v) for i, v in enumerate(arr) if v != 0.0}
    norm = math.sqrt(sum(float(v) * float(v) for v in arr))
    return d, norm


def cosine_sparse(v, target_map, target_norm):
    """
    Cosine similarity between v and broadcast target vector represented as:
      target_map: dict(index->value)
      target_norm: float
    """
    if target_norm == 0.0:
        return 0.0

    # SparseVector fast path
    if hasattr(v, "indices") and hasattr(v, "values"):
        dot = 0.0
        norm2 = 0.0
        for idx, val in zip(v.indices, v.values):
            fv = float(val)
            norm2 += fv * fv
            tv = target_map.get(idx)
            if tv is not None:
                dot += fv * float(tv)
        norm_v = math.sqrt(norm2)
        if norm_v == 0.0:
            return 0.0
        return dot / (norm_v * target_norm)

    # Dense fallback
    arr = v.toArray()
    dot = 0.0
    norm2 = 0.0
    for i, fv in enumerate(arr):
        fv = float(fv)
        norm2 += fv * fv
        tv = target_map.get(i)
        if tv is not None:
            dot += fv * float(tv)
    norm_v = math.sqrt(norm2)
    if norm_v == 0.0:
        return 0.0
    return dot / (norm_v * target_norm)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", required=True, help="Folder containing *.txt (e.g., /.../D184MB/D184MB)")
    parser.add_argument("--target", default="10.txt", help="Target file_name (e.g., 10.txt)")
    parser.add_argument("--topk", type=int, default=5, help="Top-K similar docs")
    parser.add_argument("--numFeatures", type=int, default=262144, help="HashingTF feature size")
    args = parser.parse_args()

    spark = (SparkSession.builder
             .master("local[*]")
             .appName("CSL7110_Q11_TFIDF")
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    # 1) Load dataset into books_df(file_name, text)
    pattern = f"file://{args.data}/*.txt"
    rdd = spark.sparkContext.wholeTextFiles(pattern)
    books_df = (rdd.toDF(["path", "text"])
                  .withColumn("file_name", F.regexp_extract("path", r"([^/]+)$", 1))
                  .select("file_name", "text"))

    # 2) Remove Gutenberg header/footer to reduce noise
    body_after_start = F.regexp_extract(F.col("text"), r"(?s)\*\*\*\s*START OF.*?\*\*\*(.*)", 1)
    clean_text = F.when(F.length(body_after_start) > 0, body_after_start).otherwise(F.col("text"))
    clean_text = F.regexp_replace(clean_text, r"(?s)\*\*\*\s*END OF.*$", "")
    books_df = books_df.withColumn("clean_text", clean_text)

    # 3) TF-IDF Pipeline
    tokenizer = RegexTokenizer(inputCol="clean_text", outputCol="tokens", pattern="\\W+", toLowercase=True)

    remover = StopWordsRemover(inputCol="tokens", outputCol="filtered_tokens")
    default_sw = StopWordsRemover.loadDefaultStopWords("english")
    extra_sw = ["project", "gutenberg", "ebook", "www", "http", "https"]
    remover.setStopWords(default_sw + extra_sw)

    hashingTF = HashingTF(inputCol="filtered_tokens", outputCol="tf", numFeatures=args.numFeatures)
    idf = IDF(inputCol="tf", outputCol="tfidf")

    model = Pipeline(stages=[tokenizer, remover, hashingTF, idf]).fit(books_df)
    tfidf_df = model.transform(books_df).select("file_name", "tfidf").cache()

    # 4) Get target vector
    target_rows = tfidf_df.where(F.col("file_name") == args.target).limit(1).collect()
    if not target_rows:
        raise RuntimeError(f"Target file '{args.target}' not found in {args.data}")
    target_vec = target_rows[0]["tfidf"]

    target_map, target_norm = sparse_dict_and_norm(target_vec)
    b_target_map = spark.sparkContext.broadcast(target_map)
    b_target_norm = spark.sparkContext.broadcast(target_norm)

    # 5) Cosine similarity UDF
    def cosine_udf_func(v):
        return float(cosine_sparse(v, b_target_map.value, b_target_norm.value))

    cosine_udf = F.udf(cosine_udf_func, DoubleType())

    sim_df = (tfidf_df
              .withColumn("cosine_similarity", cosine_udf(F.col("tfidf")))
              .where(F.col("file_name") != args.target)
              .orderBy(F.desc("cosine_similarity"))
              .select("file_name", "cosine_similarity"))

    print(f"\n=== Top-{args.topk} similar books to {args.target} (TF-IDF + cosine) ===")
    sim_df.show(args.topk, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
