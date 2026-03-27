import json
import pandas as pd
from pyspark.sql import SparkSession
from transformers import pipeline

# --- Spark session ------------------------------------------------------------
spark = (
    SparkSession.builder
        .appName("TwitterSentimentStreaming")
        .master("local[*]")
        # Kafka connector for Spark 3.5.x + Scala 2.12
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1")
        # Make Spark use your venv's Python for both driver and workers
        .config("spark.pyspark.python", r"C:\Users\HP\Downloads\twitter-sentiment-kafka-spark-bert\.venv311\Scripts\python.exe")
        .config("spark.pyspark.driver.python", r"C:\Users\HP\Downloads\twitter-sentiment-kafka-spark-bert\.venv311\Scripts\python.exe")
        # Bind to localhost (avoids issues with VPN/Docker/NAT adapters)
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        # Give a bit more time for Python workers to connect
        .config("spark.network.timeout", "120s")
        .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# --- HF pipeline --------------------------------------------------------------
classifier = pipeline(
    "sentiment-analysis",
    model="distilbert-base-uncased-finetuned-sst-2-english"
)

# --- foreachBatch fn ----------------------------------------------------------
def analyze_batch(df, epoch_id):
    # materialize this micro-batch to the driver as a tiny pandas DF
    # (safe: if it's empty, we just return)
    pdf = df.selectExpr("CAST(value AS STRING) as value").toPandas()
    if pdf.empty:
        return

    results = []
    for v in pdf["value"]:
        try:
            obj = json.loads(v)
            text = obj.get("text", "")
            # Trim very long texts for the model
            res = classifier(text[:512])[0]
            results.append({
                "id": obj.get("id"),
                "text": text,
                "label": res["label"],
                "score": float(res["score"]),
            })
        except Exception:
            # Non-JSON or processing error — don’t crash the stream
            results.append({
                "id": None, "text": v, "label": "ERROR", "score": 0.0
            })

    out = pd.DataFrame(results)
    # Print nicely to console; replace with a sink (DB/CSV) if you like
    print("\n=== Micro-batch", epoch_id, "===")
    if not out.empty:
        print(out.to_string(index=False), flush=True)

# --- Kafka source -------------------------------------------------------------
df = (
    spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", "twitter-stream")        # your topic
        .option("startingOffsets", "latest")          # start from new data
        .option("failOnDataLoss", "false")            # be resilient to leader changes
        .load()
)

# --- Start the stream ---------------------------------------------------------
query = (
    df.writeStream
      .foreachBatch(analyze_batch)
      .outputMode("append")
      .option("checkpointLocation", "file:///C:/tmp/spark-checkpoints")
      .start()
)

print("Spark streaming started. Press Ctrl+C to stop.")
query.awaitTermination()







