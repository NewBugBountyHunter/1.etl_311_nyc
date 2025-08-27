from pathlib import Path 
from datetime import datetime
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType,
    IntegerType, DoubleType
)

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"

# Define se usa dummy dataset
# Para usar: set USE_DUMMY=1 (Windows) ou export USE_DUMMY=1 (Linux/Mac)
use_dummy = os.getenv("USE_DUMMY", "0") == "1"
if use_dummy:
    RAW = DATA / "dummy_311.csv"   # CSV pequeno com apenas 1 ou 2 linhas
else:
    RAW = DATA / "raw" / "311"

BRONZE = DATA / "bronze" / "311"
SILVER = DATA / "silver" / "311"
GOLD = DATA / "gold" / "311"
LOGS = ROOT / "logs"
LOGS.mkdir(parents=True, exist_ok=True)


def log(msg: str):
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    with open(LOGS / "etl_311.log", "a", encoding="utf_8") as f:
        f.write(f"[{ts}] {msg}\n")
    print(msg)


def build_spark():
    spark = (
        SparkSession.builder
        .appName("NYC311_ETL")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .getOrCreate()
    )
    return spark


schema = StructType([
    StructField("Unique Key", StringType(), True),
    StructField("Created Date", StringType(), True),
    StructField("Closed Date", StringType(), True),
    StructField("Agency", StringType(), True),
    StructField("Complaint Type", StringType(), True),
    StructField("Descriptor", StringType(), True),
    StructField("City", StringType(), True),
    StructField("Borough", StringType(), True),
    StructField("Incident Zip", StringType(), True),
    StructField("Latitude", DoubleType(), True),
    StructField("Longitude", DoubleType(), True),
    StructField("Status", StringType(), True),
])


def to_snake(name: str) -> str:
    return (
        name.strip()
        .lower()
        .replace("/", "_")
        .replace("-", "_")
        .replace(" ", "_")
    )


def bronze_ingest(spark: SparkSession):
    log(f"BRONZE: leitura de CSV's ({'DUMMY' if use_dummy else 'REAL'})")
    df = (
        spark.read
        .option("header", True)
        .option("multiline", True)
        .option("escape", '"')
        .schema(schema)
        .csv(str(RAW))
    )

    for col in df.columns:
        df = df.withColumnRenamed(col, to_snake(col))

    log("BRONZE: convertendo datas...")
    df = (
        df
        .withColumn("created_ts", F.to_timestamp("created_date"))
        .withColumn("closed_ts", F.to_timestamp("closed_date"))
    )

    log("BRONZE: escrevendo Parquet...")
    df.write.mode("overwrite").parquet(str(BRONZE))

    log("BRONZE: OK")
    return df


def silver_transform(df):
    log("SILVER: limpando e enriquecendo...")
    df = (
        df
        .filter(F.col("created_ts").isNotNull())
        .withColumn("complaint_type", F.upper(F.trim("complaint_type")))
        .withColumn("borough", F.upper(F.trim("borough")))
        .withColumn(
            "resolution_hours",
            F.round((F.col("closed_ts").cast("long") - F.col("created_ts").cast("long")) / 3600.0, 2)
        )
        .withColumn("year", F.year("created_ts"))
        .withColumn("month", F.month("created_ts"))
        .fillna({"borough": "UNKNOWN", "status": "UNKNOWN"})
        .dropDuplicates(["unique_key"])
        .cache()
    )

    log("SILVER: escrevendo particionado (year,month)...")
    (
        df
        .write
        .mode("overwrite")
        .partitionBy("year", "month")
        .parquet(str(SILVER))
    )

    log("SILVER: OK")
    return df


def gold_aggregate(spark: SparkSession):
    log("GOLD: lendo silver...")
    df = spark.read.parquet(str(SILVER))

    log("GOLD: agregando KPIs por borough...")
    kpi_borough = (
        df.groupBy("year", "month", "borough")
        .agg(
            F.count("*").alias("requests"),
            F.round(F.avg("resolution_hours"), 2).alias("avg_resolution_hours")
        )
    )

    log("GOLD: calculando Top 5 complaint types por mês...")
    counts = df.groupBy("year", "month", "complaint_type").count()
    w = Window.partitionBy("year", "month").orderBy(F.col("count").desc())
    top5 = (
        counts
        .withColumn("rank", F.row_number().over(w))
        .filter(F.col("rank") <= 5)
    )

    log("GOLD: escrevendo Parquet...")
    kpi_borough.write.mode("overwrite").parquet(str(GOLD / "kpi_borough"))
    top5.write.mode("overwrite").parquet(str(GOLD / "top5_complaints"))

    kpi_borough.createOrReplaceTempView("kpi_borough")
    top5.createOrReplaceTempView("top5_complaints")

    log("GOLD: OK")
    return kpi_borough, top5


def sanity_checks(spark: SparkSession):
    log("SQL: TOP 10 meses/bairros por volume")
    spark.sql("""
        SELECT year, month, borough, requests, avg_resolution_hours
        FROM kpi_borough
        ORDER BY requests DESC
        LIMIT 10
    """).show(truncate=False)

    log("SQL: top complaint types por mês (amostra)")
    spark.sql("""
        SELECT year, month, rank, complaint_type, count  
        FROM top5_complaints
        ORDER BY year DESC, month DESC, rank ASC
        LIMIT 15
    """).show(truncate=False)


if __name__ == "__main__":
    log("=== ETL NYC 311 INÍCIO ===")
    spark = build_spark()

    try:
        bronze_df = bronze_ingest(spark)
        silver_df = silver_transform(bronze_df)
        gold_aggregate(spark)
        sanity_checks(spark)
        log("=== ETL NYC 311 FIM (SUCESSO) ===")
    except Exception as e:
        log(f"ERRO: {e}")
        raise
    finally:
        spark.stop()
