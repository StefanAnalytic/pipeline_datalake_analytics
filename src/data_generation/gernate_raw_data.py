import logging
from typing import Optional
from pyspark.sql import SparkSession, DataFrame
import pyspark.sql.functions as F
from pyspark.sql.types import IntegerType, DoubleType, TimestampType

# Logging Setup für Production Readiness
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def create_spark_session(app_name: str = "DataGenerator") -> SparkSession:
    """Initialisiert eine lokale Spark Session."""
    return SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.shuffle.partitions", "4") \
        .getOrCreate()

def generate_transactions(spark: SparkSession, num_records: int) -> DataFrame:
    """
    Generiert synthetische Transaktionsdaten inkl. gewollter Datenqualitätsprobleme.
    
    Interview-Tipp: Erwähne im Gespräch, dass wir `spark.range()` nutzen. 
    Das ist eine extrem effiziente Methode, um verteilte Datenmengen in Spark 
    zu generieren, ohne Driver-Memory-Bottlenecks zu erzeugen.
    """
    logger.info(f"Generiere {num_records} Transaktions-Datensätze...")
    
    # Basis-DataFrame generieren
    df = spark.range(0, num_records)
    
    df_transactions = df.withColumn("transaction_id", F.expr("uuid()")) \
        .withColumn("customer_id", (F.rand() * 10000).cast(IntegerType()) + 1) \
        .withColumn("product_id", (F.rand() * 500).cast(IntegerType()) + 1) \
        .withColumn("quantity", (F.randn() * 2 + 5).cast(IntegerType())) \
        .withColumn("price", F.round(F.rand() * 100 + 5, 2)) \
        .withColumn("transaction_timestamp", F.current_timestamp() - F.expr("INTERVAL 1 DAYS * (rand() * 30)"))
    
    # ==========================================
    # EDGE CASES INJIZIEREN (Für das Interview)
    # ==========================================
    
    # 1. Null-Werte injizieren (z.B. fehlende Customer IDs bei Gastbestellungen)
    df_transactions = df_transactions.withColumn(
        "customer_id", 
        F.when(F.rand() < 0.05, F.lit(None)).otherwise(F.col("customer_id"))
    )
    
    # 2. Negative Quantities simulieren (z.B. Retouren oder Systemfehler)
    df_transactions = df_transactions.withColumn(
        "quantity",
        F.when(F.rand() < 0.02, F.col("quantity") * -1).otherwise(F.col("quantity"))
    )
    
    # 3. Duplikate erzeugen (z.B. durch Retries in Quellsystemen)
    # Interview-Tipp: Duplikate sind der Klassiker in realen Streams (at-least-once delivery).
    duplicates = df_transactions.sample(fraction=0.01)
    df_final = df_transactions.unionByName(duplicates)
    
    return df_final

def save_to_bronze(df: DataFrame, output_path: str) -> None:
    """
    Speichert die Rohdaten im Bronze-Layer (simulierter S3 Bucket).
    
    Interview-Tipp: Im Bronze-Layer speichern wir idealerweise im JSON- oder raw CSV-Format 
    als "Append-Only" oder hier der Einfachheit halber als unsortiertes Parquet. 
    Die eigentliche Strukturierung passiert erst beim Schritt nach Silver.
    """
    logger.info(f"Speichere Daten nach: {output_path}")
    # Wir nutzen coalesce(1) nur für dieses Portfolio, damit wir nicht hunderte winzige 
    # Dateien lokal generieren. In Produktion würden wir das weglassen oder gezielt partitionieren.
    df.coalesce(1).write.mode("overwrite").parquet(output_path)
    logger.info("Speichern erfolgreich.")

if __name__ == "__main__":
    # Pfade definieren (relativ zum Projekt Root)
    BRONZE_PATH = "data/bronze/transactions"
    NUM_RECORDS = 500_000  # Groß genug für realistische DWH-Aufgaben, klein genug für lokale Laptops
    
    spark_session = create_spark_session()
    
    try:
        transactions_df = generate_transactions(spark_session, NUM_RECORDS)
        save_to_bronze(transactions_df, BRONZE_PATH)
        
        # Kurzer Sanity Check
        logger.info(f"Generierte Reihen inkl. Duplikate: {transactions_df.count()}")
        transactions_df.show(5)
        
    except Exception as e:
        logger.error(f"Fehler bei der Datengenerierung: {e}")
        raise
    finally:
        spark_session.stop()