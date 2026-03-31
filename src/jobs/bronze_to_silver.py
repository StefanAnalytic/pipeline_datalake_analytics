import logging
import sys
from pyspark.sql import SparkSession, DataFrame
import pyspark.sql.functions as F

# Logging Setup
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    stream=sys.stdout
)
logger = logging.getLogger(__name__)

def create_spark_session(app_name: str = "BronzeToSilverETL") -> SparkSession:
    """Initialisiert die Spark Session für den ETL Job."""
    return SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.shuffle.partitions", "8") \
        .getOrCreate()

def clean_and_transform(df_bronze: DataFrame) -> DataFrame:
    """
    Führt die Kern-Transformationen von Bronze zu Silver durch.
    
    Interview-Tipp: Erwähne, dass ETL-Jobs idealerweise idempotent sein sollten. 
    Egal wie oft dieser Job läuft, das Ergebnis im Silver-Layer muss konsistent bleiben.
    """
    logger.info("Starte Datentransformation (Bronze -> Silver)...")
    
    # 1. Deduplizierung
    # Interview-Tipp: Erkläre im Gespräch, dass dropDuplicates() eine teure Wide-Transformation 
    # (Shuffle) ist. Wir machen das hier früh, um die Datenmenge für spätere Schritte zu reduzieren.
    df_dedup = df_bronze.dropDuplicates(["transaction_id"])
    
    # 2. Null-Handling (Die 5% Gastbestellungen aus Phase 1)
    # Statt NULLs zu droppen, weisen wir eine Surrogate Key ID (-1) für "Gast" zu. 
    # Das verhindert später "Leaky Joins" (Inner Joins, die unbemerkt Daten verschlucken).
    df_filled = df_dedup.fillna({"customer_id": -1})
    
    # 3. Business Logik & Feature Engineering
    # Wir leiten ein Flag für Retouren ab (Menge < 0) und extrahieren das Datum für die Partitionierung.
    df_silver = df_filled.withColumn(
        "is_return", F.when(F.col("quantity") < 0, True).otherwise(False)
    ).withColumn(
        "transaction_date", F.to_date("transaction_timestamp")
    ).withColumn(
        "ingested_at", F.current_timestamp() # Audit-Spalte für Data Governance
    )
    
    # 4. Spalten bereinigen/ordnen (Drop der internen Generator-ID)
    if "id" in df_silver.columns:
        df_silver = df_silver.drop("id")
        
    return df_silver

def save_to_silver(df: DataFrame, output_path: str) -> None:
    """
    Speichert den bereinigten DataFrame im Silver-Layer.
    
    Interview-Tipp: Hier glänzt du! Erwähne, dass wir nach 'transaction_date' partitionieren.
    Das verhindert den 'Full Table Scan' bei späteren Analysen, wenn Data Scientists 
    nur die Daten des letzten Monats laden wollen (Partition Pruning). 
    Wir nutzen NICHT den Timestamp, um das 'Small File Problem' zu vermeiden.
    """
    logger.info(f"Schreibe Silver-Daten partitioniert nach: {output_path}")
    
    # Wir nutzen mode("overwrite") in Kombination mit partitionBy für einen idempotenten Load.
    # In einem echten Delta Lake Setup würden wir hier ein MERGE INTO (Upsert) machen.
    df.write \
        .mode("overwrite") \
        .partitionBy("transaction_date") \
        .parquet(output_path)
        
    logger.info("Schreibvorgang erfolgreich beendet.")

if __name__ == "__main__":
    # Pfade
    BRONZE_PATH = "data/bronze/transactions"
    SILVER_PATH = "data/silver/transactions"
    
    spark = create_spark_session()
    
    try:
        # 1. Extract
        logger.info(f"Lese Rohdaten von: {BRONZE_PATH}")
        df_raw = spark.read.parquet(BRONZE_PATH)
        raw_count = df_raw.count()
        
        # 2. Transform
        df_silver = clean_and_transform(df_raw)
        
        # 3. Load
        save_to_silver(df_silver, SILVER_PATH)
        
        # Validierung für den Log-Output
        silver_count = spark.read.parquet(SILVER_PATH).count()
        logger.info(f"Transformation abgeschlossen. Rohdaten: {raw_count} | Bereinigt: {silver_count}")
        logger.info(f"Entfernte Duplikate: {raw_count - silver_count}")
        
    except Exception as e:
        logger.error(f"ETL-Pipeline fehlgeschlagen: {e}")
        sys.exit(1)
    finally:
        spark.stop()