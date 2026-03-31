import logging
import sys
from pyspark.sql import SparkSession

# Logging Setup
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    stream=sys.stdout
)
logger = logging.getLogger(__name__)

def create_spark_session(app_name: str = "SilverToGoldDWH") -> SparkSession:
    """Initialisiert die Spark Session für den DWH Job."""
    return SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.shuffle.partitions", "8") \
        .getOrCreate()

def build_star_schema(spark: SparkSession, silver_path: str, gold_path: str) -> None:
    """
    Liest Silver-Daten und transformiert sie in ein Gold Star Schema.
    Nutzt Spark SQL für komplexe, dbt-ähnliche Transformationen.
    """
    logger.info("Lade Silver-Daten in temporäre SQL-View...")
    df_silver = spark.read.parquet(silver_path)
    df_silver.createOrReplaceTempView("silver_transactions")

    # ==========================================
    # 1. DIMENSION TABLE: dim_customers
    # ==========================================
    # Interview-Tipp: Hier zeigen wir Aggregationen und bedingte Logik (CASE WHEN),
    # um wertvolle Business-Features für z.B. Churn-Prediction (Data Science) zu bauen.
    logger.info("Erstelle dim_customers...")
    dim_customers_sql = """
        SELECT
            customer_id,
            MIN(transaction_date) AS first_purchase_date,
            MAX(transaction_date) AS last_purchase_date,
            COUNT(DISTINCT transaction_id) AS total_orders,
            ROUND(SUM(quantity * price), 2) AS customer_lifetime_value,
            -- Bedingte Aggregation zur Zählung der Retouren
            SUM(CASE WHEN is_return = true THEN 1 ELSE 0 END) AS total_returns
        FROM silver_transactions
        GROUP BY customer_id
    """
    df_dim_customers = spark.sql(dim_customers_sql)
    
    # Speichern der Dimension (Overwrite, da Dimensionen oft neu berechnet werden)
    df_dim_customers.write.mode("overwrite").parquet(f"{gold_path}/dim_customers")

    # ==========================================
    # 2. FACT TABLE: fact_transactions
    # ==========================================
    # Interview-Tipp: Die Nutzung von Window Functions (ROW_NUMBER, SUM OVER) beweist, 
    # dass du über basic SELECT/GROUP BY hinausgehst und echtes Analytics Engineering beherrschst.
    logger.info("Erstelle fact_transactions mit Window Functions...")
    fact_transactions_sql = """
        WITH ranked_transactions AS (
            SELECT
                transaction_id,
                customer_id,
                product_id,
                quantity,
                price,
                ROUND(quantity * price, 2) AS total_amount,
                transaction_timestamp,
                transaction_date,
                is_return,
                -- Berechne die wievielte Bestellung dieses Kunden es ist
                ROW_NUMBER() OVER (
                    PARTITION BY customer_id 
                    ORDER BY transaction_timestamp
                ) AS customer_order_seq,
                -- Berechne den laufenden Umsatz dieses Kunden zum Zeitpunkt des Kaufs
                ROUND(SUM(quantity * price) OVER (
                    PARTITION BY customer_id 
                    ORDER BY transaction_timestamp 
                    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                ), 2) AS running_total_spend
            FROM silver_transactions
        )
        SELECT
            transaction_id,
            customer_id,
            product_id,
            quantity,
            price,
            total_amount,
            transaction_timestamp,
            transaction_date,
            is_return,
            customer_order_seq,
            running_total_spend,
            -- Flag für Neukunden-Umsätze (sehr wichtig für Marketing-Dashboards)
            CASE WHEN customer_order_seq = 1 THEN true ELSE false END AS is_first_order
        FROM ranked_transactions
    """
    df_fact_transactions = spark.sql(fact_transactions_sql)
    
    # Speichern der Fact Table (wieder partitioniert für schnelle BI-Abfragen)
    df_fact_transactions.write \
        .mode("overwrite") \
        .partitionBy("transaction_date") \
        .parquet(f"{gold_path}/fact_transactions")

    logger.info("Star Schema erfolgreich im Gold-Layer gespeichert.")

if __name__ == "__main__":
    SILVER_PATH = "data/silver/transactions"
    GOLD_PATH = "data/gold"
    
    spark = create_spark_session()
    
    try:
        build_star_schema(spark, SILVER_PATH, GOLD_PATH)
        
        # Kurzer Sanity Check für das Log
        logger.info("=== Datenqualitäts-Check Gold Layer ===")
        spark.read.parquet(f"{GOLD_PATH}/dim_customers").show(5)
        spark.read.parquet(f"{GOLD_PATH}/fact_transactions").select(
            "customer_id", "total_amount", "customer_order_seq", "running_total_spend", "is_first_order"
        ).show(5)
        
    except Exception as e:
        logger.error(f"DWH-Pipeline fehlgeschlagen: {e}")
        sys.exit(1)
    finally:
        spark.stop()