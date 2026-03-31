import pytest
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

# Interview-Tipp: Wir nutzen Pytest Fixtures, um die Spark-Session nur einmal 
# hochzufahren (Session-Scope). Das macht die Tests rasend schnell.
@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder \
        .appName("DataQualityTests") \
        .master("local[1]") \
        .getOrCreate()

def test_silver_no_duplicates(spark):
    """
    Data Contract Test: Der Silver-Layer darf niemals Duplikate bei der transaction_id haben.
    """
    df_silver = spark.read.parquet("data/silver/transactions")
    
    total_count = df_silver.count()
    distinct_count = df_silver.select("transaction_id").distinct().count()
    
    assert total_count == distinct_count, f"Gefunden: {total_count - distinct_count} Duplikate im Silver-Layer!"

def test_gold_no_orphaned_customers(spark):
    """
    Referential Integrity Test: Jede customer_id in den Fakten MUSS in der Kunden-Dimension existieren.
    """
    df_facts = spark.read.parquet("data/gold/fact_transactions")
    df_dims = spark.read.parquet("data/gold/dim_customers")
    
    # Left Anti Join: Finde alle Fakten, die keinen Treffer in der Dimension haben
    orphans = df_facts.join(df_dims, on="customer_id", how="left_anti")
    orphan_count = orphans.count()
    
    assert orphan_count == 0, f"Integritätsfehler: {orphan_count} verwaiste Transaktionen ohne Kunden-Dimension gefunden!"

def test_gold_first_order_logic(spark):
    """
    Business Logic Test: Prüft, ob 'is_first_order' wirklich nur bei 'customer_order_seq = 1' true ist.
    """
    df_facts = spark.read.parquet("data/gold/fact_transactions")
    
    # Finde Datensätze, bei denen die Logik widersprüchlich ist
    invalid_logic_count = df_facts.filter(
        (F.col("is_first_order") == True) & (F.col("customer_order_seq") != 1)
    ).count()
    
    assert invalid_logic_count == 0, "Logikfehler: is_first_order ist True, obwohl es nicht die erste Bestellung ist!"