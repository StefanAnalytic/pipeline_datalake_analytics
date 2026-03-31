import logging
import sys
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

# Logging Setup
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

def create_spark_session(app_name: str = "AnalyticsReport") -> SparkSession:
    return SparkSession.builder.appName(app_name).getOrCreate()

def load_gold_data(spark: SparkSession, gold_path: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Lädt die Gold-Daten. 
    Interview-Tipp: Da der Gold-Layer stark aggregiert ist (Dimensionen) oder wir
    nur bestimmte Aggregationen brauchen, können wir gefahrlos .toPandas() nutzen, 
    um die Daten für Plotly in den RAM des Driver-Nodes zu holen.
    """
    logger.info("Lade Daten aus dem Gold-Layer...")
    
    # 1. Customer Dimension laden (komplett, da aggregiert)
    df_customers = spark.read.parquet(f"{gold_path}/dim_customers").toPandas()
    
    # 2. Fact Transactions aggregieren (Zeitreihe für Umsatz)
    df_facts_spark = spark.read.parquet(f"{gold_path}/fact_transactions")
    
    daily_revenue_spark = df_facts_spark.groupBy("transaction_date") \
        .agg(F.round(F.sum("total_amount"), 2).alias("daily_revenue")) \
        .orderBy("transaction_date")
        
    df_daily_revenue = daily_revenue_spark.toPandas()
    
    return df_customers, df_daily_revenue

def calculate_advanced_kpis(df_customers: pd.DataFrame) -> pd.DataFrame:
    """
    Berechnet Business KPIs wie Churn Risk und Customer Segmentation.
    """
    logger.info("Berechne Advanced KPIs (Churn Risk, Segmentation)...")
    
    # Sicherstellen, dass die Datumsspalten das richtige Format haben
    df_customers['last_purchase_date'] = pd.to_datetime(df_customers['last_purchase_date'])
    
    # Simuliere das "heutige" Datum (Maximales Datum im Datensatz)
    current_date = df_customers['last_purchase_date'].max()
    
    # 1. Churn Risk Heuristik (Tage seit dem letzten Kauf)
    # Wenn ein Kunde seit über 14 Tagen (bei einem simulierten 30-Tage Fenster) 
    # nicht gekauft hat, gilt er als abwanderungsgefährdet.
    df_customers['days_since_last_purchase'] = (current_date - df_customers['last_purchase_date']).dt.days
    df_customers['churn_risk'] = df_customers['days_since_last_purchase'].apply(
        lambda x: 'High' if x > 14 else ('Medium' if x > 7 else 'Low')
    )
    
    # 2. Customer Value Segmentation (A/B/C Kunden)
    quantiles = df_customers['customer_lifetime_value'].quantile([0.33, 0.66])
    
    def segment_customer(clv):
        if pd.isna(clv): return 'Unknown'
        if clv >= quantiles[0.66]: return 'A-Customer (Top)'
        elif clv >= quantiles[0.33]: return 'B-Customer (Mid)'
        else: return 'C-Customer (Low)'
        
    df_customers['value_segment'] = df_customers['customer_lifetime_value'].apply(segment_customer)
    
    return df_customers

def generate_dashboard(df_customers: pd.DataFrame, df_daily_revenue: pd.DataFrame, output_file: str):
    """
    Generiert ein interaktives Plotly-Dashboard als HTML-Datei.
    
    Interview-Tipp: Das beweist "End-to-End"-Fähigkeiten. Du baust nicht nur 
    die Pipeline, sondern lieferst das konsumierbare Endprodukt für das Management.
    """
    logger.info("Generiere interaktives HTML-Dashboard...")
    
    fig = make_subplots(
        rows=2, cols=2,
        subplot_titles=(
            "Daily Revenue Trend", 
            "Customer Lifetime Value Distribution",
            "Churn Risk Segments", 
            "CLV vs. Total Orders"
        ),
        specs=[[{"type": "xy"}, {"type": "histogram"}],
               [{"type": "domain"}, {"type": "xy"}]]
    )

    # 1. Daily Revenue Trend (Line Chart)
    fig.add_trace(
        go.Scatter(x=df_daily_revenue['transaction_date'], y=df_daily_revenue['daily_revenue'], 
                   mode='lines+markers', name="Daily Revenue", line=dict(color='royalblue')),
        row=1, col=1
    )

    # 2. CLV Distribution (Histogram)
    fig.add_trace(
        go.Histogram(x=df_customers[df_customers['customer_id'] != -1]['customer_lifetime_value'], 
                     nbinsx=50, name="CLV Dist", marker_color='seagreen'),
        row=1, col=2
    )

    # 3. Churn Risk (Pie Chart)
    churn_counts = df_customers[df_customers['customer_id'] != -1]['churn_risk'].value_counts()
    fig.add_trace(
        go.Pie(labels=churn_counts.index, values=churn_counts.values, name="Churn Risk",
               marker=dict(colors=['#ef553b', '#636efa', '#00cc96'])),
        row=2, col=1
    )

    # 4. CLV vs Total Orders (Scatter)
    # Wir filtern den Gast-Account (-1) heraus, da dieser die Visualisierung verzerrt
    df_filtered = df_customers[df_customers['customer_id'] != -1]
    fig.add_trace(
        go.Scatter(x=df_filtered['total_orders'], y=df_filtered['customer_lifetime_value'],
                   mode='markers', name="Customers", 
                   marker=dict(color=df_filtered['days_since_last_purchase'], 
                               colorscale='Viridis', showscale=True, colorbar=dict(title="Days since last buy"))),
        row=2, col=2
    )

    fig.update_layout(height=800, width=1200, title_text="Retail Data Lake - Executive Dashboard", showlegend=False)
    
    # HTML speichern
    fig.write_html(output_file)
    logger.info(f"Dashboard erfolgreich gespeichert unter: {output_file}")

if __name__ == "__main__":
    GOLD_PATH = "data/gold"
    OUTPUT_HTML = "kpi_dashboard.html"
    
    spark = create_spark_session()
    
    try:
        df_cust, df_rev = load_gold_data(spark, GOLD_PATH)
        df_cust_enriched = calculate_advanced_kpis(df_cust)
        generate_dashboard(df_cust_enriched, df_rev, OUTPUT_HTML)
    except Exception as e:
        logger.error(f"Analytics-Prozess fehlgeschlagen: {e}")
        sys.exit(1)
    finally:
        spark.stop()