# 🛒 Retail Data Lake & Analytics Pipeline

Eine vollautomatisierte End-to-End Data Engineering Pipeline. Von rohen, fehlerhaften Kassendaten bis zum fertigen, interaktiven Business-Dashboard.

## 🏭 Wie die Daten-Fabrik funktioniert

Dieses Projekt simuliert eine reale Big-Data-Umgebung und verarbeitet Daten in einem strikten Trichter-System (Medallion Architecture):

* **🥉 Bronze (Der Rohstoff):** Ein eigener PySpark-Generator erzeugt hunderttausende synthetische Transaktionen. **Besonderheit:** Die Daten enthalten absichtlich Fehler, Duplikate und fehlende IDs (Gastbestellungen), um reale Systemausfälle zu simulieren.
* **🥈 Silver (Die Waschanlage):** Skalierbare PySpark-Jobs reinigen die Daten. Duplikate werden entfernt und fehlende Kunden-IDs intelligent durch Dummy-Accounts ersetzt, um später "Leaky Joins" (verlorene Umsätze) zu verhindern.
* **🥇 Gold (Das Hochregallager):** Die bereinigten Daten werden in ein effizientes **Star Schema** (Fakten- und Dimensionstabellen) umgewandelt. Komplexe SQL-Logik (Window Functions) berechnet Metriken ohne Performance-Verlust.
* **📊 Analytics & BI (Das Schaufenster):** Ein Python-Skript greift auf das Gold-Lager zu und generiert automatisch ein interaktives HTML-Dashboard (KPIs, Churn Risk, Customer Lifetime Value).

## 🛠️ Tech Stack & Konzepte

* **Verarbeitung:** Apache Spark / PySpark (Distributed Computing)
* **Speicherformat:** Parquet (hoch komprimiertes, spaltenbasiertes Big-Data-Format)
* **Visualisierung:** Python, Pandas, Plotly
* **Qualitätssicherung:** Pytest (Data Contracts & Integrity Checks)
* **Orchestrierung:** Apache Airflow DAGs

## 🚀 Projekt lokal starten

Das Projekt läuft komplett lokal (ohne Cloud-Kosten). So wirfst du die Fabrik an:

**1. Abhängigkeiten installieren:**
```bash
python -m venv venv
source venv/bin/activate
pip install -e ".[dev]"