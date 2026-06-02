<div align="center">

# 🛒 Retail Data Lake & Analytics Pipeline

[![Apache Spark](https://img.shields.io/badge/Big_Data-Apache_Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Apache Airflow](https://img.shields.io/badge/Orchestration-Apache_Airflow-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![Parquet](https://img.shields.io/badge/Storage-Apache_Parquet-22A8E5?style=for-the-badge)](#)
[![Data Contracts](https://img.shields.io/badge/Testing-Pytest_%7C_Contracts-0A9EDC?style=for-the-badge&logo=pytest&logoColor=white)](#)
[![Plotly](https://img.shields.io/badge/BI-Plotly_%7C_Pandas-3F4F75?style=for-the-badge&logo=plotly&logoColor=white)](https://plotly.com/)

**Eine vollautomatisierte End-to-End Data Engineering Pipeline.**

*Simuliert eine reale Big-Data-Umgebung und transformiert rohe, fehlerhafte Kassendaten durch eine strikte Medallion Architecture bis hin zum fertigen, interaktiven Business-Dashboard.*

---
</div>

## 🏭 Architektur & Daten-Fabrik (Medallion Pattern)

Die Pipeline verarbeitet hunderttausende synthetische Transaktionen in einem ausfallsicheren Trichter-System. Gesteuert wird der Workflow über **Apache Airflow DAGs**, während **PySpark** das verteilte Rechnen übernimmt:

| Data Layer | Verarbeitung & Core Logic |
| :--- | :--- |
| 🥉 **Bronze (Raw)** | **Der Rohstoff:** Ein Generator erzeugt synthetische Transaktionen. *Besonderheit:* Daten enthalten absichtlich Fehler, Duplikate und fehlende IDs (z.B. Gastbestellungen), um reale Systemausfälle und Dirty Data zu simulieren. |
| 🥈 **Silver (Cleansed)** | **Die Waschanlage:** Skalierbare PySpark-Jobs reinigen die Daten. Duplikate werden eliminiert und fehlende Kunden-IDs intelligent durch Dummy-Accounts ersetzt, um spätere *Leaky Joins* (verlorene Umsätze) zu verhindern. |
| 🥇 **Gold (Curated)** | **Das Hochregallager:** Aggregation in ein hocheffizientes **Star Schema** (Fakten- und Dimensionstabellen). Komplexe SQL-Window-Functions berechnen Business-Metriken performant direkt auf komprimierten Parquet-Dateien. |
| 📊 **Analytics & BI** | **Das Schaufenster:** Ein nachgelagertes Python-Skript konsumiert das Gold-Layer und generiert vollautomatisch interaktive HTML-Dashboards (inkl. KPIs, Churn Risk & Customer Lifetime Value). |

---

## 🛡️ Data Quality & Governance

* **Data Contracts:** Strikte Qualitätsprüfung mittels `pytest`. Stellt sicher, dass das Schema nicht bricht und keine unzulässigen Null-Werte in das Silver-Layer fließen.
* **Storage Optimization:** Konsequente Nutzung des **Parquet**-Formats (hoch komprimiert, spaltenbasiert) für maximale Lese-Performance und minimale Speicherkosten.

---

## 🚀 Quick Start (Lokales Setup)

<details>
<summary><b>🛠️ Installation & Ausführung (Hier klicken zum Aufklappen)</b></summary>

Das Projekt ist so konzipiert, dass es komplett lokal – ohne versteckte Cloud-Kosten – ausgeführt werden kann. So wirfst du die Daten-Fabrik an:

### 1. Virtuelle Umgebung aufsetzen & Abhängigkeiten installieren
```bash
# V-Env erstellen und aktivieren
python -m venv venv
source venv/bin/activate  # (Windows: venv\Scripts\activate)

# Pakete inkl. Development-Tools installieren
pip install -e ".[dev]"
