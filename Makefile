# Deklariert, dass das keine echten Dateinamen sind, sondern Befehle
.PHONY: setup generate etl dwh test dashboard run-all clean

setup:
	pip install -e ".[dev]"

generate:
	python src/data_generation/generate_raw_data.py

etl:
	python src/jobs/bronze_to_silver.py

dwh:
	python src/jobs/silver_to_gold.py

test:
	python -m pytest tests/test_data_quality.py

dashboard:
	python src/analytics/generate_kpi_report.py

# Der magische Knopf: Führt die komplette Pipeline nacheinander aus
run-all: generate etl dwh test dashboard

# Räumt die Fabrik wieder komplett auf (löscht alle generierten Daten)
clean:
	rm -rf data/bronze/transactions/*
	rm -rf data/silver/transactions/*
	rm -rf data/gold/*
	rm -f kpi_dashboard.html
	echo "Alle Daten und Dashboards wurden gelöscht."