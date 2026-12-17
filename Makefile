PYTHON := .venv/bin/python
BATCH ?= data/batch_0D1
OUT ?= data/output_01
export PYTHONDONTWRITEBYTECODE := 1

.PHONY: help setup generate ingest reconcile pipeline test

help:
	@echo "make setup      Create .venv and install dependencies"
	@echo "make generate   Replace the synthetic batch and ground truth in $(BATCH)"
	@echo "make ingest     Transform $(BATCH)/events.jsonl into $(OUT)"
	@echo "make reconcile  Verify existing outputs against ground truth"
	@echo "make pipeline   Run ingestion followed by reconciliation"
	@echo "make test       Run the pytest suite"

setup:
	test -x $(PYTHON) || python3 -m venv .venv
	$(PYTHON) -m pip install -r requirements.txt

generate:
	$(PYTHON) scripts/generate_events.py --out-dir "$(BATCH)"

ingest:
	$(PYTHON) src/ingest_transform.py --input "$(BATCH)/events.jsonl" --out-dir "$(OUT)"

reconcile:
	$(PYTHON) src/reconcile.py --clean-parquet "$(OUT)/clean_events_parquet" \
		--ground-truth "$(BATCH)/ground_truth.json" --dlq-jsonl "$(OUT)/dlq_events_jsonl" \
		--raw-jsonl "$(BATCH)/events.jsonl"

pipeline: ingest
	$(MAKE) reconcile

test:
	$(PYTHON) -m pytest -q
