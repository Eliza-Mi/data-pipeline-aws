# Makefile — atalhos para desenvolvimento e deploy

.PHONY: install test lint deploy-infra upload-scripts zip-utils

# ── Setup local ───────────────────────────────────────────────────────────────
install:
	pip install -r requirements.txt

# ── Testes ────────────────────────────────────────────────────────────────────
test:
	pytest tests/ -v --cov=glue_jobs --cov-report=term-missing

# ── Qualidade de código ───────────────────────────────────────────────────────
lint:
	ruff check glue_jobs/ tests/
	black --check glue_jobs/ tests/

format:
	black glue_jobs/ tests/

# ── Empacota utils/ como .zip para o Glue ─────────────────────────────────────
zip-utils:
	cd glue_jobs && zip -r ../utils.zip utils/
	@echo "✅ utils.zip gerado"

# ── Faz upload dos scripts para o S3 ─────────────────────────────────────────
# Uso: make upload-scripts ENV=dev PROJECT=data-pipeline
upload-scripts: zip-utils
	aws s3 cp glue_jobs/extract_raw.py \
	    s3://$(PROJECT)-$(ENV)-scripts/glue_jobs/extract_raw.py
	aws s3 cp glue_jobs/transform_load.py \
	    s3://$(PROJECT)-$(ENV)-scripts/glue_jobs/transform_load.py
	aws s3 cp utils.zip \
	    s3://$(PROJECT)-$(ENV)-scripts/glue_jobs/utils.zip
	@echo "✅ Scripts enviados para S3"

# ── Deploy da infra via CloudFormation ────────────────────────────────────────
# Uso: make deploy-infra ENV=dev PROJECT=data-pipeline REDSHIFT_ENDPOINT=...
deploy-infra:
	aws cloudformation deploy \
	    --template-file infra/cloudformation.yaml \
	    --stack-name $(PROJECT)-$(ENV) \
	    --parameter-overrides \
	        ProjectName=$(PROJECT) \
	        Environment=$(ENV) \
	        RedshiftClusterEndpoint=$(REDSHIFT_ENDPOINT) \
	    --capabilities CAPABILITY_NAMED_IAM \
	    --region us-east-1
	@echo "✅ Infra deployada"

# ── Roda o job de transformação manualmente ───────────────────────────────────
# Uso: make run-transform ENV=dev PROJECT=data-pipeline DATE=2024-03-15
run-transform:
	aws glue start-job-run \
	    --job-name $(PROJECT)-$(ENV)-transform-load \
	    --arguments '{"--PROCESS_DATE":"$(DATE)"}'
