.PHONY: up down test produce run maintain report dashboard tf-check

up:            ## Kafka + MinIO + producer + streaming + dashboard
	docker compose up -d --build
down:
	docker compose down -v
test:
	pytest -q
produce:       ## 40k events into a local Kafka (localhost:9092)
	python -m producer.simulator --events 40000
run:           ## all streaming layers continuously against local Kafka, lake in ./lake
	python -m lakehouse.jobs.pipeline run
maintain:
	python -m lakehouse.jobs.pipeline maintain
report:
	python -m lakehouse.jobs.report --assert --snapshot snapshot
dashboard:
	streamlit run dashboard/app.py
tf-check:
	cd terraform/envs/dev && terraform fmt -check -recursive ../.. && terraform init -backend=false && terraform validate
