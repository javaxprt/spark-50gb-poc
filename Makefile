# Nightly Spark pipeline on a local kind cluster. Everything is installed with Helm.
#   make up            build the whole stack
#   make gen-data      write the messy input CSV for RUN_DATE
#   make trigger       run the DAG for RUN_DATE and wait for the result
#   make verify        check the Parquet output against the generator's expected numbers
#   make help          list every target
SHELL := /bin/bash
ROOT  := $(abspath $(dir $(lastword $(MAKEFILE_LIST))))

# kubectl and Helm state stay inside this folder; ~/.kube/config is not touched.
export KUBECONFIG       := $(ROOT)/.kube/config
export HELM_CACHE_HOME  := $(ROOT)/.helm/cache
export HELM_CONFIG_HOME := $(ROOT)/.helm/config
export HELM_DATA_HOME   := $(ROOT)/.helm/data
export PATH             := $(ROOT)/bin:$(PATH)
# make runs simple commands without a shell and then ignores the PATH above, so kind is called by path.
KIND := $(ROOT)/bin/kind

# ---- Choices you can override on the command line ---------------------------
# Size profile: laptop (about 2 GB of input) or full (the real 50 GB shape).
PROFILE  ?= laptop
# The day whose transactions are processed. Default: yesterday.
RUN_DATE ?= $(shell python3 -c "import datetime; print(datetime.date.today() - datetime.timedelta(days=1))")
DAG      ?= nightly_transactions

# ---- Pinned versions (see the table in README.md) ---------------------------
CLUSTER                := nightly-spark
KIND_VERSION           := v0.33.0
NODE_IMAGE             := kindest/node:v1.35.8@sha256:07b2536e30b803ed61d1677a79df6115f798ce64c80f9e22f6ed45afd09323c0
# The tag ends in a hash of the image's inputs, so it changes only when the
# Dockerfile or the job code changes, and unchanged images are never reloaded.
SPARK_IMAGE            := nightly-spark:4.2.1-$(shell cat $(ROOT)/images/spark/Dockerfile $(ROOT)/spark-jobs/*.py | shasum | cut -c1-8)
MINIO_CHART_VERSION    := 5.4.0
MINIO_RELEASE          := RELEASE.2025-09-07T16-13-09Z
MINIO_IMAGE            := nightly-minio:$(MINIO_RELEASE)
SPARK_OP_CHART_VERSION := 2.6.1
AIRFLOW_CHART_VERSION  := 1.22.0
MAILPIT_CHART_VERSION  := 0.39.2

SECRETS := $(ROOT)/.generated/secrets.yaml
# The pipeline chart is always installed with the active profile and the local secrets.
PIPELINE_HELM = helm upgrade --install pipeline $(ROOT)/helm/charts/pipeline -n default \
	-f $(ROOT)/helm/values/profile-$(PROFILE).yaml -f $(SECRETS) --set spark.image=$(SPARK_IMAGE)

export RUN_DATE DAG ROOT

.PHONY: help qa up tools cluster-up build-images install-base install-storage install-spark-operator \
	install-airflow install-pipeline gen-data trigger status watch-pods logs-driver ui-spark \
	ui-airflow ui-minio ui-alerts verify password drill-executor drill-driver drill-bad-input \
	drill-timeout drill-ttl drill-rerun down clean

help: ## List targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | sed -e 's/:.*## /\t/' | expand -t 26

up: cluster-up build-images install-base install-storage install-spark-operator install-airflow install-pipeline status ## Build everything, in order

tools:
	@for t in docker kubectl helm jq python3 curl openssl; do command -v $$t >/dev/null || { echo "missing required tool: $$t"; exit 1; }; done
	@$(ROOT)/scripts/get-kind.sh $(KIND_VERSION)

$(SECRETS):
	@echo ">> Generating local secrets in .generated/secrets.yaml (kept out of git)"
	@mkdir -p $(ROOT)/.generated
	@umask 077; printf 'secrets:\n  minio:\n    rootUser: pipeline\n    rootPassword: %s\n  airflow:\n    adminPassword: %s\n' \
	  "$$(openssl rand -hex 16)" "$$(openssl rand -hex 12)" > $(SECRETS)

cluster-up: tools ## Create the kind cluster (1 control plane + 3 workers) if it does not exist
	@echo ">> Cluster $(CLUSTER) (profile: $(PROFILE))"
	@mkdir -p $(ROOT)/.kube $(ROOT)/.generated
	@cd $(ROOT) && { $(KIND) get clusters 2>/dev/null | grep -qx $(CLUSTER) || \
	  $(KIND) create cluster --config kind/cluster.yaml --image $(NODE_IMAGE) --kubeconfig $(KUBECONFIG) --wait 180s; }
	@kubectl wait --for=condition=Ready nodes --all --timeout=180s
	@kubectl get nodes -L pipeline/pool

build-images: tools ## Build the Spark image and load it into the kind worker nodes
	@echo ">> Building $(SPARK_IMAGE)"
	docker build -q -f $(ROOT)/images/spark/Dockerfile -t $(SPARK_IMAGE) $(ROOT)
	@# Older builds of this image only take up Docker disk; remove their tags.
	@docker images nightly-spark --format '{{.Repository}}:{{.Tag}}' | grep -v -x "$(SPARK_IMAGE)" | xargs -r docker rmi >/dev/null 2>&1 || true
	@# Each copy costs about 4 GB of Docker disk (layers + unpacked files), so load only where missing.
	@for node in $(CLUSTER)-worker $(CLUSTER)-worker2 $(CLUSTER)-worker3; do \
	  if docker exec $$node crictl images 2>/dev/null | grep nightly-spark | grep -q "$(lastword $(subst :, ,$(SPARK_IMAGE)))"; then \
	    echo ">> $$node already has $(SPARK_IMAGE)"; \
	  else \
	    echo ">> Loading $(SPARK_IMAGE) into $$node (a few minutes)"; \
	    $(KIND) load docker-image $(SPARK_IMAGE) --name $(CLUSTER) --nodes $$node || exit 1; \
	  fi; \
	  : "Free the disk held by replaced images: kind load leaves import-<date> references, and older tags stay behind"; \
	  docker exec $$node sh -c 'ctr -n k8s.io images ls -q | grep -E "^import-|nightly-spark:" | grep -v "$(SPARK_IMAGE)" | xargs -r ctr -n k8s.io images remove >/dev/null'; \
	done
	@# MinIO publishes no images any more: reuse an official one of the pinned release if present, else build it.
	@if ! docker image inspect $(MINIO_IMAGE) >/dev/null 2>&1; then \
	  if [ "$$(docker image inspect quay.io/minio/minio:latest --format '{{index .Config.Labels "release"}}' 2>/dev/null)" = "$(MINIO_RELEASE)" ]; then \
	    echo ">> Tagging the local official MinIO image as $(MINIO_IMAGE)"; docker tag quay.io/minio/minio:latest $(MINIO_IMAGE); \
	  else \
	    echo ">> Building MinIO $(MINIO_RELEASE) from source (several minutes)"; \
	    docker build -q --build-arg MINIO_RELEASE=$(MINIO_RELEASE) -t $(MINIO_IMAGE) $(ROOT)/images/minio || exit 1; \
	  fi; \
	fi
	@if docker exec $(CLUSTER)-worker crictl images 2>/dev/null | grep nightly-minio | grep -q "$(MINIO_RELEASE)"; then \
	  echo ">> $(CLUSTER)-worker already has $(MINIO_IMAGE)"; \
	else \
	  echo ">> Loading $(MINIO_IMAGE) into $(CLUSTER)-worker"; \
	  $(KIND) load docker-image $(MINIO_IMAGE) --name $(CLUSTER) --nodes $(CLUSTER)-worker; \
	fi

install-base: $(SECRETS) ## Pipeline chart, first pass: namespaces, secrets, RBAC, quota, DAG volume
	@echo ">> Installing the pipeline chart (base objects, profile $(PROFILE))"
	@# Keep the bucket job off until MinIO exists; leave it on if a later pass already enabled it.
	@if [ "$$(kubectl -n storage get deploy minio -o jsonpath='{.status.readyReplicas}' 2>/dev/null)" = "1" ]; then on=true; else on=false; fi; \
	  $(PIPELINE_HELM) --set bucketSetup.enabled=$$on --wait --timeout 5m

install-storage: ## MinIO in the storage namespace
	@echo ">> Installing MinIO $(MINIO_CHART_VERSION)"
	helm upgrade --install minio minio --repo https://charts.min.io/ --version $(MINIO_CHART_VERSION) \
	  -n storage -f $(ROOT)/helm/values/minio.yaml --wait --timeout 10m

install-spark-operator: ## Kubeflow Spark operator, watching only spark-jobs
	@echo ">> Installing the Spark operator $(SPARK_OP_CHART_VERSION)"
	helm upgrade --install spark-operator spark-operator --repo https://kubeflow.github.io/spark-operator \
	  --version $(SPARK_OP_CHART_VERSION) -n spark-operator -f $(ROOT)/helm/values/spark-operator.yaml --wait --timeout 10m

install-airflow: ## Airflow and the Mailpit alert inbox in the airflow namespace
	@echo ">> Installing Mailpit $(MAILPIT_CHART_VERSION)"
	helm upgrade --install mailpit mailpit --repo https://jouve.github.io/charts/ --version $(MAILPIT_CHART_VERSION) \
	  -n airflow -f $(ROOT)/helm/values/mailpit.yaml --wait --timeout 5m
	@echo ">> Installing Airflow chart $(AIRFLOW_CHART_VERSION) (this takes a few minutes)"
	helm upgrade --install airflow airflow --repo https://airflow.apache.org --version $(AIRFLOW_CHART_VERSION) \
	  -n airflow -f $(ROOT)/helm/values/airflow.yaml --wait --timeout 20m

install-pipeline: $(SECRETS) ## Pipeline chart, second pass: also creates the buckets (Helm hook job)
	@echo ">> Upgrading the pipeline chart and creating buckets (profile $(PROFILE))"
	$(PIPELINE_HELM) --set bucketSetup.enabled=true --wait --timeout 10m
	@kubectl -n storage logs job/bucket-setup --tail=5

gen-data: $(SECRETS) ## Generate the input CSV for RUN_DATE (size from the profile)
	@echo ">> Generating input for $(RUN_DATE) with profile $(PROFILE); follow it with: kubectl -n spark-jobs logs -f job/data-generator"
	$(PIPELINE_HELM) --set bucketSetup.enabled=true --set dataGenerator.enabled=true \
	  --set dataGenerator.runDate=$(RUN_DATE) --wait --timeout 180m
	@kubectl -n spark-jobs logs job/data-generator --tail=20

trigger: ## Trigger the DAG for RUN_DATE and wait for the result
	@$(ROOT)/scripts/trigger.sh $(DAG) $(RUN_DATE)

status: ## Pods, SparkApplications and the latest DAG runs
	@kubectl get pods -A
	@echo; kubectl -n spark-jobs get sparkapplications 2>/dev/null || true
	@echo; $(ROOT)/scripts/airflow-db.sh "select dag_id, run_id, state, to_char(start_date,'HH24:MI:SS') as started, round(extract(epoch from (coalesce(end_date, now()) - start_date))) as seconds from dag_run order by id desc limit 8" || true

watch-pods: ## Watch the Spark lifecycle: application, driver and executor pods (Ctrl-C to stop)
	@$(ROOT)/scripts/watch-pods.sh

logs-driver: ## Logs of the most recent Spark driver pod
	@pod=$$(kubectl -n spark-jobs get pods -l spark-role=driver --sort-by=.metadata.creationTimestamp -o name | tail -1); \
	  [ -n "$$pod" ] || { echo "no driver pod (finished ones are removed after the time to live)"; exit 1; }; \
	  echo ">> $$pod"; kubectl -n spark-jobs logs $$pod

ui-spark: ## Spark UI of the running driver on http://localhost:4040
	@pod=$$(kubectl -n spark-jobs get pods -l spark-role=driver --field-selector=status.phase=Running -o name | tail -1); \
	  [ -n "$$pod" ] || { echo "no running driver; the Spark UI only exists while a job runs"; exit 1; }; \
	  echo ">> Spark UI: http://localhost:4040  ($$pod)"; kubectl -n spark-jobs port-forward $$pod 4040:4040

ui-airflow: ## Airflow UI on http://localhost:8080 (user admin; `make password`)
	@echo ">> Airflow: http://localhost:8080  user: admin  password: make password"
	kubectl -n airflow port-forward svc/airflow-api-server 8080:8080

ui-minio: ## MinIO console on http://localhost:9001
	@echo ">> MinIO console: http://localhost:9001  user: pipeline  password: make password"
	kubectl -n storage port-forward svc/minio-console 9001:9001

ui-alerts: ## Mailpit inbox (pipeline alerts) on http://localhost:8025
	@echo ">> Mailpit: http://localhost:8025"
	kubectl -n airflow port-forward svc/mailpit-http 8025:80

password: ## Print the locally generated passwords
	@echo "Airflow admin: $$(kubectl -n airflow get secret pipeline-airflow -o jsonpath='{.data.adminPassword}' | base64 -d)"
	@echo "MinIO pipeline: $$(kubectl -n storage get secret minio-credentials -o jsonpath='{.data.rootPassword}' | base64 -d)"

verify: ## Check the output for RUN_DATE: exists, counts and totals match, no duplicate customers
	@$(ROOT)/scripts/verify.sh $(RUN_DATE)

qa: ## QA: compare random CSV records with the Parquet output (QA_SAMPLE_SIZE=10, QA_SEED to repeat)
	@$(ROOT)/scripts/qa.sh $(RUN_DATE)

drill-executor: ## Drill: delete an executor pod mid job; the job must still succeed
	@$(ROOT)/scripts/drill-executor.sh
drill-driver: ## Drill: delete the driver pod mid job; the operator must rerun it
	@$(ROOT)/scripts/drill-driver.sh
drill-bad-input: ## Drill: empty and corrupt input; the DAG must fail and alert
	@$(ROOT)/scripts/drill-bad-input.sh
drill-timeout: ## Drill: a 30 second timeout; the task must fail on time
	@$(ROOT)/scripts/drill-timeout.sh
drill-ttl: ## Drill: watch the time to live remove a finished application
	@$(ROOT)/scripts/drill-ttl.sh
drill-rerun: ## Drill: run the same date twice; the output must be identical
	@$(ROOT)/scripts/drill-rerun.sh

down: tools ## Delete the kind cluster (keeps images, secrets and tooling)
	@echo ">> Deleting cluster $(CLUSTER)"
	$(KIND) delete cluster --name $(CLUSTER) --kubeconfig $(KUBECONFIG)

clean: down ## down, plus remove the Spark image and all local state
	@echo ">> Removing $(SPARK_IMAGE) and local state (.generated .kube .helm bin)"
	-docker image rm $(SPARK_IMAGE)
	rm -rf $(ROOT)/.generated $(ROOT)/.kube $(ROOT)/.helm $(ROOT)/bin
