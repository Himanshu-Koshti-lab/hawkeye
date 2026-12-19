.PHONY: kafka kafka-down kafka-reset strimzi-operator backend frontend build run test image up down kind-load pgaas-token check-token heimdall-secret deploy status port-forward undeploy clean

VERSION := $(shell awk '/<artifactId>hawkeye<\/artifactId>/{f=1} f && /<version>/{gsub(/.*<version>|<\/version>.*/, ""); print; exit}' backend/pom.xml)
IMAGE ?= hawkeye:$(VERSION)
# `source` (scripts/pgaas-db.sh) is a bash builtin.
SHELL := /bin/bash

## Local 3-broker Kafka (KRaft) on localhost:19092, :29092, :39092
kafka:
	docker compose up -d --wait kafka-1 kafka-2 kafka-3

kafka-down:
	docker compose stop kafka-1 kafka-2 kafka-3

## Removes the brokers and their data (all topics and messages)
kafka-reset:
	docker compose down -v

## Local development: `make kafka`, then `make backend` and `make frontend` in two terminals, open http://localhost:5174
## The backend signs users in against Hawkeye's PGaas database from kind (scripts/pgaas-db.sh), so `make deploy`
## must have run once. The dev profile seeds admin / admin@dev and viewer / viewer@dev (no quick login).
## Small JVMs for development: Maven only launches the app, the app gets a 256 MiB heap, serial GC and C1 only.
DEV_MAVEN_OPTS ?= -Xmx192m -XX:+UseSerialGC -XX:TieredStopAtLevel=1
DEV_JVM_ARGS ?= -Xms64m -Xmx256m -XX:+UseSerialGC -XX:TieredStopAtLevel=1 -Xss512k

## "Sign in with Heimdall" works locally too when kind has the client secret (make heimdall-secret) and Heimdall's
## port-forward (8196) runs; the same dev admin and viewer as in kind, by their Heimdall id.
HEIMDALL_SECRET = $$(kubectl -n $(NS) get secret hawkeye-heimdall -o jsonpath='{.data.HAWKEYE_HEIMDALL_CLIENT_SECRET}' 2>/dev/null | base64 -d 2>/dev/null)
HEIMDALL_ENV    = HAWKEYE_HEIMDALL_CLIENT_SECRET="$(HEIMDALL_SECRET)" \
                  HAWKEYE_HEIMDALL_ADMINS=d2e88d69-8c14-4b96-957a-c94d840352c0 HAWKEYE_HEIMDALL_VIEWERS=a0b7e4d5-2335-4c35-b15c-18c3fea6a62c

backend:
	source scripts/pgaas-db.sh && cd backend && $(HEIMDALL_ENV) MAVEN_OPTS="$(DEV_MAVEN_OPTS)" ./mvnw spring-boot:run \
	  -Dspring-boot.run.profiles=dev -Dspring-boot.run.jvmArguments="$(DEV_JVM_ARGS)"

frontend:
	cd frontend && npm install && npm run dev

## Single jar with the UI bundled in: java -jar backend/target/hawkeye-*.jar, open http://localhost:8095
build:
	cd frontend && npm ci && npm run build
	cd backend && ./mvnw -q -DskipTests package

run: build
	source scripts/pgaas-db.sh && java -jar backend/target/hawkeye-$(VERSION).jar --spring.profiles.active=dev

## Backend tests (needs Docker: the integration test starts its own Kafka and PostgreSQL) and the UI type check + lint
test:
	cd backend && ./mvnw -q test
	cd frontend && npm run build && npm run lint

image:
	docker build -t $(IMAGE) .

## Everything in Docker: Kafka + Hawkeye on http://localhost:8095
up:
	docker compose up -d --build --wait

down:
	docker compose down

# ---- kind --------------------------------------------------------------------------------------------------------
# Hawkeye and the environment's Kafka in the local kind cluster: namespace infra-$(ENV), manifests in deploy/.
#   make strimzi-operator  once per kind cluster: the Strimzi operator that runs Kafka (also part of make deploy)
#   make deploy            image → load into kind → apply → wait for Kafka (3 nodes) and Hawkeye
#   make port-forward      open http://localhost:$(LOCAL_PORT)
#   make undeploy          delete Hawkeye and Kafka (the Kafka volumes and the shared namespace stay)
# Apps in infra-$(ENV) and product-$(ENV) connect to kafka-kafka-bootstrap.infra-$(ENV).svc:9092.
KIND_CLUSTER ?= learn
ENV          ?= dev
NS           := infra-$(ENV)
OVERLAY      := deploy/overlays/$(ENV)
# Local ports per environment: dev 8195 (8095 is the local run).
LOCAL_PORT   ?= 8195

## The Strimzi operator (namespace strimzi-system), shared by every environment. Safe to run again.
strimzi-operator:
	kubectl apply --server-side -k deploy/strimzi >/dev/null
	kubectl -n strimzi-system rollout status deploy/strimzi-cluster-operator --timeout=180s

kind-load: image
	kind load docker-image $(IMAGE) --name $(KIND_CLUSTER)

## Save the PGaas app token for hawkeye/$(ENV) (a PGaas admin issues it on the Registry screen). Not echoed.
pgaas-token:
	@kubectl apply -f $(OVERLAY)/namespace.yaml >/dev/null
	@printf "PGaas app token for hawkeye/$(ENV): "; stty -echo 2>/dev/null; read token; stty echo 2>/dev/null; echo; \
	  test -n "$$token" || { echo "no token given"; exit 1; }; \
	  kubectl -n $(NS) create secret generic hawkeye-pgaas-token --from-literal=PGAAS_TOKEN="$$token" \
	    --dry-run=client -o yaml | kubectl apply -f - >/dev/null && echo "secret/hawkeye-pgaas-token saved"
	@kubectl -n $(NS) rollout restart deploy/hawkeye >/dev/null 2>&1 || true

## The client secret Heimdall showed once when the app "hawkeye" was registered (Heimdall → My apps).
heimdall-secret:
	@kubectl apply -f $(OVERLAY)/namespace.yaml >/dev/null
	@printf "Heimdall client secret for hawkeye: "; stty -echo 2>/dev/null; read secret; stty echo 2>/dev/null; echo; \
	  test -n "$$secret" || { echo "no secret given"; exit 1; }; \
	  kubectl -n $(NS) create secret generic hawkeye-heimdall --from-literal=HAWKEYE_HEIMDALL_CLIENT_SECRET="$$secret" \
	    --dry-run=client -o yaml | kubectl apply -f - >/dev/null && echo "secret/hawkeye-heimdall saved"
	@kubectl -n $(NS) rollout restart deploy/hawkeye >/dev/null 2>&1 || true

check-token:
	@kubectl -n $(NS) get secret hawkeye-pgaas-token >/dev/null 2>&1 || \
	  { echo "No PGaas app token yet: ask a PGaas admin to issue one for hawkeye/$(ENV), then run: make pgaas-token"; exit 1; }

deploy: strimzi-operator kind-load check-token
	@# pgaas-agent used to be a Deployment of its own; it is a sidecar in Hawkeye's pod now, so the old one goes.
	@kubectl -n $(NS) delete deploy/hawkeye-pgaas-agent --ignore-not-found >/dev/null
	@# Same image tag after a rebuild: if it was already running, restart it so the pod picks up the new image.
	@existed=$$(kubectl -n $(NS) get deploy/hawkeye -o name 2>/dev/null); \
	  kubectl apply -k $(OVERLAY) && \
	  if [ -n "$$existed" ]; then kubectl -n $(NS) rollout restart deploy/hawkeye; fi
	@# The first start pulls the Kafka image and forms the quorum: a few minutes.
	kubectl -n $(NS) wait kafka/kafka --for=condition=Ready --timeout=600s
	@# Hawkeye waits for the Secret hawkeye-db, which pgaas-agent writes once PGaas sends the credentials.
	kubectl -n $(NS) rollout status deploy/hawkeye --timeout=300s || \
	  { echo "Still waiting for the database: kubectl -n $(NS) logs deploy/hawkeye -c pgaas-agent"; exit 1; }
	@echo "Now: make port-forward  ->  http://localhost:$(LOCAL_PORT)"

status:
	kubectl -n $(NS) get kafka,kafkanodepool,pods,svc,pvc -l 'app.kubernetes.io/part-of=hawkeye' -o wide
	kubectl -n $(NS) get pods,pvc -l strimzi.io/cluster=kafka

port-forward:
	kubectl -n $(NS) port-forward svc/hawkeye $(LOCAL_PORT):8095

## The namespace is shared with the other infra apps, so only Hawkeye's own objects go, and Kafka. Kafka's volumes
## stay (deleteClaim: false): `kubectl -n infra-$(ENV) delete pvc -l strimzi.io/cluster=kafka` wipes its data.
undeploy:
	kubectl -n $(NS) delete -k deploy/base --ignore-not-found
	kubectl -n $(NS) delete secret/hawkeye-pgaas-token secret/hawkeye-db --ignore-not-found

clean:
	rm -rf backend/target frontend/dist
