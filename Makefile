.PHONY: kafka kafka-down kafka-reset strimzi-operator backend frontend build run test image up down kind-load deploy status port-forward undeploy clean

VERSION := $(shell awk '/<artifactId>hawkeye<\/artifactId>/{f=1} f && /<version>/{gsub(/.*<version>|<\/version>.*/, ""); print; exit}' backend/pom.xml)
IMAGE ?= hawkeye:$(VERSION)

## Local 3-broker Kafka (KRaft) on localhost:19092, :29092, :39092
kafka:
	docker compose up -d --wait kafka-1 kafka-2 kafka-3

kafka-down:
	docker compose stop kafka-1 kafka-2 kafka-3

## Removes the brokers and their data (all topics and messages)
kafka-reset:
	docker compose down -v

## Local development: `make kafka`, then `make backend` and `make frontend` in two terminals, open http://localhost:5174
## Small JVMs for development: Maven only launches the app, the app gets a 256 MiB heap, serial GC and C1 only.
DEV_MAVEN_OPTS ?= -Xmx192m -XX:+UseSerialGC -XX:TieredStopAtLevel=1
DEV_JVM_ARGS ?= -Xms64m -Xmx256m -XX:+UseSerialGC -XX:TieredStopAtLevel=1 -Xss512k

backend:
	cd backend && MAVEN_OPTS="$(DEV_MAVEN_OPTS)" HAWKEYE_DEV_CONSUMERS=true HAWKEYE_DEV_PRODUCERS=true ./mvnw spring-boot:run -Dspring-boot.run.jvmArguments="$(DEV_JVM_ARGS)"

frontend:
	cd frontend && npm install && npm run dev

## Single jar (development consumers off; HAWKEYE_DEV_CONSUMERS=true to switch them on) with the UI bundled in: java -jar backend/target/hawkeye-*.jar, open http://localhost:8095
build:
	cd frontend && npm ci && npm run build
	cd backend && ./mvnw -q -DskipTests package

run: build
	java -jar backend/target/hawkeye-$(VERSION).jar

## Backend tests (needs Docker: the integration test starts its own Kafka) and the UI type check + lint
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

deploy: strimzi-operator kind-load
	@# Same image tag after a rebuild: if it was already running, restart it so the pod picks up the new image.
	@existed=$$(kubectl -n $(NS) get deploy/hawkeye -o name 2>/dev/null); \
	  kubectl apply -k $(OVERLAY) && \
	  if [ -n "$$existed" ]; then kubectl -n $(NS) rollout restart deploy/hawkeye; fi
	@# The first start pulls the Kafka image and forms the quorum: a few minutes.
	kubectl -n $(NS) wait kafka/kafka --for=condition=Ready --timeout=600s
	kubectl -n $(NS) rollout status deploy/hawkeye --timeout=180s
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

clean:
	rm -rf backend/target frontend/dist
