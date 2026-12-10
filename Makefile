.PHONY: kafka kafka-down kafka-reset backend frontend build run test image up down clean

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

clean:
	rm -rf backend/target frontend/dist
