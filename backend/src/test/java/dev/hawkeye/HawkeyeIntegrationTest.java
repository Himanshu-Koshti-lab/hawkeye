package dev.hawkeye;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * The HTTP API against a real single-broker Kafka (Docker): topics, produce, browse, search, groups, read-only.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class HawkeyeIntegrationTest {

	@Container
	static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.2.0");

	@DynamicPropertySource
	static void kafka(DynamicPropertyRegistry r) {
		r.add("hawkeye.data-dir", () -> "");
		r.add("hawkeye.clusters[0].id", () -> "test");
		r.add("hawkeye.clusters[0].name", () -> "test");
		r.add("hawkeye.clusters[0].bootstrap-servers", KAFKA::getBootstrapServers);
		r.add("hawkeye.clusters[1].id", () -> "ro");
		r.add("hawkeye.clusters[1].name", () -> "read only");
		r.add("hawkeye.clusters[1].bootstrap-servers", KAFKA::getBootstrapServers);
		r.add("hawkeye.clusters[1].read-only", () -> "true");
	}

	@LocalServerPort
	int port;

	@Autowired
	JsonMapper json;

	private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

	record Res(int status, JsonNode body) {
	}

	private Res call(String method, String path, String body) throws Exception {
		var req = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
			.timeout(Duration.ofSeconds(30))
			.header("Content-Type", "application/json")
			.method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body))
			.build();
		var res = http.send(req, HttpResponse.BodyHandlers.ofString());
		return new Res(res.statusCode(), res.body().isEmpty() ? null : json.readTree(res.body()));
	}

	@Test
	@Order(1)
	void overviewListsTheBroker() throws Exception {
		Res r = call("GET", "/api/clusters/test/overview", null);
		assertThat(r.status()).isEqualTo(200);
		assertThat(r.body().get("brokers").size()).isEqualTo(1);
		assertThat(r.body().get("controllerId").isNull()).isFalse();
	}

	@Test
	@Order(2)
	void createsTopicAndRefusesDuplicate() throws Exception {
		Res r = call("POST", "/api/clusters/test/topics",
				"{\"name\":\"orders\",\"partitions\":3,\"replicationFactor\":1,\"configs\":{\"retention.ms\":\"3600000\"}}");
		assertThat(r.status()).isEqualTo(201);
		assertThat(r.body().get("partitions").size()).isEqualTo(3);

		assertThat(call("POST", "/api/clusters/test/topics", "{\"name\":\"orders\",\"partitions\":1}").status())
			.isEqualTo(409);
		assertThat(call("POST", "/api/clusters/test/topics", "{\"name\":\"bad name\",\"partitions\":1}").status())
			.isEqualTo(400);

		Res cfg = call("GET", "/api/clusters/test/topics/orders/configs", null);
		boolean retention = false;
		for (JsonNode c : cfg.body()) {
			if (c.get("name").asString().equals("retention.ms")) {
				assertThat(c.get("value").asString()).isEqualTo("3600000");
				retention = true;
			}
		}
		assertThat(retention).isTrue();
	}

	@Test
	@Order(3)
	void producesAndBrowses() throws Exception {
		Res sent = call("POST", "/api/clusters/test/topics/orders/messages",
				"{\"key\":\"k-{{n}}\",\"value\":\"{\\\"n\\\":{{n}}}\",\"headers\":[{\"key\":\"src\",\"value\":\"test\"}],\"count\":30}");
		assertThat(sent.status()).isEqualTo(200);
		assertThat(sent.body().get("sent").asInt()).isEqualTo(30);

		Res latest = call("GET", "/api/clusters/test/topics/orders/messages?limit=5", null);
		assertThat(latest.body().get("messages").size()).isEqualTo(5);
		JsonNode first = latest.body().get("messages").get(0);
		assertThat(first.get("headers").get(0).get("value").asString()).isEqualTo("test");

		Res earliest = call("GET", "/api/clusters/test/topics/orders/messages?mode=earliest&limit=500", null);
		assertThat(earliest.body().get("messages").size()).isEqualTo(30);

		Res search = call("GET", "/api/clusters/test/topics/orders/messages?q=k-17&limit=50", null);
		assertThat(search.body().get("messages").size()).isEqualTo(1);
		assertThat(search.body().get("messages").get(0).get("key").asString()).isEqualTo("k-17");

		Res topic = call("GET", "/api/clusters/test/topics/orders", null);
		assertThat(topic.body().get("messages").asLong()).isEqualTo(30);
	}

	@Test
	@Order(4)
	void partitionsPurgeAndDelete() throws Exception {
		assertThat(call("POST", "/api/clusters/test/topics/orders/partitions", "{\"count\":2}").status()).isEqualTo(400);
		Res more = call("POST", "/api/clusters/test/topics/orders/partitions", "{\"count\":4}");
		assertThat(more.body().get("partitions").size()).isEqualTo(4);

		// Cleaning a broker that leads nothing keeps every record; cleaning the leader empties its partitions.
		Res none = call("POST", "/api/clusters/test/topics/orders/purge?broker=999", null);
		assertThat(none.body().get("messages").asLong()).isEqualTo(30);
		int leader = none.body().get("partitions").get(0).get("leader").asInt();
		Res cleaned = call("POST", "/api/clusters/test/topics/orders/purge?broker=" + leader, null);
		for (JsonNode p : cleaned.body().get("partitions")) {
			if (p.get("leader").asInt() == leader) {
				assertThat(p.get("earliest").asLong()).isEqualTo(p.get("latest").asLong());
			}
		}

		Res purged = call("POST", "/api/clusters/test/topics/orders/purge", null);
		assertThat(purged.body().get("messages").asLong()).isZero();

		assertThat(call("DELETE", "/api/clusters/test/topics/orders", null).status()).isEqualTo(204);
	}

	@Test
	@Order(5)
	void readOnlyClusterRefusesWrites() throws Exception {
		Res r = call("POST", "/api/clusters/ro/topics", "{\"name\":\"nope\",\"partitions\":1}");
		assertThat(r.status()).isEqualTo(403);
		assertThat(r.body().get("message").asString()).contains("read-only");
		assertThat(call("GET", "/api/clusters/ro/topics", null).status()).isEqualTo(200);
	}

	@Test
	@Order(6)
	void unknownThingsAre404() throws Exception {
		assertThat(call("GET", "/api/clusters/nope/topics", null).status()).isEqualTo(404);
		assertThat(call("GET", "/api/clusters/test/topics/missing", null).status()).isEqualTo(404);
	}

	@Test
	@Order(7)
	void addingAnUnreachableClusterFails() throws Exception {
		Res r = call("POST", "/api/clusters", "{\"name\":\"ghost\",\"bootstrapServers\":\"localhost:1\"}");
		assertThat(r.status()).isEqualTo(502);
		assertThat(r.body().get("message").asString()).contains("No Kafka broker answered at localhost:1");
	}

	@Test
	@Order(9)
	void addClusterChecksTheAddressFirst() throws Exception {
		Res bad = call("POST", "/api/clusters/test", "{\"bootstrapServers\":\"kafka-1\"}");
		assertThat(bad.status()).isEqualTo(400);
		assertThat(bad.body().get("message").asString()).contains("'kafka-1' is not host:port");

		Res ok = call("POST", "/api/clusters/test", "{\"bootstrapServers\":\" " + KAFKA.getBootstrapServers() + " \"}");
		assertThat(ok.status()).isEqualTo(200);
		assertThat(ok.body().get("brokers").size()).isEqualTo(1);
		assertThat(ok.body().get("clusterId").asString()).isNotBlank();

		Res sameServer = call("POST", "/api/clusters",
				"{\"name\":\"again\",\"bootstrapServers\":\"" + KAFKA.getBootstrapServers() + "\"}");
		assertThat(sameServer.status()).isEqualTo(409);
		assertThat(sameServer.body().get("message").asString()).contains("is already added, as '");

		Res sameName = call("POST", "/api/clusters", "{\"name\":\"TEST\",\"bootstrapServers\":\"localhost:2\"}");
		assertThat(sameName.status()).isEqualTo(409);
	}

	@Test
	@Order(10)
	void browsesATopicWithEmptyPartitions() throws Exception {
		call("POST", "/api/clusters/test/topics", "{\"name\":\"mostly-empty\",\"partitions\":3,\"replicationFactor\":1}");
		for (String mode : new String[] { "latest", "earliest", "timestamp&timestamp=0", "offset&offset=0" }) {
			Res none = call("GET", "/api/clusters/test/topics/mostly-empty/messages?mode=" + mode, null);
			assertThat(none.status()).as("empty topic, " + mode).isEqualTo(200);
			assertThat(none.body().get("messages").size()).isZero();
		}
		call("POST", "/api/clusters/test/topics/mostly-empty/messages", "{\"value\":\"first\",\"partition\":0}");
		for (String mode : new String[] { "latest", "earliest", "timestamp&timestamp=0", "offset&offset=0" }) {
			Res one = call("GET", "/api/clusters/test/topics/mostly-empty/messages?mode=" + mode, null);
			assertThat(one.status()).as("one message, " + mode + ": " + one.body()).isEqualTo(200);
			assertThat(one.body().get("messages").size()).as(mode).isEqualTo(1);
			assertThat(one.body().get("messages").get(0).get("value").asString()).isEqualTo("first");
		}
		Res p1 = call("GET", "/api/clusters/test/topics/mostly-empty/messages?partition=1", null);
		assertThat(p1.status()).isEqualTo(200);
		assertThat(p1.body().get("messages").size()).isZero();
	}

	@Test
	@Order(11)
	void namesTheProducersOfATopicFromTheirHeaders() throws Exception {
		call("POST", "/api/clusters/test/topics", "{\"name\":\"payments\",\"partitions\":2,\"replicationFactor\":1}");
		Res sent = call("POST", "/api/clusters/test/topics/payments/messages",
				"{\"value\":\"{{n}}\",\"headers\":[{\"key\":\"app\",\"value\":\"checkout\"}],\"count\":10}");
		assertThat(sent.status()).isEqualTo(200);

		Res producers = call("GET", "/api/clusters/test/topics/payments/producers", null);
		assertThat(producers.status()).isEqualTo(200);
		assertThat(producers.body().size()).isEqualTo(1);
		JsonNode p = producers.body().get(0);
		assertThat(p.get("name").asString()).isEqualTo("checkout");
		assertThat(p.get("nameSource").asString()).isEqualTo("header:app");
		long records = 0;
		for (JsonNode part : p.get("partitions")) {
			records += part.get("records").asLong();
		}
		assertThat(records).isEqualTo(10);

		Res none = call("GET", "/api/clusters/test/topics/mostly-empty/producers", null);
		assertThat(none.status()).isEqualTo(200);
	}
}
