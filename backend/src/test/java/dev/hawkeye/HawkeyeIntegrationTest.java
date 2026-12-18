package dev.hawkeye;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.CookieManager;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.KeyFactory;
import java.security.spec.MGF1ParameterSpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;

import javax.crypto.Cipher;
import javax.crypto.spec.OAEPParameterSpec;
import javax.crypto.spec.PSource;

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
import org.testcontainers.postgresql.PostgreSQLContainer;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * The HTTP API against a real single-broker Kafka and PostgreSQL (Docker): sign-in and roles, topics, produce,
 * browse, search, groups, read-only. Calls are made as the seeded ADMIN unless a test signs in as someone else.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class HawkeyeIntegrationTest {

	@Container
	static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.2.0");

	@Container
	static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17-alpine");

	static final String ADMIN_PASSWORD = "admin-test-password";
	static final String VIEWER_PASSWORD = "viewer-test-password";

	@DynamicPropertySource
	static void kafka(DynamicPropertyRegistry r) {
		r.add("spring.datasource.url", POSTGRES::getJdbcUrl);
		r.add("spring.datasource.username", POSTGRES::getUsername);
		r.add("spring.datasource.password", POSTGRES::getPassword);
		r.add("hawkeye.security.users[0].username", () -> "admin");
		r.add("hawkeye.security.users[0].password", () -> ADMIN_PASSWORD);
		r.add("hawkeye.security.users[0].roles", () -> "ADMIN");
		r.add("hawkeye.security.users[1].username", () -> "viewer");
		r.add("hawkeye.security.users[1].password", () -> VIEWER_PASSWORD);
		r.add("hawkeye.security.users[1].roles", () -> "VIEWER");
		// JUnit makes a new instance (and a new sign-in) per test: keep the per-address limit out of the way.
		r.add("hawkeye.security.rate-limit-attempts", () -> "1000");
		r.add("hawkeye.data-dir", () -> "");
		r.add("hawkeye.generator.enabled", () -> "true");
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

	record Res(int status, JsonNode body) {
	}

	/** A browser: its own cookies (the session) and the CSRF token Spring Security wants on writes. */
	final class Session {
		final HttpClient http = HttpClient.newBuilder()
			.cookieHandler(new CookieManager())
			.connectTimeout(Duration.ofSeconds(5))
			.build();
		String csrfHeader;
		String csrfToken;

		Res call(String method, String path, String body) throws Exception {
			return send(method, path, "application/json",
					body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
		}

		Res send(String method, String path, String contentType, HttpRequest.BodyPublisher body) throws Exception {
			var req = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
				.timeout(Duration.ofSeconds(30))
				.header("Content-Type", contentType)
				.method(method, body);
			if (csrfToken != null) {
				req.header(csrfHeader, csrfToken);
			}
			var res = http.send(req.build(), HttpResponse.BodyHandlers.ofString());
			return new Res(res.statusCode(), res.body().isEmpty() ? null : json.readTree(res.body()));
		}

		void csrf() throws Exception {
			JsonNode t = call("GET", "/api/auth/csrf", null).body();
			csrfHeader = t.get("headerName").asString();
			csrfToken = t.get("token").asString();
		}

		/** The encrypted sign-in, as the browser does it: challenge, RSA-OAEP(nonce + "\n" + password), form post. */
		int login(String username, String password) throws Exception {
			csrf();
			JsonNode ch = call("GET", "/api/auth/challenge", null).body();
			var key = KeyFactory.getInstance("RSA")
				.generatePublic(new X509EncodedKeySpec(Base64.getDecoder().decode(ch.get("publicKey").asString())));
			Cipher cipher = Cipher.getInstance("RSA/ECB/OAEPPadding");
			cipher.init(Cipher.ENCRYPT_MODE, key,
					new OAEPParameterSpec("SHA-256", "MGF1", MGF1ParameterSpec.SHA256, PSource.PSpecified.DEFAULT));
			String credential = Base64.getEncoder()
				.encodeToString(cipher.doFinal((ch.get("nonce").asString() + "\n" + password).getBytes(StandardCharsets.UTF_8)));
			String form = "username=" + URLEncoder.encode(username, StandardCharsets.UTF_8) + "&credential="
					+ URLEncoder.encode(credential, StandardCharsets.UTF_8);
			int status = send("POST", "/api/auth/login", "application/x-www-form-urlencoded",
					HttpRequest.BodyPublishers.ofString(form)).status();
			csrf(); // a new session id and token after signing in
			return status;
		}
	}

	private Session admin;

	private Res call(String method, String path, String body) throws Exception {
		if (admin == null) {
			admin = new Session();
			assertThat(admin.login("admin", ADMIN_PASSWORD)).isEqualTo(204);
		}
		return admin.call(method, path, body);
	}

	@Test
	@Order(0)
	void signInAndRoles() throws Exception {
		Session anonymous = new Session();
		assertThat(anonymous.call("GET", "/api/clusters", null).status()).isEqualTo(401);

		Session wrong = new Session();
		assertThat(wrong.login("viewer", "not-the-password")).isEqualTo(401);

		Session viewer = new Session();
		assertThat(viewer.login("viewer", VIEWER_PASSWORD)).isEqualTo(204);
		Res me = viewer.call("GET", "/api/auth/me", null);
		assertThat(me.body().get("username").asString()).isEqualTo("viewer");
		assertThat(me.body().get("admin").asBoolean()).isFalse();
		assertThat(viewer.call("GET", "/api/clusters", null).status()).isEqualTo(200);
		// Viewers read; every change is ADMIN-only.
		assertThat(viewer.call("POST", "/api/clusters/test/topics",
				"{\"name\":\"viewer-topic\",\"partitions\":1,\"replicationFactor\":1}").status()).isEqualTo(403);

		Res adminMe = call("GET", "/api/auth/me", null);
		assertThat(adminMe.body().get("admin").asBoolean()).isTrue();

		// A plain-text password is refused outright.
		Session plain = new Session();
		plain.csrf();
		assertThat(plain.send("POST", "/api/auth/login", "application/x-www-form-urlencoded",
				HttpRequest.BodyPublishers.ofString("username=admin&password=" + ADMIN_PASSWORD)).status()).isEqualTo(400);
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

	@Test
	@Order(12)
	void generatesEvents() throws Exception {
		assertThat(call("POST", "/api/clusters/test/topics", "{\"name\":\"swipes\",\"partitions\":3,\"replicationFactor\":1}")
			.status()).isEqualTo(201);

		Res status = call("GET", "/api/clusters/test/generator", null);
		assertThat(status.body().get("enabled").asBoolean()).isTrue();
		JsonNode preset = status.body().get("presets").get(0);
		assertThat(preset.get("id").asString()).isEqualTo("card-swipe");
		assertThat(preset.get("scenarios").size()).isEqualTo(13);

		// One of every scenario.
		int scenarios = 0;
		for (JsonNode s : preset.get("scenarios")) {
			Res sent = call("POST", "/api/clusters/test/generator/send", "{\"topic\":\"swipes\",\"preset\":\"card-swipe\",\"scenario\":\""
					+ s.get("id").asString() + "\",\"count\":2}");
			assertThat(sent.status()).isEqualTo(200);
			assertThat(sent.body().get("sent").asInt()).isEqualTo(2);
			scenarios++;
		}
		Res browse = call("GET", "/api/clusters/test/topics/swipes/messages?mode=earliest&limit=500", null);
		assertThat(browse.body().get("messages").size()).isEqualTo(scenarios * 2);
		JsonNode first = browse.body().get("messages").get(0);
		assertThat(first.get("headers").get(0).get("key").asString()).isEqualTo("producer");
		assertThat(first.get("headers").get(0).get("value").asString()).isEqualTo("hawkeye-generator");

		assertThat(call("POST", "/api/clusters/test/generator/send",
				"{\"topic\":\"swipes\",\"preset\":\"card-swipe\",\"scenario\":\"NOPE\"}").status()).isEqualTo(400);
		assertThat(call("POST", "/api/clusters/test/generator/send",
				"{\"topic\":\"swipes\",\"preset\":\"nope\",\"scenario\":\"VALID\"}").status()).isEqualTo(400);

		// A stream: runs on the server until stopped; one per topic.
		Res started = call("POST", "/api/clusters/test/generator/start",
				"{\"topic\":\"swipes\",\"preset\":\"card-swipe\",\"rate\":100,\"invalidPercent\":30}");
		assertThat(started.status()).isEqualTo(200);
		assertThat(started.body().get("streams").size()).isEqualTo(1);
		long sent = 0;
		for (int i = 0; i < 50 && sent < 20; i++) {
			Thread.sleep(100);
			sent = call("GET", "/api/clusters/test/generator", null).body().get("streams").get(0).get("sent").asLong();
		}
		assertThat(sent).isGreaterThanOrEqualTo(20);
		assertThat(call("POST", "/api/clusters/test/generator/start",
				"{\"topic\":\"swipes\",\"preset\":\"card-swipe\",\"rate\":100000,\"invalidPercent\":0}").status()).isEqualTo(400);
		Res stopped = call("POST", "/api/clusters/test/generator/stop", "{\"topic\":\"swipes\"}");
		assertThat(stopped.body().get("streams").size()).isZero();

		// Viewers see the status, not the buttons; read-only clusters refuse.
		Session viewer = new Session();
		assertThat(viewer.login("viewer", VIEWER_PASSWORD)).isEqualTo(204);
		assertThat(viewer.call("GET", "/api/clusters/test/generator", null).status()).isEqualTo(200);
		assertThat(viewer.call("POST", "/api/clusters/test/generator/send",
				"{\"topic\":\"swipes\",\"preset\":\"card-swipe\",\"scenario\":\"VALID\"}").status()).isEqualTo(403);
		assertThat(call("POST", "/api/clusters/ro/generator/send",
				"{\"topic\":\"swipes\",\"preset\":\"card-swipe\",\"scenario\":\"VALID\"}").status()).isEqualTo(403);
	}
}
