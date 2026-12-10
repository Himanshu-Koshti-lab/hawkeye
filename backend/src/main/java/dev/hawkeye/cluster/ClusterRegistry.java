package dev.hawkeye.cluster;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import dev.hawkeye.config.HawkeyeProperties;
import dev.hawkeye.web.HttpProblem;
import jakarta.annotation.PreDestroy;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

/**
 * The clusters Hawkeye knows, and one shared Admin client and Producer per cluster (both are thread-safe).
 * Consumers are not shared: each browse or live tail opens its own and closes it.
 */
@Component
public class ClusterRegistry {

	private static final Logger log = LoggerFactory.getLogger(ClusterRegistry.class);
	private static final String FILE = "clusters.json";

	private final HawkeyeProperties props;
	private final JsonMapper json;
	private final Map<String, Cluster> clusters = new ConcurrentHashMap<>();
	private final Map<String, Admin> admins = new ConcurrentHashMap<>();
	private final Map<String, KafkaProducer<byte[], byte[]>> producers = new ConcurrentHashMap<>();

	public ClusterRegistry(HawkeyeProperties props, JsonMapper json) {
		this.props = props;
		this.json = json;
		for (var seed : props.clusters()) {
			String id = seed.id() == null || seed.id().isBlank() ? slug(seed.name()) : seed.id();
			clusters.put(id, new Cluster(id, seed.name() == null ? id : seed.name(), seed.bootstrapServers(),
					seed.readOnly(), "config", seed.properties()));
		}
		for (var c : load()) {
			clusters.putIfAbsent(c.id(), c);
		}
	}

	public List<Cluster> all() {
		return clusters.values().stream()
			.sorted((a, b) -> a.source().equals(b.source()) ? a.name().compareToIgnoreCase(b.name())
					: a.source().equals("config") ? -1 : 1)
			.toList();
	}

	public Cluster get(String id) {
		Cluster c = clusters.get(id);
		if (c == null) {
			throw HttpProblem.notFound("No cluster '" + id + "'");
		}
		return c;
	}

	/** The cluster, if it accepts writes; else 403. */
	public Cluster writable(String id) {
		Cluster c = get(id);
		if (c.readOnly()) {
			throw HttpProblem.forbidden("Cluster '" + c.name() + "' is read-only");
		}
		return c;
	}

	public Cluster add(String name, String bootstrapServers, boolean readOnly) {
		String base = slug(name);
		String id = base;
		for (int i = 2; clusters.containsKey(id); i++) {
			id = base + "-" + i;
		}
		Cluster c = new Cluster(id, name.trim(), bootstrapServers.trim(), readOnly, "user", Map.of());
		clusters.put(id, c);
		save();
		return c;
	}

	public void remove(String id) {
		Cluster c = get(id);
		if (!"user".equals(c.source())) {
			throw HttpProblem.badRequest("'" + c.name() + "' comes from configuration: remove it there");
		}
		clusters.remove(id);
		close(id);
		save();
	}

	public Admin admin(String id) {
		Cluster c = get(id);
		return admins.computeIfAbsent(id, k -> Admin.create(adminConfig(c)));
	}

	public KafkaProducer<byte[], byte[]> producer(String id) {
		Cluster c = writable(id);
		return producers.computeIfAbsent(id, k -> {
			Properties p = base(c);
			p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
			p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
			p.put(ProducerConfig.ACKS_CONFIG, "all");
			p.put(ProducerConfig.CLIENT_ID_CONFIG, "hawkeye-producer");
			p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, (int) props.apiTimeout().toMillis());
			p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, (int) props.apiTimeout().toMillis() + 5000);
			p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) props.apiTimeout().toMillis());
			return new KafkaProducer<>(p);
		});
	}

	/**
	 * A producer of its own, for a development producer: its own client id, so it shows up as a separate client on
	 * the brokers, like an application instance would. The caller closes it.
	 */
	public KafkaProducer<byte[], byte[]> devProducer(String id, String clientId) {
		Properties p = base(writable(id));
		p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
		p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
		p.put(ProducerConfig.ACKS_CONFIG, "all");
		p.put(ProducerConfig.CLIENT_ID_CONFIG, clientId);
		p.put(ProducerConfig.LINGER_MS_CONFIG, 5);
		p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, (int) props.apiTimeout().toMillis());
		p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, (int) props.apiTimeout().toMillis() + 5000);
		p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) props.apiTimeout().toMillis());
		return new KafkaProducer<>(p);
	}

	/** A new consumer with no group: it reads by assigned partitions and commits nothing. The caller closes it. */
	public KafkaConsumer<byte[], byte[]> consumer(String id) {
		Properties p = base(get(id));
		p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
		p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
		p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
		p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
		p.put(ConsumerConfig.CLIENT_ID_CONFIG, "hawkeye-browser-" + UUID.randomUUID().toString().substring(0, 8));
		p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "500");
		p.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, (int) props.apiTimeout().toMillis());
		return new KafkaConsumer<>(p);
	}

	/**
	 * A consumer in a consumer group, for the development consumers: it subscribes, gets partitions assigned by the
	 * group and commits its offsets every second, like an application would. The caller closes it.
	 */
	public KafkaConsumer<byte[], byte[]> groupConsumer(String id, String groupId, String clientId, String offsetReset,
			int maxPollRecords) {
		Properties p = base(writable(id));
		p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
		p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
		p.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
		p.put(ConsumerConfig.CLIENT_ID_CONFIG, clientId);
		p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, offsetReset);
		p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
		p.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "1000");
		p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, String.valueOf(maxPollRecords));
		p.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, (int) props.apiTimeout().toMillis());
		return new KafkaConsumer<>(p);
	}

	/** A throwaway Admin with a short timeout, to check a cluster answers before it is added. */
	public Admin probe(String bootstrapServers, Duration timeout) {
		Properties p = new Properties();
		p.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
		p.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) timeout.toMillis());
		p.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, (int) timeout.toMillis());
		p.put(AdminClientConfig.CLIENT_ID_CONFIG, "hawkeye-probe");
		return Admin.create(p);
	}

	public HawkeyeProperties settings() {
		return props;
	}

	private Properties adminConfig(Cluster c) {
		Properties p = base(c);
		p.put(AdminClientConfig.CLIENT_ID_CONFIG, "hawkeye-admin");
		p.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) props.apiTimeout().toMillis());
		p.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, (int) props.apiTimeout().toMillis());
		return p;
	}

	private static Properties base(Cluster c) {
		Properties p = new Properties();
		p.putAll(c.properties());
		p.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, c.bootstrapServers());
		return p;
	}

	private void close(String id) {
		Admin a = admins.remove(id);
		if (a != null) {
			a.close(Duration.ofSeconds(2));
		}
		var p = producers.remove(id);
		if (p != null) {
			p.close(Duration.ofSeconds(2));
		}
	}

	@PreDestroy
	void shutdown() {
		new ArrayList<>(clusters.keySet()).forEach(this::close);
	}

	// ---- clusters added in the UI, kept in <dataDir>/clusters.json ----

	private Path file() {
		return props.dataDir().isBlank() ? null : Path.of(props.dataDir()).resolve(FILE);
	}

	private Collection<Cluster> load() {
		Path f = file();
		if (f == null || !Files.exists(f)) {
			return List.of();
		}
		try {
			List<Cluster> list = json.readValue(f.toFile(), new TypeReference<List<Cluster>>() {
			});
			return list.stream()
				.map(c -> new Cluster(c.id(), c.name(), c.bootstrapServers(), c.readOnly(), "user", c.properties()))
				.toList();
		}
		catch (RuntimeException e) {
			log.warn("Cannot read {}: starting without the clusters saved there", f, e);
			return List.of();
		}
	}

	private void save() {
		Path f = file();
		if (f == null) {
			return;
		}
		try {
			Files.createDirectories(f.getParent());
			var user = clusters.values().stream().filter(c -> "user".equals(c.source())).toList();
			Path tmp = f.resolveSibling(FILE + ".tmp");
			json.writerWithDefaultPrettyPrinter().writeValue(tmp.toFile(), user);
			Files.move(tmp, f, java.nio.file.StandardCopyOption.REPLACE_EXISTING,
					java.nio.file.StandardCopyOption.ATOMIC_MOVE);
		}
		catch (IOException | RuntimeException e) {
			log.warn("Cannot save clusters to {}: they last until restart", f, e);
		}
	}

	static String slug(String name) {
		String s = name == null ? "" : name.trim().toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9]+", "-").replaceAll("(^-|-$)", "");
		return s.isEmpty() ? "cluster" : s;
	}
}
