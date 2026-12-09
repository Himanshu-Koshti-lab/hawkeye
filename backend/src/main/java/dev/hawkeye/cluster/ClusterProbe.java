package dev.hawkeye.cluster;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.errors.TimeoutException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

import dev.hawkeye.web.HttpProblem;

/**
 * Checks a cluster address before it is added: the format, that a broker answers, and that the addresses the brokers
 * advertise (where clients really connect) are reachable from Hawkeye. Failures come back as plain advice.
 */
@Component
public class ClusterProbe {

	static final Duration TIMEOUT = Duration.ofSeconds(8);
	private static final Pattern HOST_PORT = Pattern.compile("^(\\[[0-9a-fA-F:]+\\]|[a-zA-Z0-9._-]+):(\\d{1,5})$");

	private final ClusterRegistry registry;
	private final boolean inContainer = Files.exists(Path.of("/.dockerenv")) || System.getenv("KUBERNETES_SERVICE_HOST") != null;

	public ClusterProbe(ClusterRegistry registry) {
		this.registry = registry;
	}

	/** @param brokers host:port of every broker, as the brokers advertise them */
	public record Result(String bootstrapServers, String clusterId, List<String> brokers, Integer controllerId,
			int topics) {
	}

	/** "a:1, b:2 c:3" → "a:1,b:2,c:3"; 400 naming the entry that is not host:port. */
	public static String normalize(String servers) {
		List<String> out = new ArrayList<>();
		for (String s : servers.trim().split("[,\\s]+")) {
			if (s.isEmpty()) {
				continue;
			}
			var m = HOST_PORT.matcher(s);
			if (!m.matches()) {
				throw HttpProblem.badRequest("'" + s + "' is not host:port (for example kafka-1:9092)");
			}
			int port = Integer.parseInt(m.group(2));
			if (port < 1 || port > 65535) {
				throw HttpProblem.badRequest("'" + s + "': the port must be 1-65535");
			}
			if (!out.contains(s)) {
				out.add(s);
			}
		}
		if (out.isEmpty()) {
			throw HttpProblem.badRequest("Give at least one bootstrap server, host:port");
		}
		return String.join(",", out);
	}

	public Result test(String servers) {
		String normalized = normalize(servers);
		try (Admin admin = registry.probe(normalized, TIMEOUT)) {
			String clusterId;
			List<Node> nodes;
			Node controller;
			try {
				var dc = admin.describeCluster();
				clusterId = Kafka.await(dc.clusterId());
				nodes = new ArrayList<>(Kafka.await(dc.nodes()));
				controller = Kafka.await(dc.controller());
			}
			catch (TimeoutException e) {
				throw unreachable(normalized, "No Kafka broker answered at " + normalized + " within "
						+ TIMEOUT.toSeconds() + " s. Check the host and port, and that Kafka is running.");
			}
			catch (KafkaException e) {
				throw unreachable(normalized, "Could not talk to " + normalized + ": " + e.getMessage());
			}
			nodes.sort(Comparator.comparingInt(Node::id));
			List<String> advertised = nodes.stream().map(n -> n.host() + ":" + n.port()).toList();
			// The first answer comes from the bootstrap address; everything after goes to the advertised ones.
			int topics;
			try {
				topics = Kafka.await(admin.listTopics().names()).size();
			}
			catch (KafkaException e) {
				throw unreachable(normalized, "Reached " + normalized + ", but its brokers advertise "
						+ String.join(", ", advertised) + " and Hawkeye cannot connect there. Add the cluster by those "
						+ "addresses, or fix advertised.listeners on the brokers.");
			}
			return new Result(normalized, clusterId, advertised,
					controller == null || controller.isEmpty() ? null : controller.id(), topics);
		}
	}

	private HttpProblem unreachable(String servers, String message) {
		boolean local = List.of(servers.split(","))
			.stream()
			.map(s -> s.substring(0, s.lastIndexOf(':')).toLowerCase(Locale.ROOT))
			.anyMatch(h -> h.equals("localhost") || h.startsWith("127.") || h.equals("[::1]"));
		if (inContainer && local) {
			message += " Note: Hawkeye runs in a container, where localhost is the container itself. Use the broker's"
					+ " service name (for example kafka-1:9092) or host.docker.internal:<port>.";
		}
		return new HttpProblem(HttpStatus.BAD_GATEWAY, message);
	}
}
