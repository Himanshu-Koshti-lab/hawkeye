package dev.hawkeye.cluster;

import java.util.Map;

/**
 * A Kafka cluster Hawkeye connects to.
 *
 * @param source     "config" (application.yml / env, fixed) or "user" (added in the UI, removable)
 * @param readOnly   no writes: create, delete, produce, config changes are refused
 * @param properties extra Kafka client properties; never sent to the UI (they may hold passwords)
 */
public record Cluster(String id, String name, String bootstrapServers, boolean readOnly, String source,
		Map<String, String> properties) {

	public Cluster {
		properties = properties == null ? Map.of() : Map.copyOf(properties);
	}

	/** What the UI sees: no client properties. */
	public record View(String id, String name, String bootstrapServers, boolean readOnly, String source) {
	}

	public View view() {
		return new View(id, name, bootstrapServers, readOnly, source);
	}
}
