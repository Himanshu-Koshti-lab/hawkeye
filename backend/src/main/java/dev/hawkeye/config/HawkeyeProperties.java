package dev.hawkeye.config;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * hawkeye.* settings.
 *
 * @param clusters      clusters known at start-up (from configuration; they cannot be removed in the UI)
 * @param dataDir       where clusters added in the UI are saved (clusters.json); empty keeps them in memory only
 * @param maxMessages   the most messages one browse request returns
 * @param maxScan       the most records one browse request reads per partition while searching
 * @param apiTimeout    how long an admin call to a cluster may take
 * @param pollTimeout   how long a browse request reads before returning what it has
 */
@ConfigurationProperties("hawkeye")
public record HawkeyeProperties(
		@DefaultValue List<ClusterSeed> clusters,
		@DefaultValue("") String dataDir,
		@DefaultValue("500") int maxMessages,
		@DefaultValue("5000") int maxScan,
		@DefaultValue("15s") Duration apiTimeout,
		@DefaultValue("5s") Duration pollTimeout) {

	/**
	 * A cluster from configuration.
	 *
	 * @param properties extra Kafka client properties (security.protocol, sasl.*, ssl.*)
	 */
	public record ClusterSeed(String id, String name, String bootstrapServers, boolean readOnly,
			Map<String, String> properties) {
	}
}
