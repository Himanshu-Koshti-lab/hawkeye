package dev.hawkeye.web;

import org.apache.kafka.clients.admin.ConfigEntry;

import jakarta.validation.constraints.NotBlank;

/**
 * One broker or topic config. Sensitive values (passwords) come back as null from Kafka and stay null.
 *
 * @param source where the value comes from: DYNAMIC_TOPIC_CONFIG, STATIC_BROKER_CONFIG, DEFAULT_CONFIG, ...
 */
public record ConfigItem(String name, String value, String source, boolean isDefault, boolean readOnly,
		boolean sensitive, String type, String documentation) {

	public static ConfigItem of(ConfigEntry e) {
		return new ConfigItem(e.name(), e.isSensitive() ? null : e.value(), e.source().name(), e.isDefault(),
				e.isReadOnly(), e.isSensitive(), e.type() == null ? null : e.type().name(), e.documentation());
	}

	/** A change: set {@code name} to {@code value}, or with value null go back to the default. */
	public record Change(@NotBlank String name, String value) {
	}
}
