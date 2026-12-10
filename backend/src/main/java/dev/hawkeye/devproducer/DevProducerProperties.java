package dev.hawkeye.devproducer;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * hawkeye.dev-producers.*: test producers that run inside Hawkeye, for development.
 *
 * @param enabled off by default: they write real records, without stopping, until told to.
 *                HAWKEYE_DEV_PRODUCERS=true (make backend and docker compose set it).
 * @param max     the most producers running at once
 * @param maxRate the most records per second one producer may send
 */
@ConfigurationProperties("hawkeye.dev-producers")
public record DevProducerProperties(@DefaultValue("false") boolean enabled, @DefaultValue("10") int max,
		@DefaultValue("1000") int maxRate) {
}
