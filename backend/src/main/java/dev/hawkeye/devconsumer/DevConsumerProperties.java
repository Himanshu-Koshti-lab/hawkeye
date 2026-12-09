package dev.hawkeye.devconsumer;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * hawkeye.dev-consumers.*: test consumers that run inside Hawkeye, for development.
 *
 * @param enabled off by default: they join real consumer groups and commit offsets, which is not something to do by
 *                accident on a shared cluster. HAWKEYE_DEV_CONSUMERS=true (make backend and docker compose set it).
 * @param max     the most consumers running at once
 */
@ConfigurationProperties("hawkeye.dev-consumers")
public record DevConsumerProperties(@DefaultValue("false") boolean enabled, @DefaultValue("20") int max) {
}
