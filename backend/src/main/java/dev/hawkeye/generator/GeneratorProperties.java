package dev.hawkeye.generator;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * hawkeye.generator.*: Generate Events.
 *
 * @param enabled  on only where writing test records is fine (the kind dev overlay, local runs)
 * @param maxRate  the most events per second one stream may write
 */
@ConfigurationProperties("hawkeye.generator")
public record GeneratorProperties(@DefaultValue("false") boolean enabled, @DefaultValue("500") int maxRate) {
}
