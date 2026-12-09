package dev.hawkeye;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class HawkeyeApplication {

	public static void main(String[] args) {
		SpringApplication.run(HawkeyeApplication.class, args);
	}
}
