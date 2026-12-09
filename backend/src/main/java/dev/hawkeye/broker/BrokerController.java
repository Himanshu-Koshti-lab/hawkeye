package dev.hawkeye.broker;

import java.util.List;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import dev.hawkeye.web.ConfigItem;
import jakarta.validation.Valid;

@RestController
@RequestMapping("/api/clusters/{id}/brokers")
public class BrokerController {

	private final BrokerService brokers;

	public BrokerController(BrokerService brokers) {
		this.brokers = brokers;
	}

	@GetMapping("/{brokerId}/configs")
	public List<ConfigItem> configs(@PathVariable String id, @PathVariable int brokerId) {
		return brokers.configs(id, brokerId);
	}

	@PutMapping("/{brokerId}/configs")
	@ResponseStatus(HttpStatus.NO_CONTENT)
	public void setConfig(@PathVariable String id, @PathVariable int brokerId,
			@Valid @RequestBody ConfigItem.Change change) {
		brokers.setConfig(id, brokerId, change.name(), change.value());
	}
}
