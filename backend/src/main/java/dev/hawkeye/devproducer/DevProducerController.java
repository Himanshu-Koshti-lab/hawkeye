package dev.hawkeye.devproducer;

import java.util.List;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

@RestController
@RequestMapping("/api/dev/producers")
public class DevProducerController {

	private static final String DEFAULT_KEY = "order-{{n}}";
	private static final String DEFAULT_VALUE = "{\"order\":{{n}},\"at\":{{ts}},\"source\":\"hawkeye-dev\"}";

	private final DevProducerService service;

	public DevProducerController(DevProducerService service) {
		this.service = service;
	}

	public record State(boolean enabled, int maxRate, List<DevProducer.Snapshot> producers) {
	}

	@GetMapping
	public State list() {
		return new State(service.enabled(), service.maxRate(), service.list());
	}

	/**
	 * @param rate      records per second
	 * @param key       key template ({{n}}, {{ts}}, {{uuid}}); empty sends no key (the sticky partitioner fills one partition at a time)
	 * @param value     value template; null uses a small JSON order
	 * @param partition fixed partition, or null to let the key choose
	 */
	public record Start(@NotBlank String clusterId, @NotBlank String topic, @Min(1) int rate,
			@Size(max = 1000) String key, @Size(max = 100_000) String value, @Min(0) Integer partition) {
	}

	@PostMapping
	@ResponseStatus(HttpStatus.CREATED)
	public DevProducer.Snapshot start(@Valid @RequestBody Start body) {
		return service.start(new DevProducer.Settings(body.clusterId(), body.topic(), body.rate(),
				body.key() == null ? DEFAULT_KEY : body.key(), body.value() == null ? DEFAULT_VALUE : body.value(),
				body.partition()));
	}

	@PostMapping("/{id}/start")
	public DevProducer.Snapshot restart(@PathVariable String id) {
		return service.restart(id);
	}

	@PostMapping("/{id}/stop")
	@ResponseStatus(HttpStatus.NO_CONTENT)
	public void stop(@PathVariable String id) {
		service.stop(id);
	}

	@DeleteMapping("/{id}")
	@ResponseStatus(HttpStatus.NO_CONTENT)
	public void remove(@PathVariable String id) {
		service.remove(id);
	}
}
