package dev.hawkeye.devconsumer;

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
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

@RestController
@RequestMapping("/api/dev/consumers")
public class DevConsumerController {

	private final DevConsumerService service;

	public DevConsumerController(DevConsumerService service) {
		this.service = service;
	}

	public record State(boolean enabled, List<DevConsumer.Snapshot> consumers) {
	}

	@GetMapping
	public State list() {
		return new State(service.enabled(), service.list());
	}

	/**
	 * @param offsetReset where a group with no committed offsets starts: earliest or latest
	 * @param delayMs     sleep after each message, to act like a slow consumer
	 */
	public record Start(@NotBlank String clusterId, @NotBlank String topic,
			@NotBlank @Size(max = 200) @Pattern(regexp = "[a-zA-Z0-9._-]+", message = "letters, digits, '.', '_' and '-' only") String groupId,
			@Pattern(regexp = "earliest|latest", message = "earliest or latest") String offsetReset,
			@Min(0) @Max(10_000) Integer delayMs) {
	}

	@PostMapping
	@ResponseStatus(HttpStatus.CREATED)
	public DevConsumer.Snapshot start(@Valid @RequestBody Start body) {
		return service.start(body.clusterId(), body.topic(), body.groupId(),
				body.offsetReset() == null ? "earliest" : body.offsetReset(), body.delayMs() == null ? 0 : body.delayMs());
	}

	@PostMapping("/{id}/start")
	public DevConsumer.Snapshot restart(@PathVariable String id) {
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
