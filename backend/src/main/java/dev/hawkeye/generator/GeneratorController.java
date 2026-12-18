package dev.hawkeye.generator;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Generate Events. Reading the status is open to every user; starting, stopping and sending need ADMIN. */
@RestController
@RequestMapping("/api/clusters/{id}/generator")
public class GeneratorController {

	public record StartRequest(String topic, String preset, int rate, int invalidPercent) {
	}

	public record StopRequest(String topic) {
	}

	public record SendRequest(String topic, String preset, String scenario, Integer count) {
	}

	private final GeneratorService service;

	public GeneratorController(GeneratorService service) {
		this.service = service;
	}

	@GetMapping
	public GeneratorService.Status status(@PathVariable String id) {
		return service.status(id);
	}

	@PostMapping("/start")
	public GeneratorService.Status start(@PathVariable String id, @RequestBody StartRequest r) {
		return service.start(id, r.topic(), r.preset(), r.rate(), r.invalidPercent());
	}

	@PostMapping("/stop")
	public GeneratorService.Status stop(@PathVariable String id, @RequestBody StopRequest r) {
		return service.stop(id, r.topic());
	}

	@PostMapping("/send")
	public GeneratorService.SendResult send(@PathVariable String id, @RequestBody SendRequest r) {
		return service.send(id, r.topic(), r.preset(), r.scenario(), r.count() == null ? 1 : r.count());
	}
}
