package dev.hawkeye.producer;

import java.util.List;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/clusters/{id}/producers")
public class ProducerController {

	private final ProducerService producers;

	public ProducerController(ProducerService producers) {
		this.producers = producers;
	}

	@GetMapping
	public List<ProducerService.ProducerSummary> list(@PathVariable String id) {
		return producers.list(id);
	}
}
