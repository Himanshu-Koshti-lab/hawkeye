package dev.hawkeye.producer;

import java.util.List;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** The producers writing to one topic (Live flow), named when a transactional id or a header says who they are. */
@RestController
@RequestMapping("/api/clusters/{id}/topics/{topic}/producers")
public class TopicProducerController {

	private final TopicProducerService producers;

	public TopicProducerController(TopicProducerService producers) {
		this.producers = producers;
	}

	@GetMapping
	public List<TopicProducerService.TopicProducer> list(@PathVariable String id, @PathVariable String topic) {
		return producers.list(id, topic);
	}
}
