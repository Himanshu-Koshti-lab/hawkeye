package dev.hawkeye.flow;

import java.util.List;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Live flow's chain: the topics a topic's records go on to through the apps that read it. */
@RestController
@RequestMapping("/api/clusters/{id}/topics/{topic}/downstream")
public class FlowChainController {

	private final FlowChainService chain;

	public FlowChainController(FlowChainService chain) {
		this.chain = chain;
	}

	@GetMapping
	public List<FlowChainService.Link> downstream(@PathVariable String id, @PathVariable String topic) {
		return chain.downstream(id, topic);
	}
}
