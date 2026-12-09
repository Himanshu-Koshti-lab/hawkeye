package dev.hawkeye.cluster;

import java.time.Duration;
import java.util.List;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.KafkaException;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import dev.hawkeye.broker.BrokerService;
import dev.hawkeye.web.HttpProblem;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

@RestController
@RequestMapping("/api/clusters")
public class ClusterController {

	private final ClusterRegistry registry;
	private final BrokerService brokers;

	public ClusterController(ClusterRegistry registry, BrokerService brokers) {
		this.registry = registry;
		this.brokers = brokers;
	}

	@GetMapping
	public List<Cluster.View> list() {
		return registry.all().stream().map(Cluster::view).toList();
	}

	public record NewCluster(@NotBlank @Size(max = 60) String name, @NotBlank @Size(max = 1000) String bootstrapServers,
			Boolean readOnly) {
	}

	/** Adds a cluster after checking it answers, so a typo in the address fails here and not later. */
	@PostMapping
	@ResponseStatus(HttpStatus.CREATED)
	public Cluster.View add(@Valid @RequestBody NewCluster body) {
		try (Admin probe = registry.probe(body.bootstrapServers().trim(), Duration.ofSeconds(8))) {
			Kafka.await(probe.describeCluster().clusterId());
		}
		catch (KafkaException e) {
			throw new HttpProblem(HttpStatus.BAD_GATEWAY,
					"Cannot reach " + body.bootstrapServers().trim() + ": " + e.getMessage());
		}
		return registry.add(body.name(), body.bootstrapServers(), Boolean.TRUE.equals(body.readOnly())).view();
	}

	@DeleteMapping("/{id}")
	@ResponseStatus(HttpStatus.NO_CONTENT)
	public void remove(@PathVariable String id) {
		registry.remove(id);
	}

	@GetMapping("/{id}/overview")
	public BrokerService.Overview overview(@PathVariable String id) {
		return brokers.overview(id);
	}
}
