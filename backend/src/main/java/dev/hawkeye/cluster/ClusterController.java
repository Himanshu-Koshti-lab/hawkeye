package dev.hawkeye.cluster;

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
	private final ClusterProbe probe;

	public ClusterController(ClusterRegistry registry, BrokerService brokers, ClusterProbe probe) {
		this.registry = registry;
		this.brokers = brokers;
		this.probe = probe;
	}

	@GetMapping
	public List<Cluster.View> list() {
		return registry.all().stream().map(Cluster::view).toList();
	}

	public record NewCluster(@NotBlank @Size(max = 60) String name, @NotBlank @Size(max = 1000) String bootstrapServers,
			Boolean readOnly) {
	}

	public record TestRequest(@NotBlank @Size(max = 1000) String bootstrapServers) {
	}

	/** Checks an address without adding anything: the Add cluster dialog's "Test connection". */
	@PostMapping("/test")
	public ClusterProbe.Result test(@Valid @RequestBody TestRequest body) {
		return probe.test(body.bootstrapServers());
	}

	/**
	 * Adds a cluster after checking it answers and its advertised brokers are reachable, so a typo fails here and not
	 * later. 409 for a name or a server already used by another cluster.
	 */
	@PostMapping
	@ResponseStatus(HttpStatus.CREATED)
	public Cluster.View add(@Valid @RequestBody NewCluster body) {
		String name = body.name().trim();
		String servers = ClusterProbe.normalize(body.bootstrapServers());
		for (Cluster c : registry.all()) {
			if (c.name().equalsIgnoreCase(name)) {
				throw HttpProblem.conflict("There is a cluster named '" + c.name() + "' already");
			}
			for (String s : servers.split(",")) {
				if (List.of(c.bootstrapServers().split("\\s*,\\s*")).contains(s)) {
					throw HttpProblem.conflict(s + " is already added, as '" + c.name() + "'");
				}
			}
		}
		probe.test(servers);
		return registry.add(name, servers, Boolean.TRUE.equals(body.readOnly())).view();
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
