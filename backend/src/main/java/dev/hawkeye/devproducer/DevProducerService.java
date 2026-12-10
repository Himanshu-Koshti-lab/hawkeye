package dev.hawkeye.devproducer;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

import dev.hawkeye.cluster.ClusterRegistry;
import dev.hawkeye.cluster.Kafka;
import dev.hawkeye.web.HttpProblem;
import jakarta.annotation.PreDestroy;

/** Starts, stops, restarts and lists the development producers. Nothing is kept across restarts of Hawkeye. */
@Service
public class DevProducerService {

	/** Stopped producers stay listed (with their final stats) until removed, up to this many. */
	private static final int KEEP_STOPPED = 30;

	private final DevProducerProperties props;
	private final ClusterRegistry registry;
	private final Map<String, DevProducer> producers = new ConcurrentHashMap<>();
	private final ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();
	/** Creation order, kept when one is started again, so lists don't reorder under the user's cursor. */
	private final Map<String, Long> order = new ConcurrentHashMap<>();
	private final java.util.concurrent.atomic.AtomicLong seq = new java.util.concurrent.atomic.AtomicLong();

	public DevProducerService(DevProducerProperties props, ClusterRegistry registry) {
		this.props = props;
		this.registry = registry;
	}

	public boolean enabled() {
		return props.enabled();
	}

	public int maxRate() {
		return props.maxRate();
	}

	public List<DevProducer.Snapshot> list() {
		return producers.values()
			.stream()
			.map(DevProducer::snapshot)
			.sorted(Comparator.comparing(x -> order.getOrDefault(x.id(), Long.MAX_VALUE)))
			.toList();
	}

	public synchronized DevProducer.Snapshot start(DevProducer.Settings s) {
		requireEnabled();
		if (s.rate() < 1 || s.rate() > props.maxRate()) {
			throw HttpProblem.badRequest("rate must be 1 to " + props.maxRate() + " records per second");
		}
		check(s);
		pruneStopped();
		String id = UUID.randomUUID().toString().substring(0, 8);
		return launch(id, "hawkeye-devp-" + id, s, 1);
	}

	/** Starts a stopped or failed producer again, with the same id, client id and settings; numbering carries on. */
	public synchronized DevProducer.Snapshot restart(String id) {
		requireEnabled();
		DevProducer old = get(id);
		if (old.active()) {
			return old.snapshot();
		}
		check(old.settings());
		return launch(id, old.clientId(), old.settings(), old.nextNumber());
	}

	private DevProducer.Snapshot launch(String id, String clientId, DevProducer.Settings s, long firstNumber) {
		long active = producers.values().stream().filter(DevProducer::active).count();
		if (active >= props.max()) {
			throw new HttpProblem(HttpStatus.TOO_MANY_REQUESTS, props.max() + " producers are running already: stop one first");
		}
		var p = new DevProducer(id, clientId, s, firstNumber, registry.devProducer(s.clusterId(), clientId));
		order.putIfAbsent(id, seq.incrementAndGet());
		producers.put(id, p);
		threads.submit(p);
		return p.snapshot();
	}

	/** The cluster must be writable and the topic (and partition, if one is given) must exist. */
	private void check(DevProducer.Settings s) {
		registry.writable(s.clusterId());
		var topics = Kafka.await(registry.admin(s.clusterId()).describeTopics(List.of(s.topic())).allTopicNames());
		int partitions = topics.get(s.topic()).partitions().size();
		if (s.partition() != null && (s.partition() < 0 || s.partition() >= partitions)) {
			throw HttpProblem.badRequest("'" + s.topic() + "' has partitions 0 to " + (partitions - 1));
		}
	}

	public void stop(String id) {
		get(id).stop();
	}

	/** Stops it if it is running, and forgets it. */
	public void remove(String id) {
		get(id).stop();
		producers.remove(id);
		order.remove(id);
	}

	private DevProducer get(String id) {
		DevProducer p = producers.get(id);
		if (p == null) {
			throw HttpProblem.notFound("No producer '" + id + "'");
		}
		return p;
	}

	private void requireEnabled() {
		if (!props.enabled()) {
			throw HttpProblem.forbidden("Development producers are off: start Hawkeye with HAWKEYE_DEV_PRODUCERS=true");
		}
	}

	private void pruneStopped() {
		var stopped = producers.values().stream().filter(p -> !p.active()).map(DevProducer::snapshot)
			.sorted(Comparator.comparing(DevProducer.Snapshot::startedAt)).toList();
		for (int i = 0; i < stopped.size() - KEEP_STOPPED + 1; i++) {
			producers.remove(stopped.get(i).id());
			order.remove(stopped.get(i).id());
		}
	}

	/** Stops every producer and lets them flush what they have sent. */
	@PreDestroy
	void shutdown() throws InterruptedException {
		producers.values().forEach(DevProducer::stop);
		threads.shutdown();
		threads.awaitTermination(10, TimeUnit.SECONDS);
	}
}
