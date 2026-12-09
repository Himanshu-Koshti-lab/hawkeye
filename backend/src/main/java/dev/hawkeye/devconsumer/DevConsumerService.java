package dev.hawkeye.devconsumer;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

import dev.hawkeye.cluster.ClusterRegistry;
import dev.hawkeye.cluster.Kafka;
import dev.hawkeye.web.HttpProblem;
import jakarta.annotation.PreDestroy;

/** Starts, stops and lists the development consumers. Nothing is kept across restarts. */
@Service
public class DevConsumerService {

	/** Stopped consumers stay listed (with their final stats) until removed, up to this many. */
	private static final int KEEP_STOPPED = 30;

	private final DevConsumerProperties props;
	private final ClusterRegistry registry;
	private final Map<String, DevConsumer> consumers = new ConcurrentHashMap<>();
	private final ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();

	public DevConsumerService(DevConsumerProperties props, ClusterRegistry registry) {
		this.props = props;
		this.registry = registry;
	}

	public boolean enabled() {
		return props.enabled();
	}

	public List<DevConsumer.Snapshot> list() {
		return consumers.values()
			.stream()
			.map(DevConsumer::snapshot)
			.sorted(Comparator.comparing(DevConsumer.Snapshot::startedAt))
			.toList();
	}

	public synchronized DevConsumer.Snapshot start(String clusterId, String topic, String groupId, String offsetReset,
			int delayMs) {
		requireEnabled();
		registry.writable(clusterId); // a group consumer commits offsets: that is a write
		long active = consumers.values().stream().filter(DevConsumer::active).count();
		if (active >= props.max()) {
			throw new HttpProblem(HttpStatus.TOO_MANY_REQUESTS,
					props.max() + " consumers are running already: stop one first");
		}
		// Fails with 404 for a topic that does not exist (subscribing would just wait for it).
		var topics = Kafka.await(registry.admin(clusterId).listTopics().names());
		if (!topics.contains(topic)) {
			throw HttpProblem.notFound("No topic '" + topic + "'");
		}
		pruneStopped();
		String id = UUID.randomUUID().toString().substring(0, 8);
		String clientId = "hawkeye-dev-" + id;
		var c = new DevConsumer(id, clusterId, topic, groupId, clientId, offsetReset, delayMs,
				registry.groupConsumer(clusterId, groupId, clientId, offsetReset, maxPollRecords(delayMs)));
		consumers.put(id, c);
		threads.submit(c);
		return c.snapshot();
	}

	/**
	 * A slow consumer gets small batches: a batch must be done within max.poll.interval.ms (5 min), or the group
	 * drops the member. Capped to about 100 s of work per batch.
	 */
	static int maxPollRecords(int delayMs) {
		return delayMs <= 0 ? 200 : Math.max(1, Math.min(200, 100_000 / delayMs));
	}

	public void stop(String id) {
		get(id).stop();
	}

	/** Stops it if it is running, and forgets it. */
	public void remove(String id) {
		get(id).stop();
		consumers.remove(id);
	}

	private DevConsumer get(String id) {
		DevConsumer c = consumers.get(id);
		if (c == null) {
			throw HttpProblem.notFound("No consumer '" + id + "'");
		}
		return c;
	}

	private void requireEnabled() {
		if (!props.enabled()) {
			throw HttpProblem.forbidden("Development consumers are off: start Hawkeye with HAWKEYE_DEV_CONSUMERS=true");
		}
	}

	private void pruneStopped() {
		var stopped = consumers.values().stream().filter(c -> !c.active()).map(DevConsumer::snapshot)
			.sorted(Comparator.comparing(DevConsumer.Snapshot::startedAt)).toList();
		for (int i = 0; i < stopped.size() - KEEP_STOPPED + 1; i++) {
			consumers.remove(stopped.get(i).id());
		}
	}

	/**
	 * Stops every consumer and waits for them to leave their groups. Without the wait the JVM can exit first, and the
	 * group keeps the dead members until their session times out (45 s): new members get no partitions until then.
	 */
	@PreDestroy
	void shutdown() throws InterruptedException {
		consumers.values().forEach(DevConsumer::stop);
		threads.shutdown();
		threads.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS);
	}
}
