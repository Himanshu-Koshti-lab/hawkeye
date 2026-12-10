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
	/** Creation order, kept when one is started again, so lists don't reorder under the user's cursor. */
	private final Map<String, Long> order = new ConcurrentHashMap<>();
	private final java.util.concurrent.atomic.AtomicLong seq = new java.util.concurrent.atomic.AtomicLong();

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
			.sorted(Comparator.comparing(x -> order.getOrDefault(x.id(), Long.MAX_VALUE)))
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
		order.putIfAbsent(id, seq.incrementAndGet());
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

	/**
	 * Starts a stopped or failed consumer again: same id, client id, group and settings. It rejoins the group and
	 * carries on from the group's committed offsets.
	 */
	public synchronized DevConsumer.Snapshot restart(String id) {
		requireEnabled();
		DevConsumer old = get(id);
		if (old.active()) {
			return old.snapshot();
		}
		var s = old.snapshot();
		registry.writable(s.clusterId());
		long active = consumers.values().stream().filter(DevConsumer::active).count();
		if (active >= props.max()) {
			throw new HttpProblem(HttpStatus.TOO_MANY_REQUESTS,
					props.max() + " consumers are running already: stop one first");
		}
		var c = new DevConsumer(id, s.clusterId(), s.topic(), s.groupId(), s.clientId(), s.offsetReset(), s.delayMs(),
				registry.groupConsumer(s.clusterId(), s.groupId(), s.clientId(), s.offsetReset(),
						maxPollRecords(s.delayMs())));
		order.putIfAbsent(id, seq.incrementAndGet());
		consumers.put(id, c);
		threads.submit(c);
		return c.snapshot();
	}

	public void stop(String id) {
		get(id).stop();
	}

	/** Stops it if it is running, and forgets it. */
	public void remove(String id) {
		get(id).stop();
		consumers.remove(id);
		order.remove(id);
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
			order.remove(stopped.get(i).id());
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
