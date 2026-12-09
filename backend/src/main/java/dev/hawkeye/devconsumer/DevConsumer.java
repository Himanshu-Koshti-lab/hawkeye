package dev.hawkeye.devconsumer;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;

import dev.hawkeye.message.Message;

/**
 * One test consumer: a member of a consumer group reading one topic on its own (virtual) thread, counting what it
 * reads. Stats are written by that thread and read by HTTP requests, both under this object's lock.
 */
public class DevConsumer implements Runnable {

	public enum Status {
		STARTING, RUNNING, STOPPED, FAILED
	}

	/** Seconds of per-second throughput kept for the chart. */
	static final int HISTORY = 60;
	private static final int LATENCY_SAMPLES = 200;

	private final String id;
	private final String clusterId;
	private final String topic;
	private final String groupId;
	private final String clientId;
	private final String offsetReset;
	private final int delayMs;
	private final Instant startedAt = Instant.now();
	private final KafkaConsumer<byte[], byte[]> consumer;
	private final AtomicBoolean running = new AtomicBoolean(true);

	// ---- stats, guarded by this ----
	private Status status = Status.STARTING;
	private Instant stoppedAt;
	private long consumed;
	private long bytes;
	private int rebalances;
	private long errors;
	private String lastError;
	private Message last;
	private final Map<Integer, long[]> partitions = new TreeMap<>(); // partition -> {consumed, lastOffset, lag (-1 = unknown)}
	private final long[] bucketSecond = new long[HISTORY];
	private final long[] bucketCount = new long[HISTORY];
	private final long[] latency = new long[LATENCY_SAMPLES];
	private int latencyN;
	private int latencyAt;
	private long lagCheckedAt; // only touched by the consumer thread

	DevConsumer(String id, String clusterId, String topic, String groupId, String clientId, String offsetReset,
			int delayMs, KafkaConsumer<byte[], byte[]> consumer) {
		this.id = id;
		this.clusterId = clusterId;
		this.topic = topic;
		this.groupId = groupId;
		this.clientId = clientId;
		this.offsetReset = offsetReset;
		this.delayMs = delayMs;
		this.consumer = consumer;
	}

	@Override
	public void run() {
		try (consumer) {
			consumer.subscribe(List.of(topic), new ConsumerRebalanceListener() {
				@Override
				public void onPartitionsRevoked(Collection<TopicPartition> revoked) {
					synchronized (DevConsumer.this) {
						revoked.forEach(tp -> partitions.remove(tp.partition()));
					}
				}

				@Override
				public void onPartitionsAssigned(Collection<TopicPartition> assigned) {
					synchronized (DevConsumer.this) {
						rebalances++;
						assigned.forEach(tp -> partitions.putIfAbsent(tp.partition(), new long[] { 0, -1, -1 }));
					}
				}
			});
			synchronized (this) {
				status = Status.RUNNING;
			}
			while (running.get()) {
				for (ConsumerRecord<byte[], byte[]> r : consumer.poll(Duration.ofMillis(500))) {
					record(r);
					if (delayMs > 0) {
						Thread.sleep(delayMs); // a slow consumer, to watch lag grow
						if (!running.get()) {
							break;
						}
						updateLag(); // mid-batch too, so a slow consumer's lag is seen growing
					}
				}
				updateLag();
			}
			finish(Status.STOPPED, null);
		}
		catch (WakeupException | InterruptedException e) {
			finish(Status.STOPPED, null);
		}
		catch (RuntimeException e) {
			finish(Status.FAILED, e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage());
		}
	}

	/** Asks the consumer to stop; it leaves the group and commits on its way out. */
	void stop() {
		if (running.getAndSet(false)) {
			consumer.wakeup();
		}
	}

	boolean active() {
		synchronized (this) {
			return status == Status.STARTING || status == Status.RUNNING;
		}
	}

	String clusterId() {
		return clusterId;
	}

	String id() {
		return id;
	}

	private synchronized void finish(Status s, String error) {
		running.set(false);
		status = s;
		stoppedAt = Instant.now();
		if (error != null) {
			errors++;
			lastError = error;
		}
	}

	private synchronized void record(ConsumerRecord<byte[], byte[]> r) {
		consumed++;
		int size = (r.key() == null ? 0 : r.key().length) + (r.value() == null ? 0 : r.value().length);
		bytes += size;
		long[] p = partitions.computeIfAbsent(r.partition(), k -> new long[] { 0, -1, -1 });
		p[0]++;
		p[1] = r.offset();
		long now = System.currentTimeMillis();
		long sec = now / 1000;
		int i = (int) (sec % HISTORY);
		if (bucketSecond[i] != sec) {
			bucketSecond[i] = sec;
			bucketCount[i] = 0;
		}
		bucketCount[i]++;
		if (r.timestamp() > 0) {
			latency[latencyAt] = Math.max(0, now - r.timestamp());
			latencyAt = (latencyAt + 1) % LATENCY_SAMPLES;
			latencyN = Math.min(latencyN + 1, LATENCY_SAMPLES);
		}
		last = Message.of(r);
	}

	/**
	 * Lag per assigned partition = latest offset - next offset to process, at most once a second. The client's own
	 * currentLag() would be stale while a slow consumer works through a batch (it only learns the end at fetch time).
	 */
	private void updateLag() {
		long now = System.currentTimeMillis();
		if (now - lagCheckedAt < 1000) {
			return;
		}
		lagCheckedAt = now;
		var assigned = consumer.assignment();
		if (assigned.isEmpty()) {
			return;
		}
		Map<TopicPartition, Long> ends = consumer.endOffsets(assigned);
		Map<Integer, Long> lags = new TreeMap<>();
		for (TopicPartition tp : assigned) {
			long last;
			synchronized (this) {
				long[] p = partitions.get(tp.partition());
				last = p == null ? -1 : p[1];
			}
			long next = last >= 0 ? last + 1 : consumer.position(tp);
			Long end = ends.get(tp);
			lags.put(tp.partition(), end == null ? -1L : Math.max(0, end - next));
		}
		synchronized (this) {
			lags.forEach((part, lag) -> partitions.computeIfAbsent(part, k -> new long[] { 0, -1, -1 })[2] = lag);
		}
	}

	public record PartitionStats(int partition, long consumed, Long lastOffset, Long lag) {
	}

	/**
	 * @param rate          messages per second over the last 5 full seconds
	 * @param history       messages read in each of the last 60 full seconds, oldest first
	 * @param historyEnd    epoch second just after the last history entry
	 * @param lag           records waiting on the assigned partitions; null until the consumer knows
	 * @param latencyAvgMs  now minus the record's timestamp, over the last 200 records
	 */
	public record Snapshot(String id, String clusterId, String topic, String groupId, String clientId,
			String offsetReset, int delayMs, Status status, Instant startedAt, Instant stoppedAt, long consumed,
			long bytes, double rate, long[] history, long historyEnd, Long lag, List<PartitionStats> partitions,
			Long latencyAvgMs, Long latencyMaxMs, int rebalances, long errors, String lastError, Message last) {
	}

	public synchronized Snapshot snapshot() {
		long nowSec = System.currentTimeMillis() / 1000;
		long[] history = new long[HISTORY];
		for (int k = 0; k < HISTORY; k++) {
			long sec = nowSec - HISTORY + k; // full seconds only: the current one is still filling
			int i = (int) (sec % HISTORY);
			history[k] = bucketSecond[i] == sec ? bucketCount[i] : 0;
		}
		long recent = 0;
		for (int k = HISTORY - 5; k < HISTORY; k++) {
			recent += history[k];
		}
		boolean live = status == Status.RUNNING || status == Status.STARTING;
		List<PartitionStats> parts = new ArrayList<>();
		long lagSum = 0;
		boolean lagKnown = live && !partitions.isEmpty();
		for (var e : partitions.entrySet()) {
			long[] p = e.getValue();
			parts.add(new PartitionStats(e.getKey(), p[0], p[1] < 0 ? null : p[1], p[2] < 0 ? null : p[2]));
			if (p[2] < 0) {
				lagKnown = false;
			}
			else {
				lagSum += p[2];
			}
		}
		Long avg = null, max = null;
		if (latencyN > 0) {
			long sum = 0, m = 0;
			for (int k = 0; k < latencyN; k++) {
				sum += latency[k];
				m = Math.max(m, latency[k]);
			}
			avg = sum / latencyN;
			max = m;
		}
		return new Snapshot(id, clusterId, topic, groupId, clientId, offsetReset, delayMs, status, startedAt,
				stoppedAt, consumed, bytes, live ? recent / 5.0 : 0, history, nowSec, lagKnown ? lagSum : null,
				live ? parts : List.of(), avg, max, rebalances, errors, lastError, last);
	}
}
