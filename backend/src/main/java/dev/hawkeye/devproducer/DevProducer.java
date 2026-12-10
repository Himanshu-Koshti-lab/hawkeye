package dev.hawkeye.devproducer;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.header.internals.RecordHeader;

/**
 * One test producer: sends records to one topic at a steady rate on its own (virtual) thread, from a key and value
 * template, until stopped. Counts what the brokers acknowledged. Stats are written by the sending thread and the
 * producer's callbacks and read by HTTP requests, all under this object's lock.
 */
public class DevProducer implements Runnable {

	public enum Status {
		STARTING, RUNNING, STOPPED, FAILED
	}

	/** Seconds of per-second throughput kept for the chart. */
	static final int HISTORY = 60;
	private static final int LATENCY_SAMPLES = 200;
	/** Sends are paced in slices of this many milliseconds. */
	private static final int TICK_MS = 100;
	/** Records waiting for an acknowledgement before the sender holds back (a slow or unreachable cluster). */
	private static final int MAX_IN_FLIGHT = 5_000;

	/** How a producer was asked to run; kept so a stopped one can be started again the same way. */
	public record Settings(String clusterId, String topic, int rate, String key, String value, Integer partition) {
	}

	private final String id;
	private final String clientId;
	private final Settings settings;
	private final Instant startedAt = Instant.now();
	private final KafkaProducer<byte[], byte[]> producer;
	private final AtomicBoolean running = new AtomicBoolean(true);
	private long n; // record number for {{n}}; only touched by the sending thread

	// ---- stats, guarded by this ----
	private Status status = Status.STARTING;
	private Instant stoppedAt;
	private long sent;
	private long inFlight;
	private long number; // the last record number used
	private long bytes;
	private long errors;
	private String lastError;
	private LastSent last;
	private final Map<Integer, long[]> partitions = new TreeMap<>(); // partition -> {sent, lastOffset}
	private final long[] bucketSecond = new long[HISTORY];
	private final long[] bucketCount = new long[HISTORY];
	private final long[] latency = new long[LATENCY_SAMPLES];
	private int latencyN;
	private int latencyAt;

	DevProducer(String id, String clientId, Settings settings, long firstNumber, KafkaProducer<byte[], byte[]> producer) {
		this.id = id;
		this.clientId = clientId;
		this.settings = settings;
		this.n = firstNumber - 1;
		this.number = n;
		this.producer = producer;
	}

	@Override
	public void run() {
		try (producer) {
			synchronized (this) {
				status = Status.RUNNING;
			}
			double perTick = settings.rate() * TICK_MS / 1000.0;
			double owed = 0;
			long next = System.nanoTime();
			while (running.get()) {
				owed += perTick;
				int now = (int) owed;
				owed -= now;
				for (int i = 0; i < now && running.get(); i++) {
					if (inFlight() >= MAX_IN_FLIGHT) {
						break; // the cluster is not keeping up: skip rather than queue without end
					}
					send();
				}
				next += TICK_MS * 1_000_000L;
				long sleep = (next - System.nanoTime()) / 1_000_000L;
				if (sleep > 0) {
					Thread.sleep(sleep);
				}
				else {
					next = System.nanoTime(); // fell behind (GC, slow sends): don't burst to catch up
				}
			}
			producer.flush();
			finish(Status.STOPPED, null);
		}
		catch (InterruptedException | InterruptException e) {
			finish(Status.STOPPED, null);
		}
		catch (KafkaException e) {
			finish(Status.FAILED, e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage());
		}
		catch (RuntimeException e) {
			finish(Status.FAILED, e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage());
		}
	}

	private void send() {
		n++;
		String key = settings.key() == null || settings.key().isEmpty() ? null : fill(settings.key(), n);
		String value = fill(settings.value(), n);
		byte[] k = key == null ? null : key.getBytes(StandardCharsets.UTF_8);
		byte[] v = value.getBytes(StandardCharsets.UTF_8);
		var rec = new ProducerRecord<>(settings.topic(), settings.partition(), null, k, v);
		rec.headers().add(new RecordHeader("source", clientId.getBytes(StandardCharsets.UTF_8)));
		long at = System.currentTimeMillis();
		synchronized (this) {
			inFlight++;
			number = n;
		}
		producer.send(rec, (meta, error) -> acked(meta, error, at, key, value, (k == null ? 0 : k.length) + v.length));
	}

	private synchronized void acked(RecordMetadata meta, Exception error, long at, String key, String value, int size) {
		inFlight--;
		if (error != null) {
			errors++;
			lastError = error.getMessage() == null ? error.getClass().getSimpleName() : error.getMessage();
			return;
		}
		sent++;
		bytes += size;
		long[] p = partitions.computeIfAbsent(meta.partition(), x -> new long[] { 0, -1 });
		p[0]++;
		p[1] = meta.offset();
		long now = System.currentTimeMillis();
		long sec = now / 1000;
		int i = (int) (sec % HISTORY);
		if (bucketSecond[i] != sec) {
			bucketSecond[i] = sec;
			bucketCount[i] = 0;
		}
		bucketCount[i]++;
		latency[latencyAt] = Math.max(0, now - at);
		latencyAt = (latencyAt + 1) % LATENCY_SAMPLES;
		latencyN = Math.min(latencyN + 1, LATENCY_SAMPLES);
		last = new LastSent(meta.partition(), meta.offset(), meta.timestamp(), key, value);
	}

	/** {{n}} the record's number, {{ts}} the time in epoch ms, {{uuid}} a random UUID. */
	static String fill(String template, long n) {
		if (template == null || template.indexOf("{{") < 0) {
			return template == null ? "" : template;
		}
		String s = template.replace("{{n}}", Long.toString(n)).replace("{{ts}}", Long.toString(System.currentTimeMillis()));
		while (s.contains("{{uuid}}")) {
			s = s.replaceFirst("\\{\\{uuid}}", UUID.randomUUID().toString());
		}
		return s;
	}

	/** Asks the producer to stop; records already sent are flushed first. */
	void stop() {
		running.set(false);
	}

	synchronized boolean active() {
		return status == Status.STARTING || status == Status.RUNNING;
	}

	private synchronized long inFlight() {
		return inFlight;
	}

	String id() {
		return id;
	}

	String clientId() {
		return clientId;
	}

	Settings settings() {
		return settings;
	}

	/** The next record number, so a restarted producer carries on where this one left off. */
	synchronized long nextNumber() {
		return number + 1;
	}

	synchronized Instant startedAt() {
		return startedAt;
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

	public record LastSent(int partition, long offset, long timestamp, String key, String value) {
	}

	public record PartitionStats(int partition, long sent, Long lastOffset) {
	}

	/**
	 * @param rate          records acknowledged per second over the last 5 full seconds
	 * @param targetRate    records per second asked for
	 * @param history       records acknowledged in each of the last 60 full seconds, oldest first
	 * @param historyEnd    epoch second just after the last history entry
	 * @param latencyAvgMs  send to acknowledgement (acks=all), over the last 200 records
	 */
	public record Snapshot(String id, String clusterId, String topic, String clientId, int targetRate, String key,
			String value, Integer partition, Status status, Instant startedAt, Instant stoppedAt, long sent,
			long inFlight, long bytes, double rate, long[] history, long historyEnd, List<PartitionStats> partitions,
			Long latencyAvgMs, Long latencyMaxMs, long errors, String lastError, LastSent last) {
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
		partitions.forEach((p, v) -> parts.add(new PartitionStats(p, v[0], v[1] < 0 ? null : v[1])));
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
		return new Snapshot(id, settings.clusterId(), settings.topic(), clientId, settings.rate(), settings.key(),
				settings.value(), settings.partition(), status, startedAt, stoppedAt, sent, inFlight, bytes,
				live ? recent / 5.0 : 0, history, nowSec, parts, avg, max, errors, lastError, last);
	}

}
