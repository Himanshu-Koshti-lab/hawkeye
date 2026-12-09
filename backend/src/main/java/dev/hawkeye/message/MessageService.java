package dev.hawkeye.message;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.springframework.stereotype.Service;

import dev.hawkeye.cluster.ClusterRegistry;
import dev.hawkeye.config.HawkeyeProperties;
import dev.hawkeye.web.HttpProblem;

@Service
public class MessageService {

	private final ClusterRegistry registry;
	private final HawkeyeProperties props;

	public MessageService(ClusterRegistry registry) {
		this.registry = registry;
		this.props = registry.settings();
	}

	// ---------------------------------------------------------------- produce

	public record HeaderIn(String key, String value) {
	}

	public record Sent(int partition, long offset, long timestamp) {
	}

	public record ProduceResult(int sent, List<Sent> records) {
	}

	/**
	 * Sends {@code count} records. With count > 1, "{{n}}" in the key, value or a header value becomes the record's
	 * number (1..count), handy for test data. Returns the first 50 records' partition and offset.
	 */
	public ProduceResult produce(String id, String topic, String key, String value, Integer partition,
			List<HeaderIn> headers, int count) {
		var producer = registry.producer(id);
		List<java.util.concurrent.Future<RecordMetadata>> futures = new ArrayList<>(count);
		for (int i = 1; i <= count; i++) {
			String n = String.valueOf(i);
			ProducerRecord<byte[], byte[]> rec = new ProducerRecord<>(topic, partition, null, bytes(fill(key, n)),
					bytes(fill(value, n)));
			if (headers != null) {
				for (HeaderIn h : headers) {
					if (h.key() != null && !h.key().isBlank()) {
						rec.headers().add(new RecordHeader(h.key().trim(), bytes(fill(h.value(), n))));
					}
				}
			}
			futures.add(producer.send(rec));
		}
		producer.flush();
		List<Sent> out = new ArrayList<>();
		for (var f : futures) {
			try {
				RecordMetadata m = f.get(props.apiTimeout().toMillis() + 5000, TimeUnit.MILLISECONDS);
				if (out.size() < 50) {
					out.add(new Sent(m.partition(), m.offset(), m.timestamp()));
				}
			}
			catch (ExecutionException e) {
				throw e.getCause() instanceof KafkaException k ? k : new KafkaException(e.getCause());
			}
			catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				throw new KafkaException("Interrupted", e);
			}
			catch (java.util.concurrent.TimeoutException e) {
				throw new org.apache.kafka.common.errors.TimeoutException("Send timed out");
			}
		}
		return new ProduceResult(count, out);
	}

	private static String fill(String s, String n) {
		return s == null ? null : s.replace("{{n}}", n);
	}

	private static byte[] bytes(String s) {
		return s == null ? null : s.getBytes(StandardCharsets.UTF_8);
	}

	// ---------------------------------------------------------------- browse

	public enum Mode {
		LATEST, EARLIEST, OFFSET, TIMESTAMP
	}

	/**
	 * @param scanned  records read (more than returned when searching)
	 * @param capped   the search stopped at hawkeye.max-scan per partition: older/newer records were not searched
	 */
	public record Page(List<Message> messages, int scanned, boolean capped) {
	}

	/**
	 * Reads up to {@code limit} records. LATEST: the newest, newest first. EARLIEST / OFFSET / TIMESTAMP: from that
	 * point on, oldest first. {@code partition} null reads every partition. {@code q} keeps records whose key, value
	 * or headers contain it (case ignored), searching up to hawkeye.max-scan records per partition.
	 */
	public Page browse(String id, String topic, Integer partition, Mode mode, Long offset, Long timestamp, int limit,
			String q) {
		int max = Math.max(1, Math.min(limit, props.maxMessages()));
		boolean search = q != null && !q.isBlank();
		int perPartition = search ? props.maxScan() : max;
		try (KafkaConsumer<byte[], byte[]> consumer = registry.consumer(id)) {
			List<TopicPartition> tps = partitions(consumer, topic, partition);
			// Offsets are looked up without assigning anything: only partitions with records to read get assigned
			// (below). An assigned partition without a position fails every poll with "Undefined offset with no
			// reset policy" (auto.offset.reset is none on purpose), paused or not.
			Map<TopicPartition, Long> begin = consumer.beginningOffsets(tps);
			Map<TopicPartition, Long> end = consumer.endOffsets(tps);
			Map<TopicPartition, Long> fromTime = mode == Mode.TIMESTAMP ? byTime(consumer, tps, timestamp) : Map.of();

			Map<TopicPartition, Long> starts = new HashMap<>();
			for (TopicPartition tp : tps) {
				long b = begin.get(tp), e = end.get(tp);
				long start = switch (mode) {
					case LATEST -> Math.max(b, e - perPartition);
					case EARLIEST -> b;
					case OFFSET -> {
						if (offset == null) {
							throw HttpProblem.badRequest("offset is required in OFFSET mode");
						}
						yield Math.max(b, Math.min(offset, e));
					}
					case TIMESTAMP -> fromTime.getOrDefault(tp, e);
				};
				if (start < e) {
					starts.put(tp, start);
				}
			}
			if (starts.isEmpty()) {
				return new Page(List.of(), 0, false); // nothing to read from here: empty, or past the end
			}
			Set<TopicPartition> active = new HashSet<>(starts.keySet());
			consumer.assign(active);
			starts.forEach(consumer::seek);

			List<Message> found = new ArrayList<>();
			Map<TopicPartition, Integer> read = new HashMap<>();
			int scanned = 0;
			boolean capped = false;
			long deadline = System.nanoTime() + props.pollTimeout().toNanos();
			while (!active.isEmpty() && System.nanoTime() < deadline) {
				ConsumerRecords<byte[], byte[]> batch = consumer.poll(Duration.ofMillis(200));
				for (ConsumerRecord<byte[], byte[]> r : batch) {
					TopicPartition tp = new TopicPartition(r.topic(), r.partition());
					if (!active.contains(tp) || r.offset() >= end.get(tp)) {
						continue;
					}
					scanned++;
					int n = read.merge(tp, 1, Integer::sum);
					Message m = Message.of(r);
					if (m.matches(search ? q.trim() : null)) {
						found.add(m);
					}
					if (n >= perPartition) {
						active.remove(tp);
						consumer.pause(List.of(tp));
						if (search && mode != Mode.LATEST) {
							capped = true;
						}
					}
				}
				// Done with a partition once its position reaches the end captured at the start (control records
				// of transactions take offsets too, so counting records alone would wait forever).
				for (TopicPartition tp : List.copyOf(active)) {
					if (consumer.position(tp) >= end.get(tp)) {
						active.remove(tp);
						consumer.pause(List.of(tp));
					}
				}
				if (!search && mode != Mode.LATEST && found.size() >= max * tps.size()) {
					break;
				}
			}
			if (search && mode == Mode.LATEST) {
				capped = tps.stream().anyMatch(tp -> end.get(tp) - begin.get(tp) > perPartition);
			}
			Comparator<Message> order = Comparator.comparingLong(Message::timestamp)
				.thenComparingInt(Message::partition)
				.thenComparingLong(Message::offset);
			found.sort(mode == Mode.LATEST ? order.reversed() : order);
			return new Page(found.size() > max ? List.copyOf(found.subList(0, max)) : found, scanned, capped);
		}
	}

	private static Map<TopicPartition, Long> byTime(KafkaConsumer<byte[], byte[]> consumer, List<TopicPartition> tps,
			Long timestamp) {
		if (timestamp == null) {
			throw HttpProblem.badRequest("timestamp is required in TIMESTAMP mode");
		}
		Map<TopicPartition, Long> query = new HashMap<>();
		tps.forEach(tp -> query.put(tp, timestamp));
		Map<TopicPartition, Long> out = new HashMap<>();
		consumer.offsetsForTimes(query).forEach((tp, ot) -> {
			if (ot != null) {
				out.put(tp, ((OffsetAndTimestamp) ot).offset());
			}
		});
		return out;
	}

	private static List<TopicPartition> partitions(KafkaConsumer<byte[], byte[]> consumer, String topic,
			Integer partition) {
		List<PartitionInfo> infos = consumer.partitionsFor(topic);
		if (infos == null || infos.isEmpty()) {
			throw new UnknownTopicOrPartitionException("No topic '" + topic + "'");
		}
		List<TopicPartition> tps = infos.stream()
			.map(p -> new TopicPartition(topic, p.partition()))
			.sorted(Comparator.comparingInt(TopicPartition::partition))
			.toList();
		if (partition == null) {
			return tps;
		}
		if (tps.stream().noneMatch(tp -> tp.partition() == partition)) {
			throw HttpProblem.notFound("'" + topic + "' has no partition " + partition);
		}
		return List.of(new TopicPartition(topic, partition));
	}

	// ---------------------------------------------------------------- live tail

	/**
	 * Reads new records as they arrive and hands each to {@code sink}, until {@code running} says stop.
	 * Runs on the caller's thread; the consumer never leaves it.
	 */
	public void tail(String id, String topic, Integer partition, java.util.function.BooleanSupplier running,
			Consumer<Message> sink, Runnable heartbeat) {
		try (KafkaConsumer<byte[], byte[]> consumer = registry.consumer(id)) {
			List<TopicPartition> tps = partitions(consumer, topic, partition);
			consumer.assign(tps);
			consumer.seekToEnd(tps);
			tps.forEach(consumer::position); // resolve "end" now, so records sent from here on are all seen
			long lastBeat = System.nanoTime();
			while (running.getAsBoolean()) {
				for (ConsumerRecord<byte[], byte[]> r : consumer.poll(Duration.ofMillis(500))) {
					sink.accept(Message.of(r));
				}
				if (System.nanoTime() - lastBeat > TimeUnit.SECONDS.toNanos(15)) {
					heartbeat.run();
					lastBeat = System.nanoTime();
				}
			}
		}
	}
}
