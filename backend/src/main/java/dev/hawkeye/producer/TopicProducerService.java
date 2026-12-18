package dev.hawkeye.producer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeProducersResult;
import org.apache.kafka.clients.admin.ListTransactionsOptions;
import org.apache.kafka.clients.admin.ProducerState;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.admin.TransactionListing;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import dev.hawkeye.cluster.ClusterRegistry;
import dev.hawkeye.cluster.Kafka;

/**
 * The producers writing to one topic, for Live flow: each idempotent or transactional producer (the client default
 * since Kafka 3.0) by producer id, as the partition leaders know it, with how many records it sent per partition.
 * <p>
 * Brokers keep no client id, so a producer is named, when it can be, by:
 * <ol>
 * <li>its transactional.id, for a transactional producer;</li>
 * <li>a header on a record it wrote ({@code hawkeye.producer-name-headers}, e.g. {@code producer}, {@code app},
 * {@code service}, {@code source}): Hawkeye reads the last records of a partition and takes the one whose timestamp
 * is the producer's last write there.</li>
 * </ol>
 * Otherwise the UI shows it by producer id. Names are cached per producer id and epoch; a producer still unnamed is
 * looked at again every {@link #RETRY}.
 */
@Service
public class TopicProducerService {

	/** Producers that last wrote longer ago are left out (brokers keep their state for a day). */
	public static final Duration ACTIVE = Duration.ofMinutes(5);
	static final Duration RETRY = Duration.ofSeconds(15);
	/** Records read back per partition to find a producer's last write. */
	static final int LOOK_BACK = 50;

	/** @param records last sequence + 1 in its current epoch (restarts at 0 when the epoch is bumped) */
	public record Part(int partition, long records, long lastTimestamp) {
	}

	/**
	 * @param name       how it calls itself, or null when nothing says
	 * @param nameSource "transactional-id", or "header:&lt;key&gt;"; null with no name
	 */
	public record TopicProducer(long producerId, int epoch, boolean transactional, String name, String nameSource,
			long lastTimestamp, List<Part> partitions) {
	}

	record Name(String name, String source, long checkedAt) {
	}

	private final ClusterRegistry registry;
	private final List<String> nameHeaders;
	/** cluster|topic|producerId|epoch → name (name null: not found yet, retried after RETRY) */
	private final Map<String, Name> names = new ConcurrentHashMap<>();

	public TopicProducerService(ClusterRegistry registry,
			@Value("${hawkeye.producer-name-headers:producer,app,application,service,source,client-id,ers-producer}") List<String> nameHeaders) {
		this.registry = registry;
		this.nameHeaders = nameHeaders.stream().map(String::trim).filter(s -> !s.isEmpty()).toList();
	}

	public List<TopicProducer> list(String clusterId, String topic) {
		Admin admin = registry.admin(clusterId);
		TopicDescription d = Kafka.await(admin.describeTopics(List.of(topic)).allTopicNames()).get(topic);
		List<TopicPartition> tps = d.partitions()
			.stream()
			.filter(p -> p.leader() != null && !p.leader().isEmpty())
			.map(p -> new TopicPartition(topic, p.partition()))
			.toList();
		if (tps.isEmpty()) {
			return List.of();
		}
		DescribeProducersResult result = admin.describeProducers(tps);
		long since = System.currentTimeMillis() - ACTIVE.toMillis();

		record Seen(int partition, ProducerState s) {
		}
		Map<Long, List<Seen>> byId = new LinkedHashMap<>();
		for (TopicPartition tp : tps) {
			try {
				for (ProducerState s : Kafka.await(result.partitionResult(tp)).activeProducers()) {
					if (s.lastTimestamp() >= since) {
						byId.computeIfAbsent(s.producerId(), k -> new ArrayList<>()).add(new Seen(tp.partition(), s));
					}
				}
			}
			catch (RuntimeException e) {
				// leader moved or partition offline since the describe: skip it this time
			}
		}
		if (byId.isEmpty()) {
			return List.of();
		}

		Map<Long, String> txnIds = transactionalIds(admin, byId.entrySet()
			.stream()
			.filter(e -> e.getValue().stream().anyMatch(x -> x.s().coordinatorEpoch().isPresent()))
			.map(Map.Entry::getKey)
			.collect(Collectors.toSet()));

		List<TopicProducer> out = new ArrayList<>();
		Map<Long, Map<Integer, Long>> unnamed = new HashMap<>();
		long now = System.currentTimeMillis();
		for (var e : byId.entrySet()) {
			long id = e.getKey();
			List<Seen> seen = e.getValue();
			int epoch = seen.stream().mapToInt(x -> x.s().producerEpoch()).max().orElse(0);
			boolean txn = seen.stream().anyMatch(x -> x.s().coordinatorEpoch().isPresent());
			String key = clusterId + "|" + topic + "|" + id + "|" + epoch;
			Name n = names.get(key);
			if (txnIds.containsKey(id)) {
				n = new Name(txnIds.get(id), "transactional-id", now);
				names.put(key, n);
			}
			else if (n == null || (n.name() == null && now - n.checkedAt() >= RETRY.toMillis())) {
				unnamed.put(id, seen.stream().collect(Collectors.toMap(Seen::partition, x -> x.s().lastTimestamp())));
			}
			List<Part> parts = seen.stream()
				.map(x -> new Part(x.partition(), Math.max(0, (long) x.s().lastSequence() + 1), x.s().lastTimestamp()))
				.sorted(Comparator.comparingInt(Part::partition))
				.toList();
			out.add(new TopicProducer(id, epoch, txn, null, null, parts.stream().mapToLong(Part::lastTimestamp).max().orElse(0),
					parts));
		}

		if (!unnamed.isEmpty()) {
			Map<Long, Name> found = fromHeaders(clusterId, topic, unnamed, now);
			for (var p : out) {
				if (unnamed.containsKey(p.producerId())) {
					names.put(clusterId + "|" + topic + "|" + p.producerId() + "|" + p.epoch(),
							found.getOrDefault(p.producerId(), new Name(null, null, now)));
				}
			}
		}
		// Forget producers gone quiet, so the cache stays the size of what is writing.
		Set<String> live = out.stream()
			.map(p -> clusterId + "|" + topic + "|" + p.producerId() + "|" + p.epoch())
			.collect(Collectors.toSet());
		names.keySet().removeIf(k -> k.startsWith(clusterId + "|" + topic + "|") && !live.contains(k));

		return out.stream().map(p -> {
			Name n = names.get(clusterId + "|" + topic + "|" + p.producerId() + "|" + p.epoch());
			return n == null || n.name() == null ? p
					: new TopicProducer(p.producerId(), p.epoch(), p.transactional(), n.name(), n.source(), p.lastTimestamp(),
							p.partitions());
		}).sorted(Comparator.comparingLong(TopicProducer::lastTimestamp).reversed()).toList();
	}

	private static Map<Long, String> transactionalIds(Admin admin, Set<Long> ids) {
		if (ids.isEmpty()) {
			return Map.of();
		}
		try {
			return Kafka.await(admin.listTransactions(new ListTransactionsOptions().filterProducerIds(ids)).all())
				.stream()
				.collect(Collectors.toMap(TransactionListing::producerId, TransactionListing::transactionalId, (a, b) -> a));
		}
		catch (RuntimeException e) {
			return Map.of(); // no DESCRIBE on transactional ids: shown by producer id
		}
	}

	/**
	 * Reads the last {@link #LOOK_BACK} records of each partition the unnamed producers wrote to, and names a producer
	 * from the headers of the record written at its last timestamp there.
	 */
	private Map<Long, Name> fromHeaders(String clusterId, String topic, Map<Long, Map<Integer, Long>> unnamed, long now) {
		Map<Integer, List<ConsumerRecord<byte[], byte[]>>> tail = new HashMap<>();
		Set<Integer> partitions = unnamed.values().stream().flatMap(m -> m.keySet().stream()).collect(Collectors.toSet());
		try (KafkaConsumer<byte[], byte[]> consumer = registry.consumer(clusterId)) {
			List<TopicPartition> tps = partitions.stream().map(p -> new TopicPartition(topic, p)).toList();
			consumer.assign(tps);
			Map<TopicPartition, Long> end = consumer.endOffsets(tps);
			Map<TopicPartition, Long> begin = consumer.beginningOffsets(tps);
			Map<TopicPartition, Long> stop = new HashMap<>();
			for (TopicPartition tp : tps) {
				long from = Math.max(begin.getOrDefault(tp, 0L), end.getOrDefault(tp, 0L) - LOOK_BACK);
				consumer.seek(tp, from);
				stop.put(tp, end.getOrDefault(tp, 0L));
			}
			long deadline = System.currentTimeMillis() + 2000;
			Set<TopicPartition> open = new java.util.HashSet<>(tps);
			open.removeIf(tp -> stop.get(tp) <= begin.getOrDefault(tp, 0L));
			while (!open.isEmpty() && System.currentTimeMillis() < deadline) {
				for (var r : consumer.poll(Duration.ofMillis(300))) {
					TopicPartition tp = new TopicPartition(r.topic(), r.partition());
					if (r.offset() < stop.get(tp)) {
						tail.computeIfAbsent(r.partition(), k -> new ArrayList<>()).add(r);
					}
				}
				open.removeIf(tp -> consumer.position(tp) >= stop.get(tp));
			}
		}
		catch (RuntimeException e) {
			return Map.of(); // can't read the topic (ACLs): shown by producer id
		}

		Map<Long, Name> found = new HashMap<>();
		for (var e : unnamed.entrySet()) {
			Name n = nameFrom(e.getValue(), tail, nameHeaders, now);
			if (n != null) {
				found.put(e.getKey(), n);
			}
		}
		return found;
	}

	/** The first name header on a record written at the producer's last timestamp of a partition, or null. */
	static Name nameFrom(Map<Integer, Long> lastTimestamps, Map<Integer, List<ConsumerRecord<byte[], byte[]>>> tail,
			List<String> nameHeaders, long now) {
		for (var lt : lastTimestamps.entrySet()) {
			for (var r : tail.getOrDefault(lt.getKey(), List.of())) {
				if (r.timestamp() != lt.getValue()) {
					continue;
				}
				for (String key : nameHeaders) {
					Header h = r.headers().lastHeader(key);
					if (h != null && h.value() != null && h.value().length > 0) {
						return new Name(new String(h.value(), StandardCharsets.UTF_8), "header:" + key, now);
					}
				}
			}
		}
		return null;
	}
}
