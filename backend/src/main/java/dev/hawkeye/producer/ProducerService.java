package dev.hawkeye.producer;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeProducersResult;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.ProducerState;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.TopicPartition;
import org.springframework.stereotype.Service;

import dev.hawkeye.cluster.ClusterRegistry;
import dev.hawkeye.cluster.Kafka;

/**
 * The producers writing to a cluster, as the partition leaders know them (Admin.describeProducers). Kafka only keeps
 * state for idempotent and transactional producers (the client default since Kafka 3.0), by producer id, until
 * producer.id.expiration.ms (1 day by default) after their last write. It has no client id: the broker never stores
 * one.
 */
@Service
public class ProducerService {

	private final ClusterRegistry registry;

	public ProducerService(ClusterRegistry registry) {
		this.registry = registry;
	}

	/**
	 * One partition a producer writes to.
	 * @param records       last sequence + 1: the records this producer epoch sent to the partition (sequences
	 *                      restart at 0 when the epoch is bumped and wrap at 2^31)
	 * @param txnStartOffset the first offset of its open transaction on this partition, if one is open
	 */
	public record ProducerPartition(String topic, int partition, int lastSequence, long records, long lastTimestamp,
			Long txnStartOffset) {
	}

	/** @param transactional it has written through a transaction coordinator (a transactional.id) */
	public record ProducerSummary(long producerId, int epoch, boolean transactional, boolean openTransaction,
			List<String> topics, long records, long lastTimestamp, List<ProducerPartition> partitions) {
	}

	public List<ProducerSummary> list(String id) {
		Admin admin = registry.admin(id);
		Set<String> names = Kafka.await(admin.listTopics(new ListTopicsOptions().listInternal(false)).names());
		if (names.isEmpty()) {
			return List.of();
		}
		Map<String, TopicDescription> topics = Kafka.await(admin.describeTopics(names).allTopicNames());
		List<TopicPartition> tps = new ArrayList<>();
		topics.values()
			.forEach(t -> t.partitions()
				.stream()
				.filter(p -> p.leader() != null && !p.leader().isEmpty())
				.forEach(p -> tps.add(new TopicPartition(t.name(), p.partition()))));
		if (tps.isEmpty()) {
			return List.of();
		}
		DescribeProducersResult result = admin.describeProducers(tps);

		record Seen(TopicPartition tp, ProducerState s) {
		}
		Map<Long, List<Seen>> byId = new LinkedHashMap<>();
		for (TopicPartition tp : tps) {
			try {
				for (ProducerState s : Kafka.await(result.partitionResult(tp)).activeProducers()) {
					byId.computeIfAbsent(s.producerId(), k -> new ArrayList<>()).add(new Seen(tp, s));
				}
			}
			catch (RuntimeException e) {
				// leader moved or partition offline since the describe: skip it this time
			}
		}

		return byId.entrySet().stream().map(e -> {
			List<Seen> seen = e.getValue();
			int epoch = seen.stream().mapToInt(x -> x.s().producerEpoch()).max().orElse(0);
			boolean txn = seen.stream().anyMatch(x -> x.s().coordinatorEpoch().isPresent());
			Set<String> topicNames = new TreeSet<>();
			List<ProducerPartition> parts = seen.stream().map(x -> {
				topicNames.add(x.tp().topic());
				var off = x.s().currentTransactionStartOffset();
				return new ProducerPartition(x.tp().topic(), x.tp().partition(), x.s().lastSequence(),
						Math.max(0, (long) x.s().lastSequence() + 1), x.s().lastTimestamp(),
						off.isPresent() ? off.getAsLong() : null);
			})
				.sorted(Comparator.comparing(ProducerPartition::topic).thenComparingInt(ProducerPartition::partition))
				.toList();
			return new ProducerSummary(e.getKey(), epoch, txn, parts.stream().anyMatch(p -> p.txnStartOffset() != null),
					List.copyOf(topicNames), parts.stream().mapToLong(ProducerPartition::records).sum(),
					parts.stream().mapToLong(ProducerPartition::lastTimestamp).max().orElse(0), parts);
		}).sorted(Comparator.comparingLong(ProducerSummary::lastTimestamp).reversed()).toList();
	}
}
