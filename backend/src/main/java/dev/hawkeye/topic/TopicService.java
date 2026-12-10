package dev.hawkeye.topic;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.springframework.stereotype.Service;

import dev.hawkeye.cluster.ClusterRegistry;
import dev.hawkeye.cluster.Kafka;
import dev.hawkeye.web.ConfigItem;
import dev.hawkeye.web.HttpProblem;

@Service
public class TopicService {

	private final ClusterRegistry registry;

	public TopicService(ClusterRegistry registry) {
		this.registry = registry;
	}

	/**
	 * @param messages records currently held (latest offset - earliest offset, over all partitions); compacted
	 *                 topics hold fewer than this
	 */
	public record TopicSummary(String name, boolean internal, int partitions, int replicationFactor, long messages,
			int underReplicated, int offline) {
	}

	public record PartitionInfo(int partition, Integer leader, List<Integer> replicas, List<Integer> isr,
			long earliest, long latest) {
	}

	public record TopicDetail(String name, String topicId, boolean internal, int replicationFactor,
			List<PartitionInfo> partitions, long messages) {
	}

	public List<TopicSummary> list(String id, boolean includeInternal) {
		Admin admin = registry.admin(id);
		Set<String> names = Kafka.await(admin.listTopics(new ListTopicsOptions().listInternal(includeInternal)).names());
		if (names.isEmpty()) {
			return List.of();
		}
		Map<String, TopicDescription> topics = Kafka.await(admin.describeTopics(names).allTopicNames());
		Map<TopicPartition, long[]> offsets = offsets(admin, topics.values());
		return topics.values().stream().map(t -> {
			long messages = 0;
			int under = 0, offline = 0;
			for (TopicPartitionInfo p : t.partitions()) {
				long[] o = offsets.get(new TopicPartition(t.name(), p.partition()));
				if (o != null) {
					messages += o[1] - o[0];
				}
				if (p.isr().size() < p.replicas().size()) {
					under++;
				}
				if (p.leader() == null || p.leader().isEmpty()) {
					offline++;
				}
			}
			return new TopicSummary(t.name(), t.isInternal(), t.partitions().size(), replicationFactor(t), messages,
					under, offline);
		}).sorted(Comparator.comparing(TopicSummary::internal).thenComparing(TopicSummary::name)).toList();
	}

	public TopicDetail get(String id, String topic) {
		Admin admin = registry.admin(id);
		TopicDescription t = describe(admin, topic);
		Map<TopicPartition, long[]> offsets = offsets(admin, List.of(t));
		long total = 0;
		List<PartitionInfo> parts = new ArrayList<>();
		for (TopicPartitionInfo p : t.partitions()) {
			long[] o = offsets.getOrDefault(new TopicPartition(topic, p.partition()), new long[2]);
			total += o[1] - o[0];
			parts.add(new PartitionInfo(p.partition(), p.leader() == null || p.leader().isEmpty() ? null : p.leader().id(),
					ids(p.replicas()), ids(p.isr()), o[0], o[1]));
		}
		return new TopicDetail(t.name(), t.topicId() == null ? null : t.topicId().toString(), t.isInternal(),
				replicationFactor(t), parts, total);
	}

	public void create(String id, String name, int partitions, Short replicationFactor, Map<String, String> configs) {
		registry.writable(id);
		NewTopic t = new NewTopic(name, Optional.of(partitions),
				Optional.ofNullable(replicationFactor));
		if (configs != null && !configs.isEmpty()) {
			t.configs(configs.entrySet()
				.stream()
				.filter(e -> e.getValue() != null && !e.getValue().isBlank())
				.collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().trim())));
		}
		Kafka.await(registry.admin(id).createTopics(List.of(t)).all());
	}

	public void delete(String id, String topic) {
		registry.writable(id);
		Kafka.await(registry.admin(id).deleteTopics(List.of(topic)).all());
	}

	/** Partitions can only grow in Kafka; keys may land on other partitions afterwards. */
	public void addPartitions(String id, String topic, int total) {
		registry.writable(id);
		int now = describe(registry.admin(id), topic).partitions().size();
		if (total <= now) {
			throw HttpProblem.badRequest("'" + topic + "' has " + now + " partitions: the new count must be higher");
		}
		Kafka.await(registry.admin(id).createPartitions(Map.of(topic, NewPartitions.increaseTo(total))).all());
	}

	/**
	 * Deletes every record now in the topic (up to each partition's latest offset). The topic stays.
	 *
	 * @param leader null: every partition; otherwise only the partitions this broker leads. Records are deleted per
	 *               partition, so they go from the followers' copies on other brokers too.
	 */
	public void purge(String id, String topic, Integer leader) {
		registry.writable(id);
		Admin admin = registry.admin(id);
		TopicDescription t = describe(admin, topic);
		Set<Integer> led = t.partitions()
			.stream()
			.filter(p -> leader == null || (p.leader() != null && !p.leader().isEmpty() && p.leader().id() == leader))
			.map(TopicPartitionInfo::partition)
			.collect(Collectors.toSet());
		Map<TopicPartition, RecordsToDelete> del = new HashMap<>();
		offsets(admin, List.of(t)).forEach((tp, o) -> {
			if (o[1] > o[0] && led.contains(tp.partition())) {
				del.put(tp, RecordsToDelete.beforeOffset(o[1]));
			}
		});
		if (!del.isEmpty()) {
			Kafka.await(admin.deleteRecords(del).all());
		}
	}

	public List<ConfigItem> configs(String id, String topic) {
		ConfigResource r = new ConfigResource(ConfigResource.Type.TOPIC, topic);
		var config = Kafka.await(registry.admin(id).describeConfigs(List.of(r)).all()).get(r);
		return config.entries().stream().map(ConfigItem::of).sorted(Comparator.comparing(ConfigItem::name)).toList();
	}

	public void setConfig(String id, String topic, String name, String value) {
		registry.writable(id);
		ConfigResource r = new ConfigResource(ConfigResource.Type.TOPIC, topic);
		AlterConfigOp op = value == null
				? new AlterConfigOp(new ConfigEntry(name, null), AlterConfigOp.OpType.DELETE)
				: new AlterConfigOp(new ConfigEntry(name, value), AlterConfigOp.OpType.SET);
		Kafka.await(registry.admin(id).incrementalAlterConfigs(Map.of(r, List.of(op))).all());
	}

	static TopicDescription describe(Admin admin, String topic) {
		try {
			return Kafka.await(admin.describeTopics(List.of(topic)).allTopicNames()).get(topic);
		}
		catch (UnknownTopicOrPartitionException e) {
			throw HttpProblem.notFound("No topic '" + topic + "'");
		}
	}

	/** {earliest, latest} offsets of every partition of these topics, in two requests. */
	public static Map<TopicPartition, long[]> offsets(Admin admin, Iterable<TopicDescription> topics) {
		Map<TopicPartition, OffsetSpec> earliest = new HashMap<>();
		Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
		for (TopicDescription t : topics) {
			for (TopicPartitionInfo p : t.partitions()) {
				// A partition without a leader has no offsets to give; asking would fail the whole request.
				if (p.leader() == null || p.leader().isEmpty()) {
					continue;
				}
				TopicPartition tp = new TopicPartition(t.name(), p.partition());
				earliest.put(tp, OffsetSpec.earliest());
				latest.put(tp, OffsetSpec.latest());
			}
		}
		Map<TopicPartition, long[]> out = new HashMap<>();
		if (earliest.isEmpty()) {
			return out;
		}
		Map<TopicPartition, ListOffsetsResultInfo> e = Kafka.await(admin.listOffsets(earliest).all());
		Map<TopicPartition, ListOffsetsResultInfo> l = Kafka.await(admin.listOffsets(latest).all());
		e.forEach((tp, info) -> out.put(tp, new long[] { info.offset(), l.get(tp).offset() }));
		return out;
	}

	private static int replicationFactor(TopicDescription t) {
		return t.partitions().isEmpty() ? 0 : t.partitions().getFirst().replicas().size();
	}

	private static List<Integer> ids(List<Node> nodes) {
		return nodes.stream().map(Node::id).toList();
	}
}
