package dev.hawkeye.group;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec;
import org.apache.kafka.clients.admin.ListGroupsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.springframework.stereotype.Service;

import dev.hawkeye.cluster.ClusterRegistry;
import dev.hawkeye.cluster.Kafka;
import dev.hawkeye.web.HttpProblem;

/** Consumer groups: their state, members and how far behind each one is (lag = latest offset - committed). */
@Service
public class GroupService {

	private final ClusterRegistry registry;

	public GroupService(ClusterRegistry registry) {
		this.registry = registry;
	}

	public record PartitionLag(String topic, int partition, long committed, Long latest, Long lag, String member) {
	}

	public record Member(String memberId, String clientId, String host, List<String> partitions) {
	}

	/** @param consumers the active members, so the list shows each group with its consumers */
	public record GroupSummary(String groupId, String state, String type, int members, List<String> topics,
			long lag, List<Member> consumers) {
	}

	public record GroupDetail(String groupId, String state, String type, String assignor, Integer coordinator,
			List<Member> members, List<PartitionLag> partitions, long lag) {
	}

	/** One group's lag on one topic (for the topic's Consumers tab). */
	public record GroupLag(String groupId, String state, int members, long lag, List<PartitionLag> partitions) {
	}

	public List<GroupSummary> list(String id) {
		Admin admin = registry.admin(id);
		List<String> ids = groupIds(admin);
		if (ids.isEmpty()) {
			return List.of();
		}
		Map<String, ConsumerGroupDescription> desc = Kafka.await(admin.describeConsumerGroups(ids).all());
		Map<String, Map<TopicPartition, OffsetAndMetadata>> committed = committed(admin, ids);
		Map<TopicPartition, Long> latest = latest(admin, committed.values().stream()
			.flatMap(m -> m.keySet().stream())
			.collect(Collectors.toSet()));
		return ids.stream().map(g -> {
			ConsumerGroupDescription d = desc.get(g);
			var offsets = committed.getOrDefault(g, Map.of());
			Set<String> topics = new TreeSet<>();
			offsets.keySet().forEach(tp -> topics.add(tp.topic()));
			if (d != null) {
				d.members().forEach(m -> m.assignment().topicPartitions().forEach(tp -> topics.add(tp.topic())));
			}
			return new GroupSummary(g, d == null ? "UNKNOWN" : d.groupState().name(),
					d == null ? null : d.type().name(), d == null ? 0 : d.members().size(), List.copyOf(topics),
					totalLag(offsets, latest), d == null ? List.of() : members(d));
		}).sorted(Comparator.comparing(GroupSummary::groupId)).toList();
	}

	public GroupDetail get(String id, String groupId) {
		Admin admin = registry.admin(id);
		ConsumerGroupDescription d = Kafka.await(admin.describeConsumerGroups(List.of(groupId)).all()).get(groupId);
		if (d == null) {
			throw HttpProblem.notFound("No consumer group '" + groupId + "'");
		}
		var offsets = committed(admin, List.of(groupId)).getOrDefault(groupId, Map.of());
		Map<TopicPartition, String> owner = new HashMap<>();
		d.members().forEach(m -> m.assignment().topicPartitions().forEach(tp -> owner.put(tp, m.clientId())));
		List<Member> members = members(d);
		Map<TopicPartition, Long> latest = latest(admin, offsets.keySet());
		List<PartitionLag> parts = lags(offsets, latest, owner, null);
		return new GroupDetail(groupId, d.groupState().name(), d.type().name(), d.partitionAssignor(),
				d.coordinator() == null ? null : d.coordinator().id(), members, parts, totalLag(offsets, latest));
	}

	public List<GroupLag> forTopic(String id, String topic) {
		Admin admin = registry.admin(id);
		List<String> ids = groupIds(admin);
		if (ids.isEmpty()) {
			return List.of();
		}
		Map<String, Map<TopicPartition, OffsetAndMetadata>> committed = committed(admin, ids);
		List<String> using = ids.stream()
			.filter(g -> committed.getOrDefault(g, Map.of()).keySet().stream().anyMatch(tp -> tp.topic().equals(topic)))
			.toList();
		if (using.isEmpty()) {
			return List.of();
		}
		Map<String, ConsumerGroupDescription> desc = Kafka.await(admin.describeConsumerGroups(using).all());
		Set<TopicPartition> tps = using.stream()
			.flatMap(g -> committed.get(g).keySet().stream())
			.filter(tp -> tp.topic().equals(topic))
			.collect(Collectors.toSet());
		Map<TopicPartition, Long> latest = latest(admin, tps);
		return using.stream().map(g -> {
			var offsets = committed.get(g);
			ConsumerGroupDescription d = desc.get(g);
			Map<TopicPartition, String> owner = new HashMap<>();
			if (d != null) {
				d.members().forEach(m -> m.assignment().topicPartitions().forEach(tp -> owner.put(tp, m.clientId())));
			}
			List<PartitionLag> parts = lags(offsets, latest, owner, topic);
			long lag = parts.stream().mapToLong(p -> p.lag() == null ? 0 : p.lag()).sum();
			return new GroupLag(g, d == null ? "UNKNOWN" : d.groupState().name(), d == null ? 0 : d.members().size(),
					lag, parts);
		}).toList();
	}

	/** Moves an inactive group's committed offsets on one topic to the earliest or latest record. */
	public void reset(String id, String groupId, String topic, String to) {
		registry.writable(id);
		Admin admin = registry.admin(id);
		ConsumerGroupDescription d = Kafka.await(admin.describeConsumerGroups(List.of(groupId)).all()).get(groupId);
		if (d != null && !d.members().isEmpty()) {
			throw HttpProblem.conflict("'" + groupId + "' has " + d.members().size()
					+ " active member(s): stop its consumers before resetting offsets");
		}
		OffsetSpec spec = switch (to) {
			case "earliest" -> OffsetSpec.earliest();
			case "latest" -> OffsetSpec.latest();
			default -> throw HttpProblem.badRequest("to must be 'earliest' or 'latest'");
		};
		var t = Kafka.await(admin.describeTopics(List.of(topic)).allTopicNames()).get(topic);
		Map<TopicPartition, OffsetSpec> req = t.partitions()
			.stream()
			.collect(Collectors.toMap(p -> new TopicPartition(topic, p.partition()), p -> spec));
		Map<TopicPartition, ListOffsetsResultInfo> offsets = Kafka.await(admin.listOffsets(req).all());
		Map<TopicPartition, OffsetAndMetadata> target = offsets.entrySet()
			.stream()
			.collect(Collectors.toMap(Map.Entry::getKey, e -> new OffsetAndMetadata(e.getValue().offset())));
		Kafka.await(admin.alterConsumerGroupOffsets(groupId, target).all());
	}

	public void delete(String id, String groupId) {
		registry.writable(id);
		Kafka.await(registry.admin(id).deleteConsumerGroups(List.of(groupId)).all());
	}

	private static List<Member> members(ConsumerGroupDescription d) {
		List<Member> out = new ArrayList<>();
		for (MemberDescription m : d.members()) {
			List<String> parts = m.assignment().topicPartitions().stream().map(TopicPartition::toString).sorted().toList();
			out.add(new Member(m.consumerId(), m.clientId(), m.host(), parts));
		}
		out.sort(Comparator.comparing(Member::clientId));
		return out;
	}

	private static List<String> groupIds(Admin admin) {
		Collection<GroupListing> all = Kafka.await(admin.listGroups(ListGroupsOptions.forConsumerGroups()).all());
		return all.stream().map(GroupListing::groupId).sorted().toList();
	}

	private static Map<String, Map<TopicPartition, OffsetAndMetadata>> committed(Admin admin, List<String> ids) {
		Map<String, ListConsumerGroupOffsetsSpec> specs = ids.stream()
			.collect(Collectors.toMap(Function.identity(), g -> new ListConsumerGroupOffsetsSpec()));
		var result = admin.listConsumerGroupOffsets(specs);
		Map<String, Map<TopicPartition, OffsetAndMetadata>> out = new HashMap<>();
		for (String g : ids) {
			try {
				Map<TopicPartition, OffsetAndMetadata> m = new HashMap<>();
				Kafka.await(result.partitionsToOffsetAndMetadata(g)).forEach((tp, om) -> {
					if (om != null) {
						m.put(tp, om);
					}
				});
				out.put(g, m);
			}
			catch (RuntimeException e) {
				out.put(g, Map.of());
			}
		}
		return out;
	}

	/** Latest offsets, asked one partition at a time so a deleted topic does not fail the rest. */
	private static Map<TopicPartition, Long> latest(Admin admin, Set<TopicPartition> tps) {
		Map<TopicPartition, Long> out = new HashMap<>();
		if (tps.isEmpty()) {
			return out;
		}
		var result = admin.listOffsets(tps.stream().collect(Collectors.toMap(Function.identity(), tp -> OffsetSpec.latest())));
		for (TopicPartition tp : tps) {
			try {
				KafkaFuture<ListOffsetsResultInfo> f = result.partitionResult(tp);
				out.put(tp, Kafka.await(f).offset());
			}
			catch (RuntimeException e) {
				// topic gone or partition offline: lag unknown
			}
		}
		return out;
	}

	private static List<PartitionLag> lags(Map<TopicPartition, OffsetAndMetadata> offsets,
			Map<TopicPartition, Long> latest, Map<TopicPartition, String> owner, String onlyTopic) {
		return offsets.entrySet()
			.stream()
			.filter(e -> onlyTopic == null || e.getKey().topic().equals(onlyTopic))
			.map(e -> {
				TopicPartition tp = e.getKey();
				Long end = latest.get(tp);
				long c = e.getValue().offset();
				return new PartitionLag(tp.topic(), tp.partition(), c, end, end == null ? null : Math.max(0, end - c),
						owner.get(tp));
			})
			.sorted(Comparator.comparing(PartitionLag::topic).thenComparingInt(PartitionLag::partition))
			.toList();
	}

	private static long totalLag(Map<TopicPartition, OffsetAndMetadata> offsets, Map<TopicPartition, Long> latest) {
		long lag = 0;
		for (var e : offsets.entrySet()) {
			Long end = latest.get(e.getKey());
			if (end != null) {
				lag += Math.max(0, end - e.getValue().offset());
			}
		}
		return lag;
	}
}
