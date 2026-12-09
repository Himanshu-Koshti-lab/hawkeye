package dev.hawkeye.broker;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.springframework.stereotype.Service;

import dev.hawkeye.cluster.ClusterRegistry;
import dev.hawkeye.cluster.Kafka;
import dev.hawkeye.web.ConfigItem;
import dev.hawkeye.web.HttpProblem;

@Service
public class BrokerService {

	private final ClusterRegistry registry;

	public BrokerService(ClusterRegistry registry) {
		this.registry = registry;
	}

	public record Broker(int id, String host, int port, String rack, boolean controller, int leaderPartitions,
			int replicas, Long sizeBytes) {
	}

	public record Overview(String clusterId, Integer controllerId, List<Broker> brokers, int topics,
			int internalTopics, int partitions, int underReplicated, int offline, long sizeBytes) {
	}

	public Overview overview(String id) {
		Admin admin = registry.admin(id);
		DescribeClusterResult dc = admin.describeCluster();
		String clusterId = Kafka.await(dc.clusterId());
		Integer controllerId = activeController(admin, dc);
		List<Node> nodes = new ArrayList<>(Kafka.await(dc.nodes()));
		nodes.sort(Comparator.comparingInt(Node::id));

		Set<String> names = Kafka.await(admin.listTopics(new ListTopicsOptions().listInternal(true)).names());
		Map<String, TopicDescription> topics = names.isEmpty() ? Map.of()
				: Kafka.await(admin.describeTopics(names).allTopicNames());

		Map<Integer, int[]> load = new HashMap<>(); // broker -> {leaders, replicas}
		int partitions = 0, under = 0, offline = 0, internal = 0;
		for (TopicDescription t : topics.values()) {
			if (t.isInternal()) {
				internal++;
			}
			for (TopicPartitionInfo p : t.partitions()) {
				partitions++;
				if (p.leader() == null || p.leader().isEmpty()) {
					offline++;
				}
				else {
					load.computeIfAbsent(p.leader().id(), k -> new int[2])[0]++;
				}
				if (p.isr().size() < p.replicas().size()) {
					under++;
				}
				for (Node r : p.replicas()) {
					load.computeIfAbsent(r.id(), k -> new int[2])[1]++;
				}
			}
		}

		Map<Integer, Long> sizes = sizes(admin, nodes);
		List<Broker> brokers = nodes.stream().map(n -> {
			int[] l = load.getOrDefault(n.id(), new int[2]);
			return new Broker(n.id(), n.host(), n.port(), n.rack(), controllerId != null && controllerId == n.id(),
					l[0], l[1], sizes.get(n.id()));
		}).toList();
		long total = sizes.values().stream().mapToLong(Long::longValue).sum();
		return new Overview(clusterId, controllerId, brokers,
				topics.size() - internal, internal, partitions, under, offline, total);
	}

	/**
	 * The active controller. In KRaft, describeCluster() through brokers names a random broker as "controller", so
	 * the metadata quorum's leader is asked instead; ZooKeeper-era clusters fall back to describeCluster().
	 */
	private static Integer activeController(Admin admin, DescribeClusterResult dc) {
		try {
			return Kafka.await(admin.describeMetadataQuorum().quorumInfo()).leaderId();
		}
		catch (RuntimeException e) {
			Node c = Kafka.await(dc.controller());
			return c == null || c.isEmpty() ? null : c.id();
		}
	}

	/** Bytes on disk per broker, from its log dirs. Missing when the broker does not allow DescribeLogDirs. */
	private static Map<Integer, Long> sizes(Admin admin, List<Node> nodes) {
		Map<Integer, Long> out = new HashMap<>();
		try {
			var all = Kafka.await(admin.describeLogDirs(nodes.stream().map(Node::id).toList()).allDescriptions());
			all.forEach((broker, dirs) -> out.put(broker, dirs.values()
				.stream()
				.flatMap(d -> d.replicaInfos().values().stream())
				.mapToLong(r -> r.size())
				.sum()));
		}
		catch (RuntimeException e) {
			// not authorised, or an older broker: sizes stay unknown
		}
		return out;
	}

	public List<ConfigItem> configs(String id, int brokerId) {
		ConfigResource r = new ConfigResource(ConfigResource.Type.BROKER, String.valueOf(brokerId));
		var config = Kafka.await(registry.admin(id).describeConfigs(List.of(r)).all()).get(r);
		if (config == null) {
			throw HttpProblem.notFound("No broker " + brokerId);
		}
		return config.entries().stream().map(ConfigItem::of).sorted(Comparator.comparing(ConfigItem::name)).toList();
	}

	/** Sets a dynamic broker config, or with a null value removes the override. Static ones are refused by Kafka. */
	public void setConfig(String id, int brokerId, String name, String value) {
		registry.writable(id);
		ConfigResource r = new ConfigResource(ConfigResource.Type.BROKER, String.valueOf(brokerId));
		AlterConfigOp op = value == null
				? new AlterConfigOp(new ConfigEntry(name, null), AlterConfigOp.OpType.DELETE)
				: new AlterConfigOp(new ConfigEntry(name, value), AlterConfigOp.OpType.SET);
		Kafka.await(registry.admin(id).incrementalAlterConfigs(Map.of(r, List.of(op))).all());
	}
}
