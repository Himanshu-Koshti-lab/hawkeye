package dev.hawkeye.flow;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.stereotype.Service;

import dev.hawkeye.group.GroupService;
import dev.hawkeye.producer.ProducerService;
import dev.hawkeye.producer.TopicProducerService;

/**
 * The topics a topic's records go on to, for Live flow's chain: an application that reads topic A in consumer group
 * {@code g} and writes topic B as a producer named {@code g} (by its transactional.id or a record header, see
 * {@link TopicProducerService}) is a processor between A and B. EDS, for one, reads {@code card-swipes} in group
 * {@code eds} and writes {@code card-swipes-approved} with the header {@code ers-producer: eds}.
 * <p>
 * Kafka itself has no such link: a consumer and a producer of one app share nothing the brokers keep. So the link is
 * made by name, and followed {@link #MAX_DEPTH} topics deep at most. Results are cached for {@link #TTL_MS}.
 */
@Service
public class FlowChainService {

	/** Topics after the first one, at most. */
	static final int MAX_DEPTH = 3;
	static final long TTL_MS = 10_000;

	/**
	 * One step of the chain.
	 * @param from         the topic read
	 * @param group        the consumer group that reads it
	 * @param to           the topic the same app writes
	 * @param producerId   its producer id on {@code to}
	 * @param producerName the name it goes by there
	 */
	public record Link(String from, String group, String to, long producerId, String producerName) {
	}

	record Cached(long at, List<Link> links) {
	}

	private final GroupService groups;
	private final ProducerService producers;
	private final TopicProducerService topicProducers;
	private final Map<String, Cached> cache = new ConcurrentHashMap<>();

	public FlowChainService(GroupService groups, ProducerService producers, TopicProducerService topicProducers) {
		this.groups = groups;
		this.producers = producers;
		this.topicProducers = topicProducers;
	}

	public List<Link> downstream(String clusterId, String topic) {
		String key = clusterId + '|' + topic;
		long now = System.currentTimeMillis();
		Cached c = cache.get(key);
		if (c != null && now - c.at() < TTL_MS) {
			return c.links();
		}
		List<Link> links = walk(clusterId, topic, now);
		cache.put(key, new Cached(now, links));
		return links;
	}

	private List<Link> walk(String clusterId, String topic, long now) {
		// Topics some producer wrote in the last few minutes: only those can be downstream.
		long since = now - TopicProducerService.ACTIVE.toMillis();
		Set<String> written = new LinkedHashSet<>();
		for (var p : producers.list(clusterId)) {
			for (var part : p.partitions()) {
				if (part.lastTimestamp() >= since) {
					written.add(part.topic());
				}
			}
		}
		written.remove(topic);
		if (written.isEmpty()) {
			return List.of();
		}

		List<Link> out = new ArrayList<>();
		Set<String> seen = new HashSet<>(Set.of(topic));
		List<String> frontier = List.of(topic);
		for (int depth = 0; depth < MAX_DEPTH && !frontier.isEmpty(); depth++) {
			List<String> next = new ArrayList<>();
			for (String from : frontier) {
				List<String> readers = groups.forTopic(clusterId, from).stream().map(GroupService.GroupLag::groupId).toList();
				if (readers.isEmpty()) {
					continue;
				}
				for (String to : written) {
					if (seen.contains(to)) {
						continue;
					}
					for (var p : topicProducers.list(clusterId, to)) {
						if (p.name() == null) {
							continue;
						}
						for (String g : readers) {
							if (sameApp(g, p.name())) {
								out.add(new Link(from, g, to, p.producerId(), p.name()));
								if (seen.add(to)) {
									next.add(to);
								}
							}
						}
					}
				}
			}
			frontier = next;
		}
		out.sort(Comparator.comparing(Link::from).thenComparing(Link::to).thenComparing(Link::group));
		return List.copyOf(out);
	}

	/**
	 * A group and a producer name belong to the same app when they are equal (case aside), or when the name is one of
	 * the group's dot-separated parts: ERS names groups {@code ers.<app>.<registration>}.
	 */
	static boolean sameApp(String group, String producerName) {
		String g = group.toLowerCase(Locale.ROOT);
		String n = producerName.toLowerCase(Locale.ROOT).strip();
		if (n.isEmpty()) {
			return false;
		}
		if (g.equals(n)) {
			return true;
		}
		for (String part : g.split("\\.")) {
			if (part.equals(n)) {
				return true;
			}
		}
		return false;
	}
}
