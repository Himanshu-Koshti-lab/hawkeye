package dev.hawkeye.generator;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

import dev.hawkeye.cluster.ClusterRegistry;
import dev.hawkeye.web.HttpProblem;
import jakarta.annotation.PreDestroy;

/**
 * Generate Events: streams of test events (one per cluster and topic) at a steady rate, a share of them built to be
 * rejected, plus one-off sends of a single scenario. Every record carries the header {@code producer:
 * hawkeye-generator}, so Live flow names it. Development only (hawkeye.generator.enabled); nothing survives a restart.
 */
@Service
public class GeneratorService {

	private static final Logger log = LoggerFactory.getLogger(GeneratorService.class);

	/** Client id and producer header of everything the generator writes. */
	public static final String NAME = "hawkeye-generator";

	public record PresetInfo(String id, String name, String description, String defaultTopic,
			List<Preset.Scenario> scenarios, String example) {
	}

	public record Stream(String topic, String preset, int rate, int invalidPercent, Instant startedAt, long sent,
			long failed, String lastError) {
	}

	public record Status(boolean enabled, int maxRate, List<PresetInfo> presets, List<Stream> streams) {
	}

	public record SendResult(int sent) {
	}

	private final GeneratorProperties props;
	private final ClusterRegistry registry;
	private final Map<String, Preset> presets = new LinkedHashMap<>();
	/** Running streams by cluster id + "/" + topic. */
	private final Map<String, Job> jobs = new ConcurrentHashMap<>();

	public GeneratorService(GeneratorProperties props, ClusterRegistry registry, List<Preset> presets) {
		this.props = props;
		this.registry = registry;
		presets.forEach(p -> this.presets.put(p.id(), p));
	}

	public Status status(String cluster) {
		var streams = jobs.values()
			.stream()
			.filter(j -> j.cluster.equals(cluster))
			.sorted(Comparator.comparing(j -> j.topic))
			.map(Job::view)
			.toList();
		var infos = presets.values()
			.stream()
			.map(p -> new PresetInfo(p.id(), p.name(), p.description(), p.defaultTopic(), p.scenarios(), p.example()))
			.toList();
		return new Status(props.enabled(), props.maxRate(), infos, streams);
	}

	public synchronized Status start(String cluster, String topic, String presetId, int rate, int invalidPercent) {
		requireEnabled();
		Preset preset = preset(presetId);
		requireTopic(topic);
		if (rate < 1 || rate > props.maxRate()) {
			throw HttpProblem.badRequest("rate must be 1 to " + props.maxRate() + " events per second");
		}
		if (invalidPercent < 0 || invalidPercent > 100) {
			throw HttpProblem.badRequest("invalidPercent must be 0 to 100");
		}
		var invalid = preset.scenarios().stream().filter(s -> !s.valid()).map(Preset.Scenario::id).toList();
		var valid = preset.scenarios().stream().filter(Preset.Scenario::valid).map(Preset.Scenario::id).toList();
		if (valid.isEmpty() || (invalidPercent > 0 && invalid.isEmpty())) {
			throw HttpProblem.badRequest("preset " + presetId + " cannot mix valid and invalid events");
		}
		stop(cluster, topic);
		// A producer of its own, so a stream shows up as one client on the brokers, like an application instance.
		var producer = registry.devProducer(cluster, NAME);
		var job = new Job(cluster, topic, preset, rate, invalidPercent, valid, invalid, producer);
		jobs.put(key(cluster, topic), job);
		job.thread = Thread.ofVirtual().name("hawkeye-generator-" + topic).start(job::loop);
		log.info("Generate Events started on {}/{}: {} at {}/s, {}% invalid", cluster, topic, presetId, rate,
				invalidPercent);
		return status(cluster);
	}

	public synchronized Status stop(String cluster, String topic) {
		Job job = jobs.remove(key(cluster, topic));
		if (job != null) {
			job.stop();
			log.info("Generate Events stopped on {}/{} after {} events", cluster, topic, job.sent.get());
		}
		return status(cluster);
	}

	/** Sends {@code count} events of one scenario right away. */
	public SendResult send(String cluster, String topic, String presetId, String scenario, int count) {
		requireEnabled();
		Preset preset = preset(presetId);
		requireTopic(topic);
		if (preset.scenarios().stream().noneMatch(s -> s.id().equals(scenario))) {
			throw HttpProblem.badRequest("unknown scenario " + scenario + " for preset " + presetId);
		}
		if (count < 1 || count > 1000) {
			throw HttpProblem.badRequest("count must be 1 to 1000");
		}
		var producer = registry.producer(cluster);
		var futures = new java.util.ArrayList<java.util.concurrent.Future<?>>(count);
		for (int i = 0; i < count; i++) {
			futures.add(producer.send(record(topic, preset.build(scenario))));
		}
		producer.flush();
		int ok = 0;
		String error = null;
		for (var f : futures) {
			try {
				f.get();
				ok++;
			}
			catch (Exception e) {
				error = e.getCause() == null ? e.getMessage() : e.getCause().getMessage();
			}
		}
		if (ok == 0 && error != null) {
			throw new HttpProblem(HttpStatus.BAD_GATEWAY, "Kafka refused the events: " + error);
		}
		return new SendResult(ok);
	}

	static ProducerRecord<byte[], byte[]> record(String topic, Preset.Event e) {
		var rec = new ProducerRecord<>(topic, e.key() == null ? null : e.key().getBytes(StandardCharsets.UTF_8),
				e.value().getBytes(StandardCharsets.UTF_8));
		rec.headers().add(new RecordHeader("producer", NAME.getBytes(StandardCharsets.UTF_8)));
		return rec;
	}

	private Preset preset(String id) {
		Preset p = presets.get(id);
		if (p == null) {
			throw HttpProblem.badRequest("unknown preset " + id);
		}
		return p;
	}

	private static void requireTopic(String topic) {
		if (topic == null || topic.isBlank()) {
			throw HttpProblem.badRequest("topic is required");
		}
	}

	private void requireEnabled() {
		if (!props.enabled()) {
			throw HttpProblem.forbidden(
					"Generate Events is off on this server: start Hawkeye with HAWKEYE_GENERATOR=true to use it");
		}
	}

	private static String key(String cluster, String topic) {
		return cluster + "/" + topic;
	}

	@PreDestroy
	synchronized void shutdown() {
		jobs.values().forEach(Job::stop);
		jobs.clear();
	}

	private static final class Job {

		final String cluster;
		final String topic;
		final Preset preset;
		final int rate;
		final int invalidPercent;
		final List<String> valid;
		final List<String> invalid;
		final Producer<byte[], byte[]> producer;
		final Instant startedAt = Instant.now();
		final AtomicLong sent = new AtomicLong();
		final AtomicLong failed = new AtomicLong();
		volatile String lastError;
		volatile Thread thread;

		Job(String cluster, String topic, Preset preset, int rate, int invalidPercent, List<String> valid,
				List<String> invalid, KafkaProducer<byte[], byte[]> producer) {
			this.cluster = cluster;
			this.topic = topic;
			this.preset = preset;
			this.rate = rate;
			this.invalidPercent = invalidPercent;
			this.valid = valid;
			this.invalid = invalid;
			this.producer = producer;
		}

		Stream view() {
			return new Stream(topic, preset.id(), rate, invalidPercent, startedAt, sent.get(), failed.get(), lastError);
		}

		void loop() {
			long interval = 1_000_000_000L / rate;
			long next = System.nanoTime();
			while (!Thread.currentThread().isInterrupted()) {
				var rnd = ThreadLocalRandom.current();
				var pool = rnd.nextInt(100) < invalidPercent ? invalid : valid;
				publish(pool.get(rnd.nextInt(pool.size())));
				next += interval;
				long wait = next - System.nanoTime();
				if (wait > 0) {
					LockSupport.parkNanos(wait);
				}
				else if (wait < -1_000_000_000L) {
					next = System.nanoTime(); // fell more than a second behind (Kafka slow): don't burst to catch up
				}
			}
		}

		private void publish(String scenario) {
			try {
				producer.send(record(topic, preset.build(scenario)), (m, ex) -> {
					if (ex == null) {
						sent.incrementAndGet();
					}
					else {
						failed.incrementAndGet();
						lastError = ex.getMessage();
					}
				});
			}
			catch (RuntimeException ex) {
				failed.incrementAndGet();
				lastError = ex.getMessage();
			}
		}

		void stop() {
			Thread t = thread;
			if (t != null) {
				t.interrupt();
				try {
					t.join(2000);
				}
				catch (InterruptedException e) {
					Thread.currentThread().interrupt();
				}
			}
			producer.close(java.time.Duration.ofSeconds(5));
		}
	}
}
