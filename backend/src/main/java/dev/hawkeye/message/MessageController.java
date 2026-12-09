package dev.hawkeye.message;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import dev.hawkeye.cluster.ClusterRegistry;
import dev.hawkeye.web.HttpProblem;
import jakarta.annotation.PreDestroy;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Size;

@RestController
@RequestMapping("/api/clusters/{id}/topics/{topic}/messages")
public class MessageController {

	private static final Logger log = LoggerFactory.getLogger(MessageController.class);
	/** Each live tail holds a consumer and a thread: a few per browser is plenty. */
	private static final int MAX_TAILS = 20;
	private static final long TAIL_TIMEOUT_MS = 30 * 60 * 1000L;

	private final MessageService messages;
	private final ClusterRegistry registry;
	private final ExecutorService tails = Executors.newVirtualThreadPerTaskExecutor();
	private final Semaphore slots = new Semaphore(MAX_TAILS);

	public MessageController(MessageService messages, ClusterRegistry registry) {
		this.messages = messages;
		this.registry = registry;
	}

	@GetMapping
	public MessageService.Page browse(@PathVariable String id, @PathVariable String topic,
			@RequestParam(required = false) Integer partition, @RequestParam(defaultValue = "LATEST") String mode,
			@RequestParam(required = false) Long offset, @RequestParam(required = false) Long timestamp,
			@RequestParam(defaultValue = "50") int limit, @RequestParam(required = false) String q) {
		MessageService.Mode m;
		try {
			m = MessageService.Mode.valueOf(mode.toUpperCase());
		}
		catch (IllegalArgumentException e) {
			throw HttpProblem.badRequest("mode must be latest, earliest, offset or timestamp");
		}
		return messages.browse(id, topic, partition, m, offset, timestamp, limit, q);
	}

	/**
	 * @param count send the record this many times ("{{n}}" in key, value or a header value becomes 1..count)
	 */
	public record ProduceRequest(@Size(max = 10_000) String key, @Size(max = 1_000_000) String value, Integer partition,
			@Size(max = 50) List<MessageService.HeaderIn> headers, @Min(1) @Max(10_000) Integer count) {
	}

	@PostMapping
	public MessageService.ProduceResult produce(@PathVariable String id, @PathVariable String topic,
			@Valid @RequestBody ProduceRequest body) {
		return messages.produce(id, topic, body.key(), body.value(), body.partition(), body.headers(),
				body.count() == null ? 1 : body.count());
	}

	/** Server-sent events: "message" for each new record, a comment every 15 s to keep proxies from closing it. */
	@GetMapping(path = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
	public SseEmitter stream(@PathVariable String id, @PathVariable String topic,
			@RequestParam(required = false) Integer partition) {
		registry.get(id);
		if (!slots.tryAcquire()) {
			throw new HttpProblem(HttpStatus.TOO_MANY_REQUESTS, "Too many live tails open: close one and retry");
		}
		SseEmitter emitter = new SseEmitter(TAIL_TIMEOUT_MS);
		AtomicBoolean running = new AtomicBoolean(true);
		emitter.onCompletion(() -> running.set(false));
		emitter.onTimeout(() -> running.set(false));
		emitter.onError(e -> running.set(false));
		tails.submit(() -> {
			try {
				emitter.send(SseEmitter.event().name("ready").data("{}", MediaType.APPLICATION_JSON));
				messages.tail(id, topic, partition, running::get, m -> send(emitter, running, m),
						() -> comment(emitter, running));
				emitter.complete();
			}
			catch (Exception e) {
				if (running.get()) {
					log.debug("Live tail of {} ended", topic, e);
					try {
						emitter.send(SseEmitter.event().name("failure").data(
								java.util.Map.of("message", String.valueOf(e.getMessage())), MediaType.APPLICATION_JSON));
					}
					catch (IOException | IllegalStateException ignored) {
						// client already gone
					}
					emitter.complete();
				}
			}
			finally {
				slots.release();
			}
		});
		return emitter;
	}

	private static void send(SseEmitter emitter, AtomicBoolean running, Message m) {
		try {
			emitter.send(SseEmitter.event().name("message").data(m, MediaType.APPLICATION_JSON));
		}
		catch (IOException | IllegalStateException e) {
			running.set(false);
		}
	}

	private static void comment(SseEmitter emitter, AtomicBoolean running) {
		try {
			emitter.send(SseEmitter.event().comment("keep-alive"));
		}
		catch (IOException | IllegalStateException e) {
			running.set(false);
		}
	}

	@PreDestroy
	void stop() {
		tails.shutdownNow();
	}
}
