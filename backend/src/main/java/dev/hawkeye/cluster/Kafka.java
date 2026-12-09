package dev.hawkeye.cluster;

import java.util.concurrent.ExecutionException;

import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.KafkaFuture;

/** Waits for an admin result and rethrows the Kafka error itself, so ErrorHandler can map it to a status. */
public final class Kafka {

	private Kafka() {
	}

	public static <T> T await(KafkaFuture<T> future) {
		try {
			return future.get();
		}
		catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new KafkaException("Interrupted", e);
		}
		catch (ExecutionException e) {
			if (e.getCause() instanceof KafkaException k) {
				throw k;
			}
			throw new KafkaException(e.getCause() == null ? e : e.getCause());
		}
	}
}
