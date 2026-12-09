package dev.hawkeye.web;

import java.util.Map;

import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidReplicationFactorException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.PolicyViolationException;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.GroupNotEmptyException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/** Turns errors into {"message": "..."} with a status that says what went wrong. */
@RestControllerAdvice
public class ErrorHandler {

	private static final Logger log = LoggerFactory.getLogger(ErrorHandler.class);

	@ExceptionHandler(HttpProblem.class)
	ResponseEntity<Map<String, String>> problem(HttpProblem e) {
		return body(e.status(), e.getMessage());
	}

	@ExceptionHandler(MethodArgumentNotValidException.class)
	ResponseEntity<Map<String, String>> invalid(MethodArgumentNotValidException e) {
		var first = e.getBindingResult().getFieldErrors().stream().findFirst();
		return body(HttpStatus.BAD_REQUEST,
				first.map(f -> f.getField() + ": " + f.getDefaultMessage()).orElse("Invalid request"));
	}

	@ExceptionHandler(KafkaException.class)
	ResponseEntity<Map<String, String>> kafka(KafkaException e) {
		HttpStatus status = switch (e) {
			// Most specific first: some of these extend others.
			case TopicAuthorizationException x -> HttpStatus.FORBIDDEN;
			case TopicExistsException x -> HttpStatus.CONFLICT;
			case GroupNotEmptyException x -> HttpStatus.CONFLICT;
			case UnknownTopicOrPartitionException x -> HttpStatus.NOT_FOUND;
			case GroupIdNotFoundException x -> HttpStatus.NOT_FOUND;
			case InvalidTopicException x -> HttpStatus.BAD_REQUEST;
			case InvalidPartitionsException x -> HttpStatus.BAD_REQUEST;
			case InvalidReplicationFactorException x -> HttpStatus.BAD_REQUEST;
			case InvalidConfigurationException x -> HttpStatus.BAD_REQUEST;
			case InvalidRequestException x -> HttpStatus.BAD_REQUEST;
			case PolicyViolationException x -> HttpStatus.BAD_REQUEST;
			case RecordTooLargeException x -> HttpStatus.BAD_REQUEST;
			case TimeoutException x -> HttpStatus.GATEWAY_TIMEOUT;
			default -> HttpStatus.BAD_GATEWAY;
		};
		String message = e instanceof TimeoutException
				? "The cluster did not answer in time: is it running, and are the bootstrap servers right?"
				: e.getMessage();
		if (status == HttpStatus.BAD_GATEWAY) {
			log.warn("Kafka error", e);
		}
		return body(status, message);
	}

	private static ResponseEntity<Map<String, String>> body(HttpStatus status, String message) {
		return ResponseEntity.status(status).body(Map.of("message", message == null ? status.getReasonPhrase() : message));
	}
}
