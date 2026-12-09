package dev.hawkeye.web;

import org.springframework.http.HttpStatus;

/** An error with the HTTP status and message the UI shows. */
public class HttpProblem extends RuntimeException {

	private final HttpStatus status;

	public HttpProblem(HttpStatus status, String message) {
		super(message);
		this.status = status;
	}

	public HttpStatus status() {
		return status;
	}

	public static HttpProblem notFound(String message) {
		return new HttpProblem(HttpStatus.NOT_FOUND, message);
	}

	public static HttpProblem badRequest(String message) {
		return new HttpProblem(HttpStatus.BAD_REQUEST, message);
	}

	public static HttpProblem conflict(String message) {
		return new HttpProblem(HttpStatus.CONFLICT, message);
	}

	public static HttpProblem forbidden(String message) {
		return new HttpProblem(HttpStatus.FORBIDDEN, message);
	}
}
