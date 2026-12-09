package dev.hawkeye.message;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

/**
 * A record as the UI shows it. Keys, values and headers that are valid UTF-8 come as text; anything else as base64
 * (encoding "base64"). Values over {@link #MAX_VALUE} bytes are cut, with truncated = true.
 */
public record Message(int partition, long offset, long timestamp, String timestampType, String key,
		String keyEncoding, String value, String valueEncoding, int size, boolean truncated, List<HeaderView> headers) {

	static final int MAX_VALUE = 256 * 1024;

	public record HeaderView(String key, String value, String encoding) {
	}

	public static Message of(ConsumerRecord<byte[], byte[]> r) {
		Decoded k = decode(r.key(), MAX_VALUE);
		byte[] v = r.value();
		Decoded val = decode(v, MAX_VALUE);
		List<HeaderView> headers = new ArrayList<>();
		for (Header h : r.headers()) {
			Decoded d = decode(h.value(), 8 * 1024);
			headers.add(new HeaderView(h.key(), d.text(), d.encoding()));
		}
		return new Message(r.partition(), r.offset(), r.timestamp(), r.timestampType().name, k.text(), k.encoding(),
				val.text(), val.encoding(), v == null ? 0 : v.length, v != null && v.length > MAX_VALUE, headers);
	}

	record Decoded(String text, String encoding) {
	}

	static Decoded decode(byte[] bytes, int max) {
		if (bytes == null) {
			return new Decoded(null, null);
		}
		int n = Math.min(bytes.length, max);
		try {
			String s = StandardCharsets.UTF_8.newDecoder()
				.onMalformedInput(CodingErrorAction.REPORT)
				.onUnmappableCharacter(CodingErrorAction.REPORT)
				.decode(ByteBuffer.wrap(bytes, 0, n))
				.toString();
			return new Decoded(s, "utf8");
		}
		catch (CharacterCodingException e) {
			// A cut in the middle of a multi-byte character also lands here; base64 shows it faithfully.
			byte[] cut = n == bytes.length ? bytes : java.util.Arrays.copyOf(bytes, n);
			return new Decoded(Base64.getEncoder().encodeToString(cut), "base64");
		}
	}

	boolean matches(String q) {
		if (q == null || q.isEmpty()) {
			return true;
		}
		String needle = q.toLowerCase();
		return (key != null && key.toLowerCase().contains(needle)) || (value != null && value.toLowerCase().contains(needle))
				|| headers.stream().anyMatch(h -> (h.key() + "=" + h.value()).toLowerCase().contains(needle));
	}
}
