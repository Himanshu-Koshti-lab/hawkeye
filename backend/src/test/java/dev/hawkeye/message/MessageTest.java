package dev.hawkeye.message;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

class MessageTest {

	@Test
	void utf8IsText() {
		var d = Message.decode("héllo ✓".getBytes(StandardCharsets.UTF_8), 1000);
		assertThat(d.encoding()).isEqualTo("utf8");
		assertThat(d.text()).isEqualTo("héllo ✓");
	}

	@Test
	void binaryIsBase64() {
		var d = Message.decode(new byte[] { (byte) 0xff, (byte) 0xfe, 0x00, 0x01 }, 1000);
		assertThat(d.encoding()).isEqualTo("base64");
		assertThat(d.text()).isEqualTo("//4AAQ==");
	}

	@Test
	void nullStaysNull() {
		var d = Message.decode(null, 1000);
		assertThat(d.text()).isNull();
		assertThat(d.encoding()).isNull();
	}
}
