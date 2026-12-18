package dev.hawkeye.generator;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class CardSwipePresetTest {

	final JsonMapper json = JsonMapper.builder().build();
	final CardSwipePreset preset = new CardSwipePreset(json, Clock.fixed(Instant.parse("2026-12-18T10:00:00Z"), ZoneOffset.UTC));

	JsonNode event(String scenario) {
		return json.readTree(preset.build(scenario).value());
	}

	@Test
	void testCardsAreLuhnValid() {
		assertThat(CardSwipePreset.CARDS).hasSize(12).allSatisfy(c -> {
			assertThat(c.number()).hasSize(16);
			assertThat(CardSwipePreset.luhn(c.number())).isTrue();
		});
	}

	@Test
	void validSwipeUsesAnActiveCardWithinItsLimit() {
		for (int i = 0; i < 50; i++) {
			JsonNode e = event("VALID");
			String number = e.get("cardNumber").asString();
			var card = CardSwipePreset.CARDS.stream().filter(c -> c.number().equals(number)).findFirst().orElseThrow();
			assertThat(card.status()).isEqualTo(CardSwipePreset.Status.ACTIVE);
			assertThat(card.expiry().isBefore(java.time.YearMonth.of(2026, 12))).isFalse();
			assertThat(e.get("amount").decimalValue()).isPositive().isLessThanOrEqualTo(card.limit());
			assertThat(e.get("expiry").asString()).isEqualTo(card.printedExpiry());
		}
	}

	@Test
	void eachRejectionIsBuiltToFail() {
		assertThat(CardSwipePreset.luhn(event("INVALID_CARD_NUMBER").get("cardNumber").asString())).isFalse();
		String unknown = event("UNKNOWN_CARD").get("cardNumber").asString();
		assertThat(CardSwipePreset.luhn(unknown)).isTrue();
		assertThat(CardSwipePreset.CARDS).noneMatch(c -> c.number().equals(unknown));
		assertThat(event("INVALID_AMOUNT").get("amount").decimalValue().signum()).isLessThanOrEqualTo(0);
		assertThat(event("CARD_EXPIRED").get("cardNumber").asString()).isEqualTo(CardSwipePreset.CARDS.get(7).number());
		assertThat(event("CARD_BLOCKED").get("cardNumber").asString()).isEqualTo(CardSwipePreset.CARDS.get(9).number());

		String id = event("VALID").get("eventId").asString();
		assertThat(event("DUPLICATE_EVENT").get("eventId").asString()).isEqualTo(id);
	}

	@Test
	void keyIsAHashNotTheCardNumber() {
		var e = preset.build("VALID");
		assertThat(e.key()).hasSize(16).matches("[0-9a-f]+");
		assertThat(e.value()).doesNotContain(e.key());
	}
}
