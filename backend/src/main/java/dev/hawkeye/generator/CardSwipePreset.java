package dev.hawkeye.generator;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.YearMonth;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import tools.jackson.databind.json.JsonMapper;

/**
 * Card swipe events for EDS (event-data-service), moved here from EDS's own test generator. The scenarios are what
 * the generator aims for; EDS decides on its own (block a card in EDS and its "valid" swipes are rejected).
 *
 * <p>The test cards are the made-up, Luhn-valid cards EDS seeds into an empty database
 * ({@code dev.eds.card.TestCards}): keep the two lists the same.
 */
@Component
public class CardSwipePreset implements Preset {

	enum Status {
		ACTIVE, INACTIVE, BLOCKED, LOST_STOLEN, CLOSED
	}

	record Card(String number, Status status, YearMonth expiry, BigDecimal limit) {

		String printedExpiry() {
			return printed(expiry);
		}
	}

	static final List<Card> CARDS = List.of(card("411111111111111", Status.ACTIVE, "2029-08", 100_000),
			card("400000000000000", Status.ACTIVE, "2028-03", 50_000),
			card("424242424242424", Status.ACTIVE, "2030-11", 200_000),
			card("555555555555444", Status.ACTIVE, "2029-01", 75_000),
			card("510510510510510", Status.ACTIVE, "2027-12", 25_000),
			card("222300004840001", Status.ACTIVE, "2031-06", 150_000),
			card("608000000000000", Status.ACTIVE, "2028-09", 10_000),
			card("378282246310005", Status.ACTIVE, "2026-06", 60_000), // expired
			card("401288888888188", Status.INACTIVE, "2030-02", 50_000),
			card("460000000000000", Status.BLOCKED, "2029-04", 50_000),
			card("520000000000000", Status.LOST_STOLEN, "2029-07", 80_000),
			card("652150000012345", Status.CLOSED, "2028-10", 40_000));

	private static final List<Scenario> SCENARIOS = List.of(
			new Scenario("VALID", "Valid swipe", "an active card, within its limit", true),
			new Scenario("MALFORMED_EVENT", "Malformed event", "broken JSON or a missing field", false),
			new Scenario("DUPLICATE_EVENT", "Duplicate event", "repeats a recent eventId", false),
			new Scenario("INVALID_CARD_NUMBER", "Invalid card number", "wrong Luhn check digit", false),
			new Scenario("UNKNOWN_CARD", "Unknown card", "a valid number EDS does not know", false),
			new Scenario("CARD_INACTIVE", "Inactive card", "the INACTIVE test card", false),
			new Scenario("CARD_BLOCKED", "Blocked card", "the BLOCKED test card", false),
			new Scenario("CARD_LOST_STOLEN", "Lost / stolen card", "the LOST_STOLEN test card", false),
			new Scenario("CARD_CLOSED", "Closed card", "the CLOSED test card", false),
			new Scenario("CARD_EXPIRED", "Expired card", "a card past its expiry month", false),
			new Scenario("EXPIRY_MISMATCH", "Expiry mismatch", "wrong MM/YY on the event", false),
			new Scenario("INVALID_AMOUNT", "Invalid amount", "zero or negative", false),
			new Scenario("LIMIT_EXCEEDED", "Over the limit", "above the per-swipe limit", false));

	private record Merchant(String name, String mcc) {
	}

	private static final List<Merchant> MERCHANTS = List.of(new Merchant("Corner Grocery", "5411"),
			new Merchant("City Fuel", "5541"), new Merchant("Cafe Mocha", "5814"), new Merchant("Metro Pharmacy", "5912"),
			new Merchant("Book Nook", "5942"), new Merchant("Rail Tickets", "4112"), new Merchant("Electro Mart", "5732"),
			new Merchant("Movie Plex", "7832"), new Merchant("Style Studio", "5651"), new Merchant("Quick Bites", "5812"));

	private final JsonMapper json;
	private final Clock clock;
	private final Deque<String> recentIds = new ArrayDeque<>();

	@Autowired
	public CardSwipePreset(JsonMapper json) {
		this(json, Clock.systemUTC());
	}

	CardSwipePreset(JsonMapper json, Clock clock) {
		this.json = json;
		this.clock = clock;
	}

	@Override
	public String id() {
		return "card-swipe";
	}

	@Override
	public String name() {
		return "Card swipe (EDS)";
	}

	@Override
	public String description() {
		return "Card swipe events for EDS, built from its seeded test cards: valid swipes and every kind EDS rejects.";
	}

	@Override
	public String defaultTopic() {
		return "card-swipes";
	}

	@Override
	public List<Scenario> scenarios() {
		return SCENARIOS;
	}

	@Override
	public String example() {
		return """
				{
				  "eventId": "7f0c2a6e-3c1b-4a55-9d1e-2b8f0f6a9c11",
				  "cardNumber": "4111111111111111",
				  "expiry": "08/29",
				  "amount": 1250.00,
				  "currency": "INR",
				  "merchant": "Corner Grocery",
				  "merchantCategory": "5411",
				  "terminalId": "T-1001",
				  "timestamp": "2026-12-12T10:15:00Z"
				}""";
	}

	@Override
	public Event build(String s) {
		var rnd = ThreadLocalRandom.current();
		Card card = switch (s) {
			case "CARD_INACTIVE" -> byStatus(Status.INACTIVE);
			case "CARD_BLOCKED" -> byStatus(Status.BLOCKED);
			case "CARD_LOST_STOLEN" -> byStatus(Status.LOST_STOLEN);
			case "CARD_CLOSED" -> byStatus(Status.CLOSED);
			case "CARD_EXPIRED" -> CARDS.stream().filter(this::expired).findFirst().orElseGet(this::usable);
			default -> usable();
		};
		String number = card.number();
		if (s.equals("INVALID_CARD_NUMBER")) {
			// Same digits, wrong check digit.
			char last = number.charAt(number.length() - 1);
			number = number.substring(0, number.length() - 1) + (char) ('0' + (last - '0' + 1) % 10);
		}
		else if (s.equals("UNKNOWN_CARD")) {
			String body = "4" + String.format("%014d", rnd.nextLong(100_000_000_000_000L));
			number = body + checkDigit(body);
		}

		Merchant m = MERCHANTS.get(rnd.nextInt(MERCHANTS.size()));
		BigDecimal cap = card.limit().min(BigDecimal.valueOf(20_000));
		BigDecimal amount = BigDecimal.valueOf(rnd.nextDouble(20, cap.doubleValue())).setScale(2, RoundingMode.HALF_UP);
		if (s.equals("INVALID_AMOUNT")) {
			amount = rnd.nextBoolean() ? BigDecimal.ZERO : amount.negate();
		}
		else if (s.equals("LIMIT_EXCEEDED")) {
			amount = card.limit().add(BigDecimal.valueOf(rnd.nextInt(1, 5000)));
		}
		String expiry = card.printedExpiry();
		if (s.equals("EXPIRY_MISMATCH")) {
			expiry = printed(card.expiry().plusYears(1));
		}
		String eventId = UUID.randomUUID().toString();
		if (s.equals("DUPLICATE_EVENT")) {
			synchronized (recentIds) {
				if (!recentIds.isEmpty()) {
					eventId = recentIds.peekLast();
				}
			}
		}
		else {
			remember(eventId);
		}

		Map<String, Object> e = new LinkedHashMap<>();
		e.put("eventId", eventId);
		e.put("cardNumber", number);
		e.put("expiry", expiry);
		e.put("amount", amount);
		e.put("currency", "INR");
		e.put("merchant", m.name());
		e.put("merchantCategory", m.mcc());
		e.put("terminalId", "T-" + (1000 + rnd.nextInt(40)));
		e.put("timestamp", clock.instant().toString());
		if (s.equals("MALFORMED_EVENT")) {
			if (rnd.nextBoolean()) {
				// Cut off mid-way: not JSON.
				String text = json.writeValueAsString(e);
				return new Event(eventId, text.substring(0, text.length() / 2));
			}
			e.remove(rnd.nextBoolean() ? "amount" : "merchant");
		}
		// The key keeps one card's swipes on one partition (in order), without the card number in the key, as EDS did.
		return new Event(sha256(number).substring(0, 16), json.writeValueAsString(e));
	}

	private void remember(String id) {
		synchronized (recentIds) {
			recentIds.addLast(id);
			if (recentIds.size() > 50) {
				recentIds.removeFirst();
			}
		}
	}

	private Card usable() {
		var ok = CARDS.stream().filter(c -> c.status() == Status.ACTIVE && !expired(c)).toList();
		return ok.get(ThreadLocalRandom.current().nextInt(ok.size()));
	}

	private Card byStatus(Status status) {
		return CARDS.stream().filter(c -> c.status() == status).findFirst().orElseGet(this::usable);
	}

	private boolean expired(Card c) {
		return YearMonth.now(clock).isAfter(c.expiry());
	}

	private static String printed(YearMonth ym) {
		return String.format("%02d/%02d", ym.getMonthValue(), ym.getYear() % 100);
	}

	private static Card card(String body, Status status, String expiry, long limit) {
		return new Card(body + checkDigit(body), status, YearMonth.parse(expiry), BigDecimal.valueOf(limit));
	}

	/** The digit that makes body + digit pass the Luhn check. */
	static char checkDigit(String body) {
		for (char c = '0'; c <= '9'; c++) {
			if (luhn(body + c)) {
				return c;
			}
		}
		throw new IllegalStateException("unreachable");
	}

	static boolean luhn(String digits) {
		int sum = 0;
		boolean twice = false;
		for (int i = digits.length() - 1; i >= 0; i--) {
			int d = digits.charAt(i) - '0';
			if (twice) {
				d *= 2;
				if (d > 9) {
					d -= 9;
				}
			}
			sum += d;
			twice = !twice;
		}
		return sum % 10 == 0;
	}

	private static String sha256(String digits) {
		try {
			return HexFormat.of()
				.formatHex(MessageDigest.getInstance("SHA-256").digest(digits.getBytes(StandardCharsets.US_ASCII)));
		}
		catch (NoSuchAlgorithmException e) {
			throw new IllegalStateException(e);
		}
	}
}
