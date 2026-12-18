package dev.hawkeye.generator;

import java.util.List;

/**
 * A kind of event Generate Events can write: how to build one record for each scenario it knows. Presets are
 * Spring beans; add one to teach Hawkeye another application's events.
 */
public interface Preset {

	/** One record: key (may be null) and value, as text. */
	record Event(String key, String value) {
	}

	/**
	 * Something the preset can aim for.
	 *
	 * @param valid true for the scenario(s) the consuming application should accept
	 */
	record Scenario(String id, String label, String hint, boolean valid) {
	}

	String id();

	String name();

	String description();

	/** The topic the preset's events normally go to (pre-filled in the UI). */
	String defaultTopic();

	List<Scenario> scenarios();

	/** A sample event, shown in the UI. */
	String example();

	/** Builds one event for the scenario; unknown ids are refused by the caller. */
	Event build(String scenario);
}
