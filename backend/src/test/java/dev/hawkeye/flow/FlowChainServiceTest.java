package dev.hawkeye.flow;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class FlowChainServiceTest {

	@Test
	void groupAndProducerOfOneAppMatch() {
		assertThat(FlowChainService.sameApp("eds", "eds")).isTrue();
		assertThat(FlowChainService.sameApp("EDS", "eds ")).isTrue();
		assertThat(FlowChainService.sameApp("ers.falcon-application.4", "falcon-application")).isTrue();
	}

	@Test
	void otherNamesDoNot() {
		assertThat(FlowChainService.sameApp("eds", "eds-tester")).isFalse();
		assertThat(FlowChainService.sameApp("ers.falcon-application.4", "falcon")).isFalse();
		assertThat(FlowChainService.sameApp("eds", "")).isFalse();
	}
}
