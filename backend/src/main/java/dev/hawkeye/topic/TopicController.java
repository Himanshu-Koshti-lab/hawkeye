package dev.hawkeye.topic;

import java.util.List;
import java.util.Map;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import dev.hawkeye.group.GroupService;
import dev.hawkeye.web.ConfigItem;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

@RestController
@RequestMapping("/api/clusters/{id}/topics")
public class TopicController {

	private final TopicService topics;
	private final GroupService groups;

	public TopicController(TopicService topics, GroupService groups) {
		this.topics = topics;
		this.groups = groups;
	}

	@GetMapping
	public List<TopicService.TopicSummary> list(@PathVariable String id,
			@RequestParam(defaultValue = "false") boolean internal) {
		return topics.list(id, internal);
	}

	/**
	 * @param replicationFactor null: the cluster's default.replication.factor
	 * @param configs           topic configs, e.g. retention.ms, cleanup.policy
	 */
	public record NewTopicRequest(
			@NotBlank @Size(max = 249) @Pattern(regexp = "[a-zA-Z0-9._-]+", message = "letters, digits, '.', '_' and '-' only") String name,
			@Min(1) @Max(10000) int partitions, @Min(1) @Max(32) Short replicationFactor,
			Map<String, String> configs) {
	}

	@PostMapping
	@ResponseStatus(HttpStatus.CREATED)
	public TopicService.TopicDetail create(@PathVariable String id, @Valid @RequestBody NewTopicRequest body) {
		topics.create(id, body.name(), body.partitions(), body.replicationFactor(), body.configs());
		return topics.get(id, body.name());
	}

	@GetMapping("/{topic}")
	public TopicService.TopicDetail get(@PathVariable String id, @PathVariable String topic) {
		return topics.get(id, topic);
	}

	@DeleteMapping("/{topic}")
	@ResponseStatus(HttpStatus.NO_CONTENT)
	public void delete(@PathVariable String id, @PathVariable String topic) {
		topics.delete(id, topic);
	}

	public record PartitionCount(@Min(1) @Max(10000) int count) {
	}

	@PostMapping("/{topic}/partitions")
	public TopicService.TopicDetail addPartitions(@PathVariable String id, @PathVariable String topic,
			@Valid @RequestBody PartitionCount body) {
		topics.addPartitions(id, topic, body.count());
		return topics.get(id, topic);
	}

	/** @param broker only the partitions this broker leads (Live flow's "clean broker"); omit for the whole topic */
	@PostMapping("/{topic}/purge")
	public TopicService.TopicDetail purge(@PathVariable String id, @PathVariable String topic,
			@RequestParam(required = false) Integer broker) {
		topics.purge(id, topic, broker);
		return topics.get(id, topic);
	}

	@GetMapping("/{topic}/configs")
	public List<ConfigItem> configs(@PathVariable String id, @PathVariable String topic) {
		return topics.configs(id, topic);
	}

	@PutMapping("/{topic}/configs")
	@ResponseStatus(HttpStatus.NO_CONTENT)
	public void setConfig(@PathVariable String id, @PathVariable String topic,
			@Valid @RequestBody ConfigItem.Change change) {
		topics.setConfig(id, topic, change.name(), change.value());
	}

	@GetMapping("/{topic}/consumers")
	public List<GroupService.GroupLag> consumers(@PathVariable String id, @PathVariable String topic) {
		return groups.forTopic(id, topic);
	}
}
