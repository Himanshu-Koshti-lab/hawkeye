package dev.hawkeye.group;

import java.util.List;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;

@RestController
@RequestMapping("/api/clusters/{id}/groups")
public class GroupController {

	private final GroupService groups;

	public GroupController(GroupService groups) {
		this.groups = groups;
	}

	@GetMapping
	public List<GroupService.GroupSummary> list(@PathVariable String id) {
		return groups.list(id);
	}

	@GetMapping("/{groupId}")
	public GroupService.GroupDetail get(@PathVariable String id, @PathVariable String groupId) {
		return groups.get(id, groupId);
	}

	public record Reset(@NotBlank String topic, @NotBlank String to) {
	}

	@PostMapping("/{groupId}/reset")
	public GroupService.GroupDetail reset(@PathVariable String id, @PathVariable String groupId,
			@Valid @RequestBody Reset body) {
		groups.reset(id, groupId, body.topic(), body.to());
		return groups.get(id, groupId);
	}

	@DeleteMapping("/{groupId}")
	@ResponseStatus(HttpStatus.NO_CONTENT)
	public void delete(@PathVariable String id, @PathVariable String groupId) {
		groups.delete(id, groupId);
	}
}
