package org.example.e2etests.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record ProjectResponseDto(
        @JsonProperty("id")
        Long id,

        @JsonProperty("author_telegram_user_id")
        Long authorTelegramUserId,

        @JsonProperty("github_repository_url")
        String githubRepositoryUrl,

        @JsonProperty("programming_language")
        String programmingLanguage,

        @JsonProperty("roadmap_project")
        String roadmapProject,

        @JsonProperty("added_timestamp")
        Long addedTimestamp,

        @JsonProperty("deployment_url")
        String deploymentUrl
) {
}