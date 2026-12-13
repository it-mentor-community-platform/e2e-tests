package org.example.e2etests.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record ReviewResponseDto(
        @JsonProperty("id")
        Long id,

        @JsonProperty("reviewer_telegram_user_id")
        long reviewerTelegramUserId,

        @JsonProperty("url")
        String url,

        @JsonProperty("added_timestamp")
        Long addedTimestamp,

        @JsonProperty("project")
        ProjectResponseDto project
) {
}