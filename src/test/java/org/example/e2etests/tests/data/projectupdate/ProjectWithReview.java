package org.example.e2etests.tests.data.projectupdate;

import org.example.e2etests.dto.ProjectResponseDto;
import org.example.e2etests.dto.ReviewResponseDto;

public record ProjectWithReview(
        String githubRepositoryUrl,
        String reviewUrl,
        ProjectResponseDto project,
        ReviewResponseDto review
) {
}