package org.example.e2etests.tests.data.projectupdate;

import org.example.e2etests.dto.CreateProjectRequest;
import org.example.e2etests.dto.CreateReviewRequest;
import org.example.e2etests.dto.ProjectResponseDto;
import org.example.e2etests.dto.ReviewResponseDto;
import org.example.e2etests.tests.base.E2eTestBase;
import org.example.e2etests.util.JwtTestUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.io.IOException;
import java.time.Duration;
import java.util.*;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;
import static org.awaitility.Awaitility.await;
import static org.example.e2etests.util.HttpHeadersTestUtils.createHeaders;

public class ProjectUpdatedE2eTest extends E2eTestBase {

    private static final long AUTHOR_TELEGRAM_USER_ID = 900000001L;
    private static final long REVIEWER_TELEGRAM_USER_ID = 900000002L;

    private static final int PROJECTS_REPOSITORY_NAME_COLUMN = 3;
    private static final int PROJECTS_REPOSITORY_URL_COLUMN = 4;
    private static final int PROJECTS_GITHUB_USERNAME_COLUMN = 5;
    private static final int PROJECTS_GITHUB_PROFILE_URL_COLUMN = 6;

    private static final int REVIEWS_REPOSITORY_URL_COLUMN = 3;
    private static final int REVIEWS_REVIEW_URL_COLUMN = 5;

    private static final String AUTHOR_TELEGRAM_USERNAME = "e2e_project_author";
    private static final String REVIEWER_TELEGRAM_USERNAME = "e2e_project_reviewer";

    private static final String PROJECTS_RANGE = "Projects!A:ZZ";
    private static final String REVIEWS_RANGE = "Reviews!A:ZZ";

    private static final String PROJECT_UPDATE_FRONTEND_ENDPOINT = "/api/project/projects/{id}";

    private static final Set<String> TABLES_TO_TRUNCATE = Set.of(
            PROJECT_SERVICE_REVIEWS_TABLE,
            PROJECT_SERVICE_PROJECTS_TABLE,
            PROFILE_SERVICE_PROJECT_TABLE,
            PROFILE_SERVICE_PROFILES_TABLE,
            BOT_ADAPTER_TELEGRAM_BOT_TASKS_TABLE
    );

    private String authorToken;
    private String reviewerToken;

    @BeforeEach
    void setUp() {
        truncateTables(TABLES_TO_TRUNCATE);

        createProfile(AUTHOR_TELEGRAM_USER_ID, AUTHOR_TELEGRAM_USERNAME);
        createProfile(REVIEWER_TELEGRAM_USER_ID, REVIEWER_TELEGRAM_USERNAME);

        authorToken = JwtTestUtils.createToken(
                jwtSecret,
                AUTHOR_TELEGRAM_USER_ID,
                "STUDENT",
                AUTHOR_TELEGRAM_USERNAME
        );

        reviewerToken = JwtTestUtils.createToken(
                jwtSecret,
                REVIEWER_TELEGRAM_USER_ID,
                "MENTOR",
                REVIEWER_TELEGRAM_USERNAME
        );
    }

    @Test
    void shouldUpdateProjectRepositoryUrlInDatabaseAndGoogleSheets() throws IOException {
        String randomUUID = UUID.randomUUID().toString();

        String previousGithubRepositoryUrl = "https://github.com/e2e-project-author/hangman-".concat(randomUUID);
        String controlGithubRepositoryUrl = "https://github.com/e2e-project-author/hangman-control-".concat(randomUUID);

        String updatedGithubUsername = "e2e-updated-owner";
        String updatedRepositoryName = "hangman-updated-".concat(randomUUID);
        String updatedGithubRepositoryUrl = "https://github.com/%s/%s".formatted(updatedGithubUsername, updatedRepositoryName);

        ProjectWithReview target = createProjectWithReview(previousGithubRepositoryUrl);
        ProjectWithReview control = createProjectWithReview(controlGithubRepositoryUrl);

        awaitInitialData(target, control);

        ProjectUpdateSnapshot before = readSnapshot();

        assertInitialState(before, target, control);

        ProjectUpdateSnapshot expected = buildExpectedSnapshot(
                before,
                target,
                updatedGithubUsername,
                updatedRepositoryName
        );

        ProjectResponseDto updatedProject = updateProjectViaGateway(target.project().id(), updatedGithubRepositoryUrl);

        assertUpdatedProjectResponse(
                updatedProject,
                target.project(),
                updatedGithubRepositoryUrl
        );

        assertDatabaseState(expected);
        awaitSheetsState(expected);
    }

    private void createProfile(long telegramUserId, String telegramUsername) {
        Long profileId = jdbcTemplate.queryForObject(
                """
                         INSERT INTO profile_service.profiles(telegram_user_id)
                         VALUES(?)
                         RETURNING id    
                        """,
                Long.class,
                telegramUserId
        );

        jdbcTemplate.update(
                """
                         INSERT INTO profile_service.profiles_details(profile_id, detail_name, detail_value)
                         VALUES(?,?,?)
                        """,
                profileId,
                "telegram_url",
                "https://t.me/".concat(telegramUsername)
        );
    }

    private ProjectWithReview createProjectWithReview(String githubRepositoryUrl) {
        String reviewUrl = githubRepositoryUrl.concat("/pull/1");

        ProjectResponseDto project = createProjectViaGateway(githubRepositoryUrl);
        ReviewResponseDto review = createReviewViaGateway(project, reviewUrl);

        return new ProjectWithReview(
                githubRepositoryUrl,
                reviewUrl,
                project,
                review
        );
    }

    private ProjectResponseDto createProjectViaGateway(String githubRepositoryUrl) {
        CreateProjectRequest requestBody = CreateProjectRequest.builder()
                .githubRepositoryUrl(githubRepositoryUrl)
                .programmingLanguage("Java")
                .roadmapProject("HANGMAN")
                .build();

        HttpEntity<CreateProjectRequest> request =
                new HttpEntity<>(requestBody, createHeaders(authorToken));

        ResponseEntity<ProjectResponseDto> response =
                testRestTemplate.postForEntity(
                        PROJECT_FRONTEND_ENDPOINT,
                        request,
                        ProjectResponseDto.class
                );

        assertThat(response.getStatusCode())
                .as("Create project response: %s", response.getBody())
                .isEqualTo(HttpStatus.CREATED);

        ProjectResponseDto project = response.getBody();

        assertThat(project).isNotNull();
        assertThat(project.id()).isPositive();

        return project;
    }

    private ReviewResponseDto createReviewViaGateway(ProjectResponseDto project, String reviewUrl) {
        CreateReviewRequest requestBody = CreateReviewRequest.builder()
                .projectGithubRepositoryUrl(project.githubRepositoryUrl())
                .reviewUrl(reviewUrl)
                .build();

        HttpEntity<CreateReviewRequest> request = new HttpEntity<>(requestBody, createHeaders(reviewerToken));

        ResponseEntity<ReviewResponseDto> response = testRestTemplate.postForEntity(
                PROJECT_REVIEW_FRONTEND_ENDPOINT,
                request,
                ReviewResponseDto.class
        );

        assertThat(response.getStatusCode())
                .as("Create review response: %s", response.getBody())
                .isEqualTo(HttpStatus.CREATED);

        ReviewResponseDto review = response.getBody();

        assertThat(review).isNotNull();
        assertThat(review.id()).isPositive();

        return review;
    }

    private void awaitInitialData(ProjectWithReview target, ProjectWithReview control) {
        awaitReviewNotificationPersisted(target.reviewUrl());
        awaitReviewNotificationPersisted(control.reviewUrl());

        awaitSheetRows(
                PROJECTS_RANGE,
                PROJECTS_REPOSITORY_URL_COLUMN,
                target.githubRepositoryUrl(),
                control.githubRepositoryUrl()
        );

        awaitSheetRows(
                REVIEWS_RANGE,
                REVIEWS_REVIEW_URL_COLUMN,
                target.reviewUrl(),
                control.reviewUrl()
        );
    }

    private void awaitReviewNotificationPersisted(String reviewUrl) {
        await()
                .atMost(Duration.ofSeconds(30))
                .pollInterval(Duration.ofSeconds(1))
                .untilAsserted(() -> {
                    Long taskCount = jdbcTemplate.queryForObject(
                            """
                                    SELECT COUNT(*)
                                    FROM telegram_bot_adapter.telegram_bot_tasks
                                    WHERE task_type = ?
                                      AND payload::jsonb ->> 'url' = ?
                                    """,
                            Long.class,
                            NOTIFICATIONS_STUDENTS_REVIEW_SUBMITTED_TOPIC,
                            reviewUrl
                    );

                    assertThat(taskCount)
                            .as("Notification for review %s", reviewUrl)
                            .isPositive();
                });
    }

    private void awaitSheetRows(String range, int columnIndex, String... expectedValues) {
        await()
                .atMost(Duration.ofSeconds(30))
                .pollInterval(Duration.ofSeconds(1))
                .untilAsserted(() -> {
                    List<List<Object>> rows = readSheetSnapshot(range);

                    for (String expectedValue : expectedValues) {
                        assertThat(rows)
                                .as("Row in %s for %s", range, expectedValue)
                                .filteredOn(row ->
                                        row.size() > columnIndex
                                                && expectedValue.equals(row.get(columnIndex)))
                                .hasSize(1);
                    }
                });
    }

    private List<List<Object>> readSheetSnapshot(String range) throws IOException {
        List<List<Object>> rows = googleSheetsHelper.readSheetWithFormulas(testSpreadsheetId, range);

        return rows == null ? List.of() : rows;
    }

    private ProjectUpdateSnapshot readSnapshot() throws IOException {
        List<List<Object>> projectsInSheets = readSheetSnapshot(PROJECTS_RANGE);
        List<List<Object>> reviewsInSheets = readSheetSnapshot(REVIEWS_RANGE);

        List<Map<String, Object>> projectsInDatabase = readProjectsFromDatabase();
        List<Map<String, Object>> reviewsInDatabase = readReviewsFromDatabase();

        return new ProjectUpdateSnapshot(
                projectsInDatabase,
                reviewsInDatabase,
                projectsInSheets,
                reviewsInSheets
        );
    }

    private List<Map<String, Object>> readProjectsFromDatabase() {
        return jdbcTemplate.queryForList("""
                SELECT *
                FROM project_service.projects
                ORDER BY id
                """);
    }

    private List<Map<String, Object>> readReviewsFromDatabase() {
        return jdbcTemplate.queryForList("""
                SELECT *
                FROM project_service.reviews
                ORDER BY id
                """);
    }

    private void assertInitialState(ProjectUpdateSnapshot before, ProjectWithReview target, ProjectWithReview control) {
        assertThat(before.projectsInDatabase())
                .as("DB project count before update")
                .hasSize(2);

        assertThat(before.reviewsInDatabase())
                .as("DB review count before update")
                .hasSize(2);

        for (ProjectWithReview preparedProject : List.of(target, control)) {
            assertInitialProjectInDatabase(
                    before.projectsInDatabase(),
                    preparedProject.project().id(),
                    preparedProject.githubRepositoryUrl()
            );

            assertInitialReviewInDatabase(
                    before.reviewsInDatabase(),
                    preparedProject.review().id(),
                    preparedProject.project().id(),
                    preparedProject.reviewUrl()
            );
        }

        List<Object> targetReviewRow = findSheetRow(
                before.reviewsInSheets(),
                REVIEWS_REVIEW_URL_COLUMN,
                target.reviewUrl()
        );

        assertThat(targetReviewRow.get(REVIEWS_REPOSITORY_URL_COLUMN))
                .as("Original repository URL in review row")
                .isEqualTo(target.githubRepositoryUrl());
    }

    private void assertInitialProjectInDatabase(List<Map<String, Object>> projects, long projectId, String githubRepositoryUrl) {
        assertThat(projects)
                .as("Initial DB project %s", projectId)
                .filteredOn(row -> Long.valueOf(projectId).equals(row.get("id")))
                .singleElement()
                .satisfies(project -> assertThat(project).contains(
                        entry("author_telegram_user_id", AUTHOR_TELEGRAM_USER_ID),
                        entry("github_repository_url", githubRepositoryUrl),
                        entry("programming_language", "Java"),
                        entry("roadmap_project", "HANGMAN"),
                        entry("deployment_url", null)
                ));
    }

    private void assertInitialReviewInDatabase(List<Map<String, Object>> reviews, long reviewId, long projectId, String reviewUrl) {
        assertThat(reviews)
                .as("Initial DB review %s", reviewId)
                .filteredOn(row -> Long.valueOf(reviewId).equals(row.get("id")))
                .singleElement()
                .satisfies(review -> assertThat(review).contains(
                        entry("project_id", projectId),
                        entry("reviewer_telegram_user_id", REVIEWER_TELEGRAM_USER_ID),
                        entry("url", reviewUrl)
                ));
    }

    private List<Object> findSheetRow(List<List<Object>> snapshot, int columnIndex, String expectedValue) {
        List<List<Object>> matchingRows = snapshot.stream()
                .filter(row -> row.size() > columnIndex && expectedValue.equals(row.get(columnIndex)))
                .toList();

        assertThat(matchingRows)
                .as("Row for %s at column index %s", expectedValue, columnIndex)
                .hasSize(1);

        return matchingRows.getFirst();
    }

    private ProjectUpdateSnapshot buildExpectedSnapshot(
            ProjectUpdateSnapshot before,
            ProjectWithReview target,
            String updatedGithubUsername,
            String updatedRepositoryName
    ) {
        String updatedGithubRepositoryUrl = "https://github.com/%s/%s".formatted(updatedGithubUsername, updatedRepositoryName);

        String updatedGithubProfileUrl = "https://github.com/".concat(updatedGithubUsername);

        List<Map<String, Object>> projectsInDatabase = buildExpectedProjectsInDatabase(
                before.projectsInDatabase(),
                target.project().id(),
                updatedGithubRepositoryUrl
        );

        List<List<Object>> projectsInSheets = copySheetSnapshot(before.projectsInSheets());

        List<Object> projectRow = findSheetRow(
                projectsInSheets,
                PROJECTS_REPOSITORY_URL_COLUMN,
                target.githubRepositoryUrl()
        );

        projectRow.set(PROJECTS_REPOSITORY_NAME_COLUMN, updatedRepositoryName);
        projectRow.set(PROJECTS_REPOSITORY_URL_COLUMN, updatedGithubRepositoryUrl);
        projectRow.set(PROJECTS_GITHUB_USERNAME_COLUMN, updatedGithubUsername);
        projectRow.set(PROJECTS_GITHUB_PROFILE_URL_COLUMN, updatedGithubProfileUrl);

        List<List<Object>> reviewsInSheets = copySheetSnapshot(before.reviewsInSheets());

        List<Object> reviewRow = findSheetRow(
                reviewsInSheets,
                REVIEWS_REVIEW_URL_COLUMN,
                target.reviewUrl()
        );

        reviewRow.set(REVIEWS_REPOSITORY_URL_COLUMN, updatedGithubRepositoryUrl);

        return new ProjectUpdateSnapshot(
                projectsInDatabase,
                before.reviewsInDatabase(),
                projectsInSheets,
                reviewsInSheets
        );
    }

    private List<Map<String, Object>> buildExpectedProjectsInDatabase(
            List<Map<String, Object>> projectsBeforeUpdate,
            long projectId,
            String updatedGithubRepositoryUrl
    ) {
        List<Map<String, Object>> expectedProjects = new ArrayList<>();

        for (Map<String, Object> project : projectsBeforeUpdate) {
            Map<String, Object> expectedProject = new LinkedHashMap<>(project);

            if (Long.valueOf(projectId).equals(expectedProject.get("id"))) {
                expectedProject.put("github_repository_url", updatedGithubRepositoryUrl);
            }

            expectedProjects.add(expectedProject);
        }

        return expectedProjects;
    }

    private List<List<Object>> copySheetSnapshot(List<List<Object>> snapshot) {
        List<List<Object>> copy = new ArrayList<>();

        for (List<Object> row : snapshot) {
            copy.add(new ArrayList<>(row));
        }

        return copy;
    }

    private ProjectResponseDto updateProjectViaGateway(long projectId, String githubRepositoryUrl) {
        HttpEntity<Map<String, String>> request = new HttpEntity<>(
                Map.of("github_repository_url", githubRepositoryUrl),
                createHeaders(authorToken)
        );

        ResponseEntity<ProjectResponseDto> response = testRestTemplate.exchange(
                PROJECT_UPDATE_FRONTEND_ENDPOINT,
                HttpMethod.PATCH,
                request,
                ProjectResponseDto.class,
                projectId
        );

        assertThat(response.getStatusCode())
                .as("PATCH response: %s", response.getBody())
                .isEqualTo(HttpStatus.OK);

        ProjectResponseDto updatedProject = response.getBody();

        assertThat(updatedProject).isNotNull();

        return updatedProject;
    }

    private void assertUpdatedProjectResponse(ProjectResponseDto actual, ProjectResponseDto before, String updatedGithubRepositoryUrl) {
        ProjectResponseDto expected = new ProjectResponseDto(
                before.id(),
                before.authorTelegramUserId(),
                updatedGithubRepositoryUrl,
                before.programmingLanguage(),
                before.roadmapProject(),
                before.addedTimestamp(),
                before.deploymentUrl()
        );

        assertThat(actual)
                .as("Updated project response")
                .isEqualTo(expected);
    }

    private void assertDatabaseState(ProjectUpdateSnapshot expected) {
        assertThat(readProjectsFromDatabase())
                .as("DB projects after update")
                .isEqualTo(expected.projectsInDatabase());

        assertThat(readReviewsFromDatabase())
                .as("DB reviews unchanged")
                .isEqualTo(expected.reviewsInDatabase());
    }

    private void awaitSheetsState(ProjectUpdateSnapshot expected) {
        await()
                .atMost(Duration.ofSeconds(30))
                .pollInterval(Duration.ofSeconds(1))
                .untilAsserted(() -> {
                    assertThat(readSheetSnapshot(PROJECTS_RANGE))
                            .as("Projects sheet after update")
                            .isEqualTo(expected.projectsInSheets());

                    assertThat(readSheetSnapshot(REVIEWS_RANGE))
                            .as("Reviews sheet after update")
                            .isEqualTo(expected.reviewsInSheets());
                });
    }
}