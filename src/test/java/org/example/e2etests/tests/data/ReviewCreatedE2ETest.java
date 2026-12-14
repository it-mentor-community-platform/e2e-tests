package org.example.e2etests.tests.data;

import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jwts;
import lombok.extern.slf4j.Slf4j;
import org.example.e2etests.dto.CreateProjectRequest;
import org.example.e2etests.dto.CreateReviewRequest;
import org.example.e2etests.dto.ReviewResponseDto;
import org.example.e2etests.tests.base.E2eTestBase;
import org.example.e2etests.util.HttpHeadersTestUtils;
import org.example.e2etests.util.JwtTestUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.*;
import org.springframework.test.jdbc.JdbcTestUtils;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

@Slf4j
public class ReviewCreatedE2ETest extends E2eTestBase {

    private static final long PROJECT_AUTHOR_TELEGRAM_USER_ID = 123456789L;
    private static final String PROJECT_AUTHOR_TELEGRAM_USERNAME = "e2e_project_author";
    private static final String PROJECT_AUTHOR_GITHUB_PROFILE_URL = "https://github.com/e2e-project-author";
    private static final String PROJECT_GITHUB_REPOSITORY_URL = "https://github.com/e2e-project-author/currency-exchange-e2e";

    private static final String REVIEW_GIST_URL = "https://gist.github.com/e2e-reviewer/8f4d2a6c9b1e7f305a8d4c2b6e9f1a73";

    private static final String PROGRAMMING_LANGUAGE = "java";
    private static final String ROADMAP_PROJECT = "currency-exchange";
    private static final String PROJECT_SOURCE_TYPE = "TELEGRAM_BOT";

    private static final String ACHIEVEMENT_TYPE_NAME = "FUTURE_MENTOR";
    private static final String GOOGLE_SHEETS_REVIEWS_RANGE = "Reviews!F:F";

    private static final List<String> TABLES_TO_TRUNCATE = List.of(
            AUTH_SERVICE_USERS_TABLE,
            PROFILE_SERVICE_REVIEWS_TABLE,
            PROFILE_SERVICE_PROJECT_TABLE,
            PROFILE_SERVICE_ACHIEVEMENTS_TABLE,
            PROFILE_SERVICE_PROFILES_DETAILS_TABLE,
            PROFILE_SERVICE_PROFILES_TABLE,
            PROJECT_SERVICE_REVIEWS_TABLE,
            PROJECT_SERVICE_PROJECTS_TABLE
    );

    @BeforeEach
    void setUp() {
        truncateTables(TABLES_TO_TRUNCATE);

        assertTableIsEmpty(PROJECT_SERVICE_REVIEWS_TABLE);
        assertTableIsEmpty(PROFILE_SERVICE_REVIEWS_TABLE);
        assertTableIsEmpty(PROFILE_SERVICE_ACHIEVEMENTS_TABLE);
        assertTableIsEmpty(PROJECT_SERVICE_PROJECTS_TABLE);
    }

    @Test
    void shouldCreateReviewAndGrantFutureMentorAchievementToReviewer() {
        createProjectAuthorProfile();
        createProjectViaInternalEndpoint();

        String reviewerAccessToken = authenticateViaTelegram(telegramInitData);
        long reviewerTelegramUserId = extractTelegramUserIdFrom(parseJwt(reviewerAccessToken));

        assertThat(reviewerTelegramUserId)
                .as("Project author and reviewer must be different users")
                .isNotEqualTo(PROJECT_AUTHOR_TELEGRAM_USER_ID);

        submitReviewViaFrontend(reviewerAccessToken);

        await().atMost(30, TimeUnit.SECONDS).ignoreExceptions()
                .untilAsserted(() -> assertReviewPersistedInProjectService(reviewerTelegramUserId));

        await().atMost(30, TimeUnit.SECONDS).ignoreExceptions()
                .untilAsserted(() -> assertReviewPersistedInProfileService(reviewerTelegramUserId));

        await().atMost(30, TimeUnit.SECONDS).ignoreExceptions()
                .untilAsserted(() -> assertFutureMentorAchievementEarned(reviewerTelegramUserId));

        await().atMost(60, TimeUnit.SECONDS).ignoreExceptions()
                .untilAsserted(this::assertReviewExportedToGoogleSheets);
    }

    private void createProjectAuthorProfile() {
        Long profileId = jdbcTemplate.queryForObject(
                """
                        INSERT INTO profile_service.profiles (telegram_user_id)
                        VALUES (?)
                        RETURNING id
                        """,
                Long.class, PROJECT_AUTHOR_TELEGRAM_USER_ID);

        jdbcTemplate.update(
                """
                        INSERT INTO profile_service.profiles_details
                            (profile_id, detail_name, detail_value)
                        VALUES (?, ?, ?)
                        """,
                profileId, "github_profile_url", PROJECT_AUTHOR_GITHUB_PROFILE_URL);

        jdbcTemplate.update(
                """
                        INSERT INTO profile_service.profiles_details
                            (profile_id, detail_name, detail_value)
                        VALUES (?, ?, ?)
                        """,
                profileId, "telegram_url", "https://t.me/" + PROJECT_AUTHOR_TELEGRAM_USERNAME);
    }

    private void createProjectViaInternalEndpoint() {
        CreateProjectRequest requestBody = CreateProjectRequest.builder()
                .authorTelegramUserId(PROJECT_AUTHOR_TELEGRAM_USER_ID)
                .authorTelegramUsername(PROJECT_AUTHOR_TELEGRAM_USERNAME)
                .githubRepositoryUrl(PROJECT_GITHUB_REPOSITORY_URL)
                .programmingLanguage(PROGRAMMING_LANGUAGE)
                .roadmapProject(ROADMAP_PROJECT)
                .projectSourceType(PROJECT_SOURCE_TYPE)
                .build();

        String adminJwt = JwtTestUtils.getAdminJWT(jwtSecret);
        HttpEntity<CreateProjectRequest> requestEntity = new HttpEntity<>(requestBody, HttpHeadersTestUtils.createHeaders(adminJwt));

        ResponseEntity<String> response = testRestTemplate.postForEntity(
                "http://" + projectService.getHost() + ":"
                        + projectService.getMappedPort(8080)
                        + "/api/project/internal/project",
                requestEntity, String.class
        );

        assertEquals(HttpStatus.CREATED, response.getStatusCode());

        String whereClause = "github_repository_url='%s'".formatted(PROJECT_GITHUB_REPOSITORY_URL);

        await().atMost(30, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(() ->
                        assertTableHasOneRecord(PROJECT_SERVICE_PROJECTS_TABLE, whereClause)
                );
    }

    private String authenticateViaTelegram(String initData) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);

        Map<String, String> requestBody = Collections.singletonMap("initDataRaw", initData);
        HttpEntity<Map<String, String>> requestEntity = new HttpEntity<>(requestBody, headers);

        ResponseEntity<String> response = testRestTemplate.postForEntity(AUTH_ENDPOINT, requestEntity, String.class);
        assertEquals(HttpStatus.OK, response.getStatusCode());

        String accessToken = response.getHeaders().getFirst("X-Access-Token");
        assertThat(accessToken).isNotBlank();

        long telegramUserId = extractTelegramUserIdFrom(parseJwt(accessToken));
        String whereClause = "telegram_user_id='%s'".formatted(telegramUserId);

        assertTableHasOneRecord(AUTH_SERVICE_USERS_TABLE, whereClause);

        await().atMost(30, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(() -> assertTableHasOneRecord(PROFILE_SERVICE_PROFILES_TABLE, whereClause));

        return accessToken;
    }

    private void submitReviewViaFrontend(String reviewerAccessToken) {
        CreateReviewRequest requestBody = CreateReviewRequest.builder()
                .projectGithubRepositoryUrl(PROJECT_GITHUB_REPOSITORY_URL)
                .reviewUrl(REVIEW_GIST_URL)
                .build();

        HttpEntity<CreateReviewRequest> requestEntity =
                new HttpEntity<>(requestBody, HttpHeadersTestUtils.createHeaders(reviewerAccessToken));
        ResponseEntity<ReviewResponseDto> response =
                testRestTemplate.postForEntity(PROJECT_REVIEW_FRONTEND_ENDPOINT, requestEntity, ReviewResponseDto.class);

        assertEquals(HttpStatus.CREATED, response.getStatusCode());
        ReviewResponseDto responseBody = response.getBody();
        assertNotNull(responseBody, "Response body should not be null");
        assertThat(responseBody.reviewerTelegramUserId()).isNotEqualTo(PROJECT_AUTHOR_TELEGRAM_USER_ID);
        assertThat(responseBody.url()).isEqualTo(REVIEW_GIST_URL);
        assertNotNull(responseBody.project(), "Project should not be null");
        assertThat(responseBody.project().githubRepositoryUrl()).isEqualTo(PROJECT_GITHUB_REPOSITORY_URL);
    }

    private void assertReviewPersistedInProjectService(long reviewerTelegramUserId) {
        Integer count = jdbcTemplate.queryForObject(
                """
                        SELECT COUNT(*)
                        FROM project_service.reviews r
                        JOIN project_service.projects p ON p.id = r.project_id
                        WHERE p.github_repository_url = ?
                          AND r.reviewer_telegram_user_id = ?
                          AND r.url = ?
                        """,
                Integer.class, PROJECT_GITHUB_REPOSITORY_URL, reviewerTelegramUserId, REVIEW_GIST_URL);
        assertThat(count).isEqualTo(1);
    }

    private void assertReviewPersistedInProfileService(long reviewerTelegramUserId) {
        Integer count = jdbcTemplate.queryForObject(
                """
                        SELECT COUNT(*)
                        FROM profile_service.reviews
                        WHERE reviewer_telegram_user_id = ?
                          AND url = ?
                        """,
                Integer.class, reviewerTelegramUserId, REVIEW_GIST_URL);
        assertThat(count).isEqualTo(1);
    }

    private void assertFutureMentorAchievementEarned(long reviewerTelegramUserId) {
        Integer count = jdbcTemplate.queryForObject(
                """
                        SELECT COUNT(*)
                        FROM profile_service.achievements a
                        JOIN profile_service.profiles p ON p.id = a.profile_id
                        WHERE p.telegram_user_id = ?
                          AND a.achievement_type = ?
                        """,
                Integer.class, reviewerTelegramUserId, ACHIEVEMENT_TYPE_NAME);
        assertThat(count).isEqualTo(1);
    }

    private void assertReviewExportedToGoogleSheets() throws IOException {
        List<List<Object>> rows = googleSheetsHelper.readSheet(testSpreadsheetId, GOOGLE_SHEETS_REVIEWS_RANGE);
        assertThat(rows).as("Reviews sheet should contain the submitted review URL").isNotNull();
        assertThat(rows.stream()
                .anyMatch(row -> row.contains(REVIEW_GIST_URL)))
                .as("Review URL should be present in Reviews sheet")
                .isTrue();
    }

    private void assertTableHasOneRecord(String tableName, String whereClause) {
        int count = JdbcTestUtils.countRowsInTableWhere(jdbcTemplate, tableName, whereClause);
        assertThat(count).isOne();
    }

    private Claims parseJwt(String token) {
        return Jwts.parser()
                .verifyWith(JwtTestUtils.secretKey(jwtSecret))
                .build()
                .parseSignedClaims(token)
                .getPayload();
    }

    private Long extractTelegramUserIdFrom(Claims claims) {
        assertThat(claims.getSubject()).isNotBlank();
        return Long.parseLong(claims.getSubject());
    }
}