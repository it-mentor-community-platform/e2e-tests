package org.example.e2etests.tests.data;

import java.time.Duration;
import java.util.Set;

import org.awaitility.core.ThrowingRunnable;
import org.example.e2etests.config.DataImporterClient;
import org.example.e2etests.tests.base.E2eTestBase;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import static org.awaitility.Awaitility.await;
import static org.example.e2etests.dto.DataImportRequest.DataImportType;

public class QuestionsImportFlowE2eTest extends E2eTestBase {

    private static final Set<String> TABLES_TO_TRUNCATE = Set.of(
            INTERVAL_REPETITION_SERVICE_QUESTIONS_TABLE,
            INTERVAL_REPETITION_SERVICE_CATEGORIES_TABLE,
            INTERVAL_REPETITION_SERVICE_SPECIALIZATIONS_TABLE
    );

    @Autowired
    private DataImporterClient importerClient;

    @BeforeEach
    void cleanTables() {
        truncateTables(TABLES_TO_TRUNCATE);
    }

    @Test
    void shouldImportQuestionsForRepetition() {
        assertTableIsEmpty(INTERVAL_REPETITION_SERVICE_QUESTIONS_TABLE);
        assertTableIsEmpty(INTERVAL_REPETITION_SERVICE_CATEGORIES_TABLE);
        assertTableIsEmpty(INTERVAL_REPETITION_SERVICE_SPECIALIZATIONS_TABLE);

        importerClient.importByType(DataImportType.QUESTIONS);

        executeWithAwait(60, () ->
                assertTableHasRecords(INTERVAL_REPETITION_SERVICE_QUESTIONS_TABLE)
        );
    }

    private void executeWithAwait(int second, ThrowingRunnable throwingRunnable) {
        await()
                .atMost(Duration.ofSeconds(second))
                .pollInterval(Duration.ofSeconds(3))
                .untilAsserted(throwingRunnable);
    }
}
