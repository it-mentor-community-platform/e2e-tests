package org.example.e2etests.tests.data.projectupdate;

import java.util.List;
import java.util.Map;

public record ProjectUpdateSnapshot(
        List<Map<String, Object>> projectsInDatabase,
        List<Map<String, Object>> reviewsInDatabase,
        List<List<Object>> projectsInSheets,
        List<List<Object>> reviewsInSheets
) {
}