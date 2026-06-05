package com.hilabs.lakehouse.control.service;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Verifies the two pieces of pure mapping logic behind GET /api/v1/events that
 * are easy to misread: how an audit_event row's type+severity collapses to a
 * logical UI type, and how a batch's service/query identifiers resolve to a
 * medallion layer (which decides {bronze,silver,gold}_commit). The split of
 * gold-transformer / silver-transformer into many standalone services means the
 * layer inference must key off substrings, not exact service names.
 */
class EventsServiceMappingTest {

    // ---- mapEventType ----

    @Test
    void errorSeverityAlwaysWins() {
        assertEquals("error", EventsService.mapEventType("BRONZE_COMMIT", "ERROR"));
        assertEquals("error", EventsService.mapEventType("anything", "FATAL"));
    }

    @Test
    void medallionCommitsRouteByName() {
        assertEquals("gold_commit", EventsService.mapEventType("GOLD_MART_REFRESHED", "INFO"));
        assertEquals("silver_commit", EventsService.mapEventType("SILVER_MERGE_DONE", null));
        assertEquals("bronze_commit", EventsService.mapEventType("BRONZE_APPEND", "INFO"));
    }

    @Test
    void specialTypesAreRecognised() {
        assertEquals("dlq", EventsService.mapEventType("DLQ_ROW", "INFO"));
        assertEquals("schema_evolution", EventsService.mapEventType("SCHEMA_DRIFT", "INFO"));
        assertEquals("replay", EventsService.mapEventType("REPLAY_REQUESTED", "INFO"));
        assertEquals("job_lifecycle", EventsService.mapEventType("JOB_STARTED", "INFO"));
        assertEquals("maintenance", EventsService.mapEventType("COMPACTION_DONE", "INFO"));
        assertEquals("maintenance", EventsService.mapEventType("SNAPSHOT_EXPIRE", "INFO"));
    }

    @Test
    void unknownInfoFallsBackToMaintenance() {
        assertEquals("maintenance", EventsService.mapEventType("SOMETHING_ELSE", "INFO"));
        assertEquals("maintenance", EventsService.mapEventType(null, null));
    }

    // ---- medallionLayer ----

    @Test
    void layerInferredFromSplitServiceNames() {
        // post-split standalone services
        assertEquals("gold", EventsService.medallionLayer("gold-provider-directory", "gold.provider_directory"));
        assertEquals("silver", EventsService.medallionLayer("silver-fhir-practitioner", "silver.practitioner"));
        assertEquals("bronze", EventsService.medallionLayer("bronze-ingestor", "bronze.nppes_npi"));
    }

    @Test
    void layerInferredFromQueryWhenServiceAmbiguous() {
        assertEquals("gold", EventsService.medallionLayer("transformer", "gold.foo"));
        assertEquals("silver", EventsService.medallionLayer("worker", "silver.bar"));
    }

    @Test
    void goldTakesPrecedenceOverSilverAndBronze() {
        // a name carrying multiple hints resolves to the highest layer present
        assertEquals("gold", EventsService.medallionLayer("gold-from-silver-rollup", null));
    }

    @Test
    void defaultsToBronzeWhenNoHint() {
        assertEquals("bronze", EventsService.medallionLayer("producer-svc", "events"));
        assertEquals("bronze", EventsService.medallionLayer(null, null));
    }
}
