package com.hilabs.lakehouse.control.service;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies the JSON envelope we send to the Standalone master REST submit
 * API matches the documented contract (action / mainClass / sparkProperties
 * / environmentVariables). The master rejects unknown fields hard, so this
 * test guards us from silent breakage of the public Spark REST contract.
 */
class SparkMasterClientEnvelopeTest {

    @Test
    void envelopeHasRequiredFields() {
        SparkMasterClient.SubmitRequest req = new SparkMasterClient.SubmitRequest(
                "bronze-ingestor",
                "s3a://warehouse/_jars/bronze-ingestor-assembly.jar",
                "com.hilabs.lakehouse.bronze.BronzeIngestorApp",
                List.of("--profile", "docker"),
                "spark://spark-master:7077",
                "3.5.1",
                "file:/opt/spark-events",
                Map.of("spark.sql.shuffle.partitions", 4),
                Map.of("KAFKA_BOOTSTRAP", "kafka:29092"));

        Map<String, Object> env = SparkMasterClient.buildSubmitEnvelopeFor(req);

        assertEquals("CreateSubmissionRequest", env.get("action"));
        assertEquals(req.appResource(), env.get("appResource"));
        assertEquals(req.mainClass(), env.get("mainClass"));
        assertEquals(req.sparkVersion(), env.get("clientSparkVersion"));
        assertEquals(req.appArgs(), env.get("appArgs"));

        @SuppressWarnings("unchecked")
        Map<String, Object> props = (Map<String, Object>) env.get("sparkProperties");
        assertEquals("spark://spark-master:7077", props.get("spark.master"));
        assertEquals("bronze-ingestor", props.get("spark.app.name"));
        assertEquals("cluster", props.get("spark.submit.deployMode"));
        assertEquals("true", props.get("spark.driver.supervise"));
        assertEquals(4, props.get("spark.sql.shuffle.partitions"),
                "extra spark props must merge into sparkProperties");
        assertEquals("true", props.get("spark.eventLog.enabled"));
        assertEquals("file:/opt/spark-events", props.get("spark.eventLog.dir"));

        @SuppressWarnings("unchecked")
        Map<String, Object> envVars = (Map<String, Object>) env.get("environmentVariables");
        assertEquals("kafka:29092", envVars.get("KAFKA_BOOTSTRAP"));
    }

    @Test
    void appArgsDefaultToEmptyList() {
        SparkMasterClient.SubmitRequest req = new SparkMasterClient.SubmitRequest(
                "x", "s3a://x.jar", "Main", null,
                "spark://x:7077", "3.5.1", null, null, null);
        Map<String, Object> env = SparkMasterClient.buildSubmitEnvelopeFor(req);
        assertEquals(List.of(), env.get("appArgs"));
        @SuppressWarnings("unchecked")
        Map<String, Object> props = (Map<String, Object>) env.get("sparkProperties");
        assertTrue(!props.containsKey("spark.eventLog.enabled"),
                "eventLog only set when eventLogDir provided");
    }
}
