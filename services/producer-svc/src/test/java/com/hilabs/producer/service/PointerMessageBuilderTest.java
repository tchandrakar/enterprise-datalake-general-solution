package com.hilabs.producer.service;

import com.hilabs.producer.config.ProducerProperties;
import com.hilabs.producer.config.ProducerProperties.DatasetMapping;
import com.hilabs.producer.model.IngestMode;
import com.hilabs.producer.model.PointerMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Exercises the filename -> dataset_id mapping table and the version-inference logic.
 * Keeps the unit pure: no Spring context, no Kafka, no S3.
 */
class PointerMessageBuilderTest {

    private PointerMessageBuilder builder;

    @BeforeEach
    void setUp() {
        ProducerProperties props = new ProducerProperties();
        props.setProducerId("producer-svc@junit");
        props.setDatasetMapping(List.of(
                mapping("^npidata_pfile_.*\\.csv$", "nppes_npi_monthly", "csv", IngestMode.FULL_SNAPSHOT, null),
                mapping("^othername_pfile_.*\\.csv$", "nppes_othername", "csv", IngestMode.FULL_SNAPSHOT, null),
                mapping("^DAC_NationalDownloadableFile.*\\.csv$", "dac_national", "csv", IngestMode.FULL_SNAPSHOT, null),
                mapping("^OP_DTL_GNRL_PGYR.*\\.csv$", "op_general_payments_yearly", "csv", IngestMode.FULL_SNAPSHOT, null),
                mapping("^NPPES_Data_Dissemination_.*\\.zip$", "nppes_npi_monthly", "zip",
                        IngestMode.FULL_SNAPSHOT, "npidata_pfile.csv")));
        props.setTopics(Map.of(
                "nppes_npi_monthly", "ingest.events.nppes",
                "nppes_othername", "ingest.events.nppes",
                "dac_national", "ingest.events.dac",
                "op_general_payments_yearly", "ingest.events.openpayments"));

        builder = new PointerMessageBuilder(props);
        builder.compile();
    }

    @Test
    @DisplayName("npidata_pfile_*.csv routes to nppes_npi_monthly")
    void nppesNpiFile() {
        Optional<PointerMessageBuilder.MappingMatch> match =
                builder.match("npidata_pfile_20050523-20260510.csv");
        assertThat(match).isPresent();
        assertThat(match.get().datasetId()).isEqualTo("nppes_npi_monthly");
        assertThat(match.get().format()).isEqualTo("csv");
        assertThat(match.get().ingestMode()).isEqualTo(IngestMode.FULL_SNAPSHOT);
    }

    @Test
    @DisplayName("DAC file routes to dac_national")
    void dacFile() {
        var match = builder.matchOrThrow("DAC_NationalDownloadableFile.csv");
        assertThat(match.datasetId()).isEqualTo("dac_national");
    }

    @Test
    @DisplayName("Open Payments yearly file routes to op_general_payments_yearly")
    void openPaymentsFile() {
        var match = builder.matchOrThrow("OP_DTL_GNRL_PGYR2024_P06302025_06182025.csv");
        assertThat(match.datasetId()).isEqualTo("op_general_payments_yearly");
    }

    @Test
    @DisplayName("Bare NPPES zip carries primary_file_in_zip from the mapping")
    void nppesZipCarriesPrimaryFile() {
        var match = builder.matchOrThrow("NPPES_Data_Dissemination_May_2026_V2.zip");
        assertThat(match.datasetId()).isEqualTo("nppes_npi_monthly");
        assertThat(match.format()).isEqualTo("zip");
        assertThat(match.primaryFileInZip()).isEqualTo("npidata_pfile.csv");
    }

    @Test
    @DisplayName("Unknown filename has no mapping and matchOrThrow surfaces it")
    void unknownFilenameThrows() {
        assertThat(builder.match("totally_random_file.txt")).isEmpty();
        assertThatThrownBy(() -> builder.matchOrThrow("totally_random_file.txt"))
                .hasMessageContaining("No dataset mapping");
    }

    @Test
    @DisplayName("NPPES filename version inference uses the trailing yyyymmdd")
    void inferNppesVersion() {
        String v = builder.inferVersion("npidata_pfile_20050523-20260510.csv", "nppes_npi_monthly");
        assertThat(v).isEqualTo("2026-05");
    }

    @Test
    @DisplayName("Open Payments version preserves PGYR + publication date")
    void inferOpenPaymentsVersion() {
        String v = builder.inferVersion("OP_DTL_GNRL_PGYR2024_P06302025_06182025.csv",
                "op_general_payments_yearly");
        assertThat(v).isEqualTo("PGYR2024_P06302025");
    }

    @Test
    @DisplayName("Full envelope build populates schema_version, UUID event_id, and S3 path verbatim")
    void buildEnvelope() {
        var match = builder.matchOrThrow("npidata_pfile_20050523-20260510.csv");
        PointerMessage msg = builder.build(
                "npidata_pfile_20050523-20260510.csv",
                match,
                "s3a://landing/nppes_npi_monthly/2026/05/npidata_pfile_20050523-20260510.csv",
                "d41d8cd98f00b204e9800998ecf8427e",
                7_600_000L,
                null,
                null);

        assertThat(msg.getSchemaVersion()).isEqualTo("1.0");
        assertThat(msg.getEventId()).matches(
                "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$");
        assertThat(msg.getDatasetId()).isEqualTo("nppes_npi_monthly");
        assertThat(msg.getDatasetVersion()).isEqualTo("2026-05");
        assertThat(msg.getS3Path()).startsWith("s3a://landing/");
        assertThat(msg.getChecksumMd5()).isEqualTo("d41d8cd98f00b204e9800998ecf8427e");
        assertThat(msg.getIngestMode()).isEqualTo(IngestMode.FULL_SNAPSHOT);
        assertThat(msg.getEventTs()).isNotNull();
        assertThat(msg.getRowCountHint()).isEqualTo(7_600_000L);
    }

    @Test
    @DisplayName("Object key follows <dataset_id>/<yyyy>/<MM>/<filename>")
    void objectKeyLayout() {
        String key = builder.objectKey("foo.csv", "dac_national");
        assertThat(key).matches("^dac_national/\\d{4}/\\d{2}/foo\\.csv$");
    }

    private static DatasetMapping mapping(String pattern,
                                          String datasetId,
                                          String format,
                                          IngestMode mode,
                                          String primaryFileInZip) {
        DatasetMapping dm = new DatasetMapping();
        dm.setPattern(pattern);
        dm.setDatasetId(datasetId);
        dm.setFormat(format);
        dm.setIngestMode(mode);
        dm.setPrimaryFileInZip(primaryFileInZip);
        return dm;
    }
}
