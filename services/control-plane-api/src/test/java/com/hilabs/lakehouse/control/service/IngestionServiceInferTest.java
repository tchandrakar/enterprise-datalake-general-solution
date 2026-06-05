package com.hilabs.lakehouse.control.service;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Filename -> dataset_id inference is the only piece of logic in
 * IngestionService that runs without producer-svc reachable, so we lock it
 * down here. The expected values match the dataset enum in
 * schemas/pointer-message.schema.json.
 */
class IngestionServiceInferTest {

    @Test
    void nppesMonthlyNpi() {
        assertEquals("nppes_npi_monthly",
                IngestionService.__inferDatasetIdForTest("npidata_pfile_20050523-20260510.csv"));
    }

    @Test
    void nppesOtherName() {
        assertEquals("nppes_othername",
                IngestionService.__inferDatasetIdForTest("othername_pfile_20050523-20260510.csv"));
    }

    @Test
    void nppesPracticeLocation() {
        assertEquals("nppes_pracloc",
                IngestionService.__inferDatasetIdForTest("pl_pfile_20050523-20260510.csv"));
    }

    @Test
    void nppesEndpoint() {
        assertEquals("nppes_endpoint",
                IngestionService.__inferDatasetIdForTest("endpoint_pfile_20050523-20260510.csv"));
    }

    @Test
    void dacNational() {
        assertEquals("dac_national",
                IngestionService.__inferDatasetIdForTest("DAC_NationalDownloadableFile.csv"));
    }

    @Test
    void openPaymentsGeneral() {
        assertEquals("op_general_payments_yearly",
                IngestionService.__inferDatasetIdForTest("OP_DTL_GNRL_PGYR2024_P01232026_01102026.csv"));
    }

    @Test
    void unknownReturnsNull() {
        assertNull(IngestionService.__inferDatasetIdForTest("readme.txt"));
    }
}
