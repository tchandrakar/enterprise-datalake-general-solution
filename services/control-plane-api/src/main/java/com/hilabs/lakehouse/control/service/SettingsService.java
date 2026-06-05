package com.hilabs.lakehouse.control.service;

import com.hilabs.lakehouse.control.config.ProducerProps;
import com.hilabs.lakehouse.control.config.SparkProps;
import com.hilabs.lakehouse.control.config.TrinoProps;
import com.hilabs.lakehouse.control.model.Settings;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Service;

import java.util.LinkedHashMap;
import java.util.Map;

@Service
@RequiredArgsConstructor
public class SettingsService {

    private final Environment env;
    private final IcebergService iceberg;
    private final KafkaService kafka;
    private final TrinoProps trinoProps;
    private final SparkProps sparkProps;
    private final ProducerProps producerProps;

    @Value("${spring.application.name:control-plane-api}") private String appName;
    @Value("${springdoc.api-docs.path:/api/openapi}") private String openApiPath;
    @Value("${VITE_POLL_INTERVAL_MS:5000}") private int pollIntervalMs;

    public Settings settings() {
        Map<String, String> services = new LinkedHashMap<>();
        services.put("trinoJdbc", trinoProps.getJdbc().getUrl());
        services.put("sparkMasterRest", sparkProps.getMaster().getUrl());
        services.put("sparkMasterUi", sparkProps.getMaster().getWebUi());
        services.put("producerSvc", producerProps.getBaseUrl());
        services.put("openApi", openApiPath);

        return new Settings(
                appName,
                "0.1.0-SNAPSHOT",
                String.join(",", env.getActiveProfiles()),
                pollIntervalMs,
                trinoProps.getQuery().getMaxLimit(),
                kafka.registeredTopics().stream().toList(),
                iceberg.listNamespaces(),
                services);
    }
}
