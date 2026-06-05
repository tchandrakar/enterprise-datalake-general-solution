package com.hilabs.lakehouse.control.web;

import com.hilabs.lakehouse.control.model.CatalogInfo;
import com.hilabs.lakehouse.control.model.Settings;
import com.hilabs.lakehouse.control.service.IcebergService;
import com.hilabs.lakehouse.control.service.SettingsService;
import lombok.RequiredArgsConstructor;
import org.springframework.core.env.Environment;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.util.LinkedHashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/v1")
@RequiredArgsConstructor
public class SettingsController {

    private final SettingsService settings;
    private final IcebergService iceberg;
    private final Environment env;

    @GetMapping("/settings")
    public Mono<Settings> settings() {
        return Mono.fromSupplier(settings::settings);
    }

    @GetMapping("/catalog/info")
    public Mono<CatalogInfo> catalogInfo() {
        return Mono.fromSupplier(iceberg::catalogInfo);
    }

    @GetMapping("/env")
    public Mono<Map<String, Object>> envInfo() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("profiles", env.getActiveProfiles());
        out.put("javaVersion", System.getProperty("java.version"));
        out.put("javaVendor", System.getProperty("java.vendor"));
        out.put("os", System.getProperty("os.name") + " " + System.getProperty("os.version"));
        out.put("arch", System.getProperty("os.arch"));
        out.put("availableProcessors", Runtime.getRuntime().availableProcessors());
        return Mono.just(out);
    }
}
