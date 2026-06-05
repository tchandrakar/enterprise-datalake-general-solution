package com.hilabs.lakehouse.control.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.cors.CorsConfiguration;
import org.springframework.web.cors.reactive.CorsConfigurationSource;
import org.springframework.web.cors.reactive.CorsWebFilter;
import org.springframework.web.cors.reactive.UrlBasedCorsConfigurationSource;

import java.util.List;

/**
 * CORS for the React UI. Origins, methods, headers and max-age come from
 * <code>cors.*</code> in application.yml; sane defaults are provided so the
 * service is usable straight out of the box at <code>http://localhost:5173</code>.
 */
@Configuration
public class CorsConfig {

    @Bean
    @ConfigurationProperties(prefix = "cors")
    public CorsProps corsProps() {
        return new CorsProps();
    }

    @Bean
    public CorsWebFilter corsWebFilter(CorsProps props) {
        CorsConfiguration cfg = new CorsConfiguration();
        cfg.setAllowedOrigins(props.getAllowedOrigins());
        cfg.setAllowedMethods(props.getAllowedMethods());
        cfg.setAllowedHeaders(props.getAllowedHeaders());
        cfg.setExposedHeaders(props.getExposedHeaders());
        cfg.setAllowCredentials(props.isAllowCredentials());
        cfg.setMaxAge(props.getMaxAge());

        UrlBasedCorsConfigurationSource source = new UrlBasedCorsConfigurationSource();
        source.registerCorsConfiguration("/api/**", cfg);
        source.registerCorsConfiguration("/actuator/**", cfg);
        source.registerCorsConfiguration("/internal/**", cfg);
        return new CorsWebFilter((CorsConfigurationSource) source);
    }

    @Data
    public static class CorsProps {
        private List<String> allowedOrigins = List.of("http://localhost:5173");
        private List<String> allowedMethods = List.of("GET", "POST", "PUT", "DELETE", "OPTIONS", "PATCH");
        private List<String> allowedHeaders = List.of("*");
        private List<String> exposedHeaders = List.of("Location");
        private boolean allowCredentials = false;
        private long maxAge = 3600L;
    }
}
