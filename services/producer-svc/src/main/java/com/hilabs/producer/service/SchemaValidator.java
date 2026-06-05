package com.hilabs.producer.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.hilabs.producer.model.PointerMessage;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SchemaValidatorsConfig;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Service;

import java.io.InputStream;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * JSON Schema validation of the outgoing envelope against the embedded
 * {@code schemas/pointer-message.schema.json}. Failing schema validation aborts
 * publish — the file is moved to {@code _failed/} so the operator can see why.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class SchemaValidator {

    public static final String SCHEMA_CLASSPATH = "schemas/pointer-message.schema.json";

    private final ObjectMapper objectMapper;

    private JsonSchema schema;

    @PostConstruct
    void loadSchema() throws Exception {
        SchemaValidatorsConfig cfg = new SchemaValidatorsConfig();
        cfg.setFailFast(false);
        JsonSchemaFactory factory = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V7);
        try (InputStream in = new ClassPathResource(SCHEMA_CLASSPATH).getInputStream()) {
            this.schema = factory.getSchema(in, cfg);
        }
        log.info("Loaded pointer-message schema from classpath:{}", SCHEMA_CLASSPATH);
    }

    public void validateOrThrow(PointerMessage msg) {
        JsonNode node = objectMapper.valueToTree(msg);
        Set<ValidationMessage> errors = schema.validate(node);
        if (!errors.isEmpty()) {
            String joined = errors.stream()
                    .map(ValidationMessage::getMessage)
                    .collect(Collectors.joining("; "));
            throw new PointerSchemaException(
                    "PointerMessage failed JSON-schema validation: " + joined);
        }
    }

    /** Thrown when a built envelope fails schema validation. */
    public static class PointerSchemaException extends RuntimeException {
        public PointerSchemaException(String message) {
            super(message);
        }
    }
}
