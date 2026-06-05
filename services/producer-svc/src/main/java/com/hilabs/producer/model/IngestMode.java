package com.hilabs.producer.model;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;

import java.util.Locale;

/**
 * Mirrors the {@code ingest_mode} enum in pointer-message.schema.json.
 * Wire-format is the lowercase string ({@code full_snapshot} / {@code delta} / {@code append}).
 */
public enum IngestMode {

    FULL_SNAPSHOT("full_snapshot"),
    DELTA("delta"),
    APPEND("append");

    private final String wire;

    IngestMode(String wire) {
        this.wire = wire;
    }

    @JsonValue
    public String wire() {
        return wire;
    }

    @JsonCreator
    public static IngestMode fromWire(String value) {
        if (value == null) {
            return null;
        }
        String normalized = value.toLowerCase(Locale.ROOT).trim();
        for (IngestMode m : values()) {
            if (m.wire.equals(normalized)) {
                return m;
            }
        }
        throw new IllegalArgumentException("Unknown ingest_mode: " + value);
    }
}
