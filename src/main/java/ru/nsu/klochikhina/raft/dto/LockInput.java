package ru.nsu.klochikhina.raft.dto;

import com.fasterxml.jackson.annotation.JsonCreator;
import tools.jackson.databind.JsonNode;

import java.math.BigDecimal;
import java.math.RoundingMode;

public record LockInput(String key, String ownerId, BigDecimal ttl) {
    private static final BigDecimal MAX_TTL = BigDecimal.valueOf(86400);
    private static final BigDecimal ONE_NANOSECOND = BigDecimal.ONE.movePointLeft(9);

    public LockInput {
        if (key == null || key.isEmpty()) {
            throw new IllegalArgumentException("key must be a non-empty string");
        }
        if (ownerId == null || ownerId.isEmpty()) {
            throw new IllegalArgumentException("owner_id must be a non-empty string");
        }
        if (ttl == null || ttl.signum() <= 0 || ttl.compareTo(MAX_TTL) > 0) {
            throw new IllegalArgumentException("ttl must be a number in (0, 86400]");
        }
    }

    public long ttlNanos() {
        return ttl.max(ONE_NANOSECOND).movePointRight(9).setScale(0, RoundingMode.CEILING).longValueExact();
    }

    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    static LockInput fromJson(JsonNode input) {
        JsonNode ttl = input.path("ttl");
        return new LockInput(input.path("key").stringValue(null), input.path("owner_id").stringValue(null),
                ttl.isNumber() ? ttl.decimalValue() : null);
    }
}
