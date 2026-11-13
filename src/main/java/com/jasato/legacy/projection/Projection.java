package com.jasato.legacy.projection;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.UUID;

public record Projection(
    @JsonProperty("tenant_id") UUID tenantId,
    @JsonProperty("aggregate_type") String aggregateType,
    @JsonProperty("aggregate_id") UUID aggregateId,
    @JsonProperty("aggregate_version") long aggregateVersion,
    boolean deleted,
    @JsonProperty("owner_id") UUID ownerId,
    String title,
    String text) {}
