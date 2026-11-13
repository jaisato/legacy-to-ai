package com.jasato.search;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.UUID;

public record Projection(
    @JsonProperty("tenant_id") UUID tenantId,
    @JsonProperty("aggregate_type") String type,
    @JsonProperty("aggregate_id") UUID id,
    @JsonProperty("aggregate_version") long version,
    boolean deleted,
    @JsonProperty("owner_id") UUID ownerId,
    String title,
    String text) {}
