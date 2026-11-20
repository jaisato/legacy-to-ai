package com.jasato.legacy.support;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.util.List;
import java.util.UUID;

// Mirrors a2a-mesh ticket-proposal.v1; lengths are checked as code points in SupportTickets.
public record SupportTicketRequest(
    @JsonProperty("tenant_id") @NotNull UUID tenantId,
    @JsonProperty("external_ref") @NotNull @Pattern(regexp = "[0-9a-f]{64}") String externalRef,
    @NotNull @Pattern(regexp = "infrastructure|rolling_stock|weather|third_party|staff|other")
        String category,
    @NotNull @Pattern(regexp = "P[1-4]") String priority,
    @NotBlank String title,
    @NotBlank String description,
    @JsonProperty("affected_lines") @NotNull @Size(min = 1, max = 20)
        List<@NotNull @Pattern(regexp = "[A-Za-z0-9_-]{1,16}") String> affectedLines,
    @JsonProperty("approved_by") @NotBlank String approvedBy,
    @JsonProperty("approval_ref") @NotNull @Pattern(regexp = "[0-9a-f]{64}") String approvalRef) {
  // Deduplication and idempotency ignore approval metadata, so a re-approval reuses the ticket.
  record Content(
      UUID tenantId,
      String externalRef,
      String category,
      String priority,
      String title,
      String description,
      List<String> affectedLines) {}

  Content content() {
    return new Content(
        tenantId, externalRef, category, priority, title, description, affectedLines);
  }
}
