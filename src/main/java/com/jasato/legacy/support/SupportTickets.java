package com.jasato.legacy.support;

import com.jasato.legacy.domain.DomainException;
import com.jasato.legacy.domain.EventWriter;
import com.jasato.legacy.domain.Idempotency;
import com.jasato.legacy.security.Actor;
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@Transactional
public class SupportTickets {
  static final String ROUTE = "POST /internal/v1/support-tickets";
  private static final String TICKET =
      "id AS ticket_id,tenant_id,external_ref,category,priority,title,description,affected_lines,"
          + "status,opened_by,approved_by,approval_ref,created_at AS opened_at,updated_at,version";
  private final JdbcTemplate jdbc;
  private final Idempotency idempotency;
  private final EventWriter events;

  public SupportTickets(JdbcTemplate jdbc, Idempotency idempotency, EventWriter events) {
    this.jdbc = jdbc;
    this.idempotency = idempotency;
    this.events = events;
  }

  public record Opened(boolean created, Map<String, Object> ticket) {}

  public Opened open(String principal, String key, SupportTicketRequest request) {
    if (length(request.title()) > 120
        || length(request.description()) > 2000
        || length(request.approvedBy()) > 200
        || new HashSet<>(request.affectedLines()).size() != request.affectedLines().size())
      throw new DomainException(400, "Invalid request");
    // A service principal has no user row; its stable name-derived ID scopes idempotency keys.
    var actor =
        new Actor(
            UUID.nameUUIDFromBytes(principal.getBytes(StandardCharsets.UTF_8)),
            request.tenantId(),
            "SERVICE",
            null,
            principal,
            null);
    var created = new AtomicBoolean();
    var result =
        idempotency.execute(
            actor,
            ROUTE,
            key,
            request.content(),
            () -> {
              if (jdbc.queryForObject(
                      "SELECT count(*) FROM commerce.tenants WHERE id=?",
                      Integer.class,
                      request.tenantId())
                  == 0) throw new DomainException(404, "Resource not found");
              UUID id = UUID.randomUUID();
              // Concurrent openers of one external_ref wait here for the first transaction.
              if (jdbc.update(
                      "INSERT INTO commerce.support_tickets(id,tenant_id,external_ref,category,priority,title,description,affected_lines,status,opened_by,approved_by,approval_ref,version) VALUES(?,?,?,?,?,?,?,?,'OPEN',?,?,?,1) ON CONFLICT (tenant_id,external_ref) DO NOTHING",
                      id,
                      request.tenantId(),
                      request.externalRef(),
                      request.category(),
                      request.priority(),
                      request.title(),
                      request.description(),
                      request.affectedLines().toArray(String[]::new),
                      principal,
                      request.approvedBy(),
                      request.approvalRef())
                  == 1) {
                var facts = new LinkedHashMap<String, Object>();
                facts.put("deleted", false);
                facts.put("external_ref", request.externalRef());
                facts.put("category", request.category());
                facts.put("priority", request.priority());
                facts.put("status", "OPEN");
                facts.put("affected_lines", request.affectedLines());
                events.recorded(
                    request.tenantId(), "support_ticket", id, 1, "support_ticket.opened", facts);
                created.set(true);
              }
              var ticket =
                  ticket(
                      jdbc.queryForMap(
                          "SELECT "
                              + TICKET
                              + " FROM commerce.support_tickets WHERE tenant_id=? AND external_ref=?",
                          request.tenantId(),
                          request.externalRef()));
              if (!request.content().equals(content(ticket)))
                throw new DomainException(409, "Ticket reference already used for another request");
              var reference = new LinkedHashMap<String, Object>();
              for (String field : List.of("ticket_id", "external_ref", "status", "opened_at"))
                reference.put(field, ticket.get(field));
              return reference;
            });
    return new Opened(created.get(), result);
  }

  @Transactional(readOnly = true)
  public Map<String, Object> get(UUID id) {
    var rows =
        jdbc.queryForList("SELECT " + TICKET + " FROM commerce.support_tickets WHERE id=?", id);
    if (rows.isEmpty()) throw new DomainException(404, "Resource not found");
    return ticket(rows.getFirst());
  }

  @Transactional(readOnly = true)
  public Map<String, Object> find(UUID tenant, String externalRef) {
    if (!externalRef.matches("[0-9a-f]{64}")) throw new DomainException(400, "Invalid request");
    var rows =
        jdbc.queryForList(
            "SELECT "
                + TICKET
                + " FROM commerce.support_tickets WHERE tenant_id=? AND external_ref=?",
            tenant,
            externalRef);
    if (rows.isEmpty()) throw new DomainException(404, "Resource not found");
    return ticket(rows.getFirst());
  }

  private static int length(String value) {
    return value.codePointCount(0, value.length());
  }

  private static Map<String, Object> ticket(Map<String, Object> row) {
    try {
      row.put("ticket_id", row.get("ticket_id").toString());
      row.put("tenant_id", row.get("tenant_id").toString());
      row.put("affected_lines", List.of((String[]) ((Array) row.get("affected_lines")).getArray()));
      row.put("opened_at", ((Timestamp) row.get("opened_at")).toInstant().toString());
      row.put("updated_at", ((Timestamp) row.get("updated_at")).toInstant().toString());
      return row;
    } catch (SQLException e) {
      throw new IllegalStateException("Cannot read support ticket lines", e);
    }
  }

  private static SupportTicketRequest.Content content(Map<String, Object> ticket) {
    @SuppressWarnings("unchecked")
    var lines = (List<String>) ticket.get("affected_lines");
    return new SupportTicketRequest.Content(
        UUID.fromString((String) ticket.get("tenant_id")),
        (String) ticket.get("external_ref"),
        (String) ticket.get("category"),
        (String) ticket.get("priority"),
        (String) ticket.get("title"),
        (String) ticket.get("description"),
        lines);
  }
}
