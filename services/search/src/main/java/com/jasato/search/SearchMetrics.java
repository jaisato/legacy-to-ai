package com.jasato.search;

import io.micrometer.core.instrument.*;
import io.micrometer.core.instrument.binder.MeterBinder;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "telemetry.index-metrics", havingValue = "true")
class SearchMetrics implements MeterBinder {
  private record Counts(long pending, long quarantined, double oldest, double freshness) {}

  private final AtomicReference<Counts> counts = new AtomicReference<>();
  private final JdbcTemplate db;

  SearchMetrics(JdbcTemplate db) {
    this.db = db;
  }

  @Scheduled(fixedDelay = 10000)
  void poll() {
    try {
      var backlog =
          db.queryForMap(
              """
          SELECT count(*) FILTER (WHERE status='pending') AS pending,
                 count(*) FILTER (WHERE status='quarantined') AS quarantined,
                 coalesce(extract(epoch FROM now()-min(received_at) FILTER (WHERE status='pending')),0) AS oldest
          FROM indexing.inbox WHERE status<>'done'
          """);
      Double p95 =
          db.queryForObject(
              """
          SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM completed_at-occurred_at))
          FROM indexing.inbox WHERE completed_at >= now()-interval '5 minutes' AND occurred_at<=completed_at
            AND aggregate_type IN ('product','order')
          """,
              Double.class);
      counts.set(
          new Counts(
              ((Number) backlog.get("pending")).longValue(),
              ((Number) backlog.get("quarantined")).longValue(),
              ((Number) backlog.get("oldest")).doubleValue(),
              p95 == null ? Double.NaN : p95));
    } catch (org.springframework.dao.DataAccessException unavailable) {
      counts.set(null);
    }
  }

  @Override
  public void bindTo(MeterRegistry registry) {
    gauge(registry, "legacy.index.pending", Counts::pending);
    gauge(registry, "legacy.index.quarantined", Counts::quarantined);
    gauge(registry, "legacy.index.oldest.seconds", Counts::oldest);
    gauge(registry, "legacy.index.freshness.p95.seconds", Counts::freshness);
  }

  private void gauge(
      MeterRegistry registry, String name, java.util.function.ToDoubleFunction<Counts> value) {
    Gauge.builder(
            name,
            counts,
            ref -> {
              var snapshot = ref.get();
              return snapshot == null ? Double.NaN : value.applyAsDouble(snapshot);
            })
        .register(registry);
  }
}
