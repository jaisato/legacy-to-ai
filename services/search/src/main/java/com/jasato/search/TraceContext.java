package com.jasato.search;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.*;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapGetter;
import java.util.List;

final class TraceContext {
  private static final java.util.regex.Pattern W3C =
      java.util.regex.Pattern.compile("00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}");
  private static final TextMapGetter<String> GETTER =
      new TextMapGetter<>() {
        public Iterable<String> keys(String value) {
          return List.of("traceparent");
        }

        public String get(String value, String key) {
          return key.equals("traceparent") ? value : null;
        }
      };

  private TraceContext() {}

  static String validated(String value) {
    return W3C.matcher(value).matches() ? value : null;
  }

  static void run(OpenTelemetry telemetry, String traceparent, String name, Runnable action) {
    call(
        telemetry,
        W3CTraceContextPropagator.getInstance().extract(Context.root(), traceparent, GETTER),
        name,
        () -> {
          action.run();
          return null;
        });
  }

  static <T> T call(
      OpenTelemetry telemetry, Context parent, String name, java.util.function.Supplier<T> action) {
    if (telemetry == null) {
      return action.get();
    }
    var span = telemetry.getTracer("legacy-search").spanBuilder(name).setParent(parent).startSpan();
    try (var scope = span.makeCurrent()) {
      return action.get();
    } catch (RuntimeException failure) {
      span.setStatus(StatusCode.ERROR);
      throw failure;
    } finally {
      span.end();
    }
  }
}
