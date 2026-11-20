package com.jasato.legacy;

import io.opentelemetry.api.trace.Span;

public final class TraceContext {
  private TraceContext() {}

  public static String current() {
    var context = Span.current().getSpanContext();
    if (!context.isValid()) return null;
    return "00-"
        + context.getTraceId()
        + "-"
        + context.getSpanId()
        + "-"
        + context.getTraceFlags().asHex();
  }
}
