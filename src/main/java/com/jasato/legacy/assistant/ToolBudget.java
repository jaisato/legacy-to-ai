package com.jasato.legacy.assistant;

import com.jasato.legacy.domain.DomainException;
import java.time.Clock;
import java.util.*;

/** Bounded, per-process admission. Distributed quotas belong at the deployment edge. */
public final class ToolBudget {
  private final Clock clock;
  private final Map<UUID, Window> windows = new HashMap<>();

  private record Window(long ends, int used) {}

  public ToolBudget(Clock clock) {
    this.clock = clock;
  }

  public synchronized void admit(UUID actor) {
    long now = clock.millis();
    windows.values().removeIf(window -> window.ends() <= now);
    Window window = windows.get(actor);
    if (window == null) {
      if (windows.size() >= 1024) throw new DomainException(429, "Tool capacity exceeded");
      window = new Window(now + 60000, 0);
    }
    if (window.used() >= 120) throw new DomainException(429, "Tool rate exceeded");
    windows.put(actor, new Window(window.ends(), window.used() + 1));
  }
}
