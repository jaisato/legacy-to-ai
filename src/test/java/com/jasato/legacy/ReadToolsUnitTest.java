package com.jasato.legacy;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jasato.legacy.assistant.ReadTools;
import com.jasato.legacy.domain.*;
import com.jasato.legacy.projection.*;
import com.jasato.legacy.security.*;
import java.util.*;
import org.junit.jupiter.api.Test;

class ReadToolsUnitTest {
  @Test
  void boundedRateWindows() {
    var clock = mock(java.time.Clock.class);
    var budget = new com.jasato.legacy.assistant.ToolBudget(clock);
    var actor = UUID.randomUUID();
    for (int i = 0; i < 120; i++) budget.admit(actor);
    assertThatThrownBy(() -> budget.admit(actor)).isInstanceOf(DomainException.class);
    for (int i = 1; i < 1024; i++) budget.admit(UUID.randomUUID());
    assertThatThrownBy(() -> budget.admit(UUID.randomUUID())).isInstanceOf(DomainException.class);
    when(clock.millis()).thenReturn(60000L);
    budget.admit(actor);
  }

  @Test
  void searchFiltersOrdersAndRefreshesIdentity() {
    var identities = mock(IdentityService.class);
    var search = mock(SourceSearchService.class);
    var tools =
        new ReadTools(mock(CatalogService.class), mock(OrderService.class), search, identities);
    var actor =
        new Actor(
            UUID.randomUUID(), UUID.randomUUID(), "CUSTOMER", UUID.randomUUID(), "test", "hidden");
    var mapper = new ObjectMapper();
    when(identities.findActive(actor.id())).thenReturn(Optional.of(actor));
    var product =
        new Projection(
            actor.tenantId(), "product", UUID.randomUUID(), 1, false, null, "name", "text");
    var order =
        new Projection(
            actor.tenantId(),
            "order",
            UUID.randomUUID(),
            1,
            false,
            actor.customerId(),
            "order",
            "text");
    when(search.search(actor, "query", 20))
        .thenReturn(
            List.of(
                new SourceSearchService.Hit(product, 1), new SourceSearchService.Hit(order, 1)));
    assertThat(
            (List<?>)
                tools.call(actor, "search_products", mapper.valueToTree(Map.of("query", "query"))))
        .hasSize(1);
    when(identities.findActive(actor.id())).thenReturn(Optional.empty());
    assertThatThrownBy(() -> tools.call(actor, "list_my_orders", mapper.createObjectNode()))
        .isInstanceOf(DomainException.class);
  }
}
