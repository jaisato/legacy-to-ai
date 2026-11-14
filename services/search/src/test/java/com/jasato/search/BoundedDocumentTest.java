package com.jasato.search;

import static org.assertj.core.api.Assertions.*;

import java.math.BigDecimal;
import java.util.*;
import org.junit.jupiter.api.Test;

class BoundedDocumentTest {
  static Projection product(String name, String description) {
    return new Projection(
        UUID.randomUUID(),
        "product",
        UUID.randomUUID(),
        1,
        false,
        null,
        name,
        description,
        new Projection.Facts(
            1, new Projection.Product(name, description, "SKU", new BigDecimal("1.00"), 1), null));
  }

  static Projection order() {
    var lines = new ArrayList<Projection.Line>();
    for (int i = 1; i <= 100; i++)
      lines.add(new Projection.Line(new UUID(0, i), "😀".repeat(100), new BigDecimal("1.00"), 1));
    return new Projection(
        UUID.randomUUID(),
        "order",
        UUID.randomUUID(),
        1,
        false,
        UUID.randomUUID(),
        "Order",
        "x".repeat(22000),
        new Projection.Facts(
            1, null, new Projection.Order("CREATED", new BigDecimal("100.00"), lines)));
  }

  @Test
  void vectorWriteRequiresExactSelectedDocumentContractBeforeNetwork() {
    var vectors = new VectorIndex("http://127.0.0.1:1", "");
    var g =
        new Generation(
            UUID.randomUUID(),
            "legacy_test",
            VectorIndex.MODEL,
            1024,
            "Cosine",
            "v3",
            "raw-v1",
            false);
    var p = product("name", "description");
    assertThatThrownBy(() -> vectors.upsert(g, p, new float[1024]))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(
            () -> vectors.upsert(g, p, new float[1024], new BoundedDocument(0, "invented")))
        .isInstanceOf(PermanentIndexException.class);
    assertThatThrownBy(
            () -> vectors.upsert(g, p, new float[1024], new BoundedDocument(-1, "invented")))
        .isInstanceOf(PermanentIndexException.class);
    assertThatThrownBy(
            () ->
                vectors.upsert(
                    Generation.LEGACY, p, new float[1024], new BoundedDocument(-1, "invented")))
        .isInstanceOf(PermanentIndexException.class);
  }

  @Test
  void boundedVariantsPreserveFactsAndUnicodeAndExplicitOmissions() {
    var order = order();
    for (int i = 0; i < 3; i++) {
      var document = BoundedDocument.render(order, i);
      assertThat(document).isEqualTo(BoundedDocument.render(order, i));
      assertThat(document.content())
          .contains(
              "Total EUR: 100.00",
              "Total lines: 100",
              "Total quantity: 100",
              "Full purchase details in source.");
      assertThat(document.content().length()).isLessThan(16000);
      assertThat(document.hash()).isEqualTo(Hashes.sha256(document.content()));
    }
    assertThat(BoundedDocument.render(order, 0).content()).contains("Omitted lines: 60");
    assertThat(BoundedDocument.render(order, 1).content())
        .contains("Omitted lines: 92", "[shortened]");
    assertThat(BoundedDocument.render(order, 2).content())
        .contains("Omitted lines: 100")
        .doesNotContain("😀");
    assertThat(BoundedDocument.fragment("😀abc", 1)).isEqualTo("😀 [shortened]");
    var product = product("a".repeat(200), "😀".repeat(2000));
    assertThat(BoundedDocument.render(product, 0).content())
        .contains("Stock: 1", "Price EUR: 1.00");
    assertThat(BoundedDocument.render(product, 1).content()).contains("[shortened]");
    assertThat(BoundedDocument.render(product, 2).content()).contains("description omitted");
    assertThatThrownBy(() -> Generation.LEGACY.document(order))
        .isInstanceOf(PermanentIndexException.class);
  }

  @Test
  void rejectsInvalidPurchaseFactsAndPreservesMaximumExactDecimals() {
    var p = order();
    var valid = p.facts().order();
    var line = valid.lines().getFirst();
    var badOrders = new ArrayList<Projection.Order>();
    badOrders.add(new Projection.Order("UNKNOWN", valid.total(), valid.lines()));
    badOrders.add(new Projection.Order(null, valid.total(), valid.lines()));
    badOrders.add(new Projection.Order("CREATED", new BigDecimal("99.00"), valid.lines()));
    badOrders.add(new Projection.Order("CREATED", valid.total(), null));
    badOrders.add(new Projection.Order("CREATED", valid.total(), List.of()));
    badOrders.add(new Projection.Order("CREATED", valid.total(), Collections.nCopies(101, line)));
    badOrders.add(
        new Projection.Order("CREATED", valid.total(), Arrays.asList((Projection.Line) null)));
    badOrders.add(new Projection.Order("CREATED", valid.total(), List.of(line, line)));
    for (Integer quantity : Arrays.asList(null, 0, 10001))
      badOrders.add(
          new Projection.Order(
              "CREATED",
              valid.total(),
              List.of(new Projection.Line(line.productId(), "name", BigDecimal.ONE, quantity))));
    badOrders.add(
        new Projection.Order(
            "CREATED",
            valid.total(),
            List.of(new Projection.Line(null, "name", BigDecimal.ONE, 1))));
    for (var bad : badOrders) {
      var candidate =
          new Projection(
              p.tenantId(),
              p.type(),
              p.id(),
              p.version(),
              false,
              p.ownerId(),
              "",
              "",
              new Projection.Facts(1, null, bad));
      assertThatThrownBy(() -> BoundedDocument.render(candidate, 0))
          .isInstanceOf(PermanentIndexException.class);
    }
    var maximum =
        new Projection(
            p.tenantId(),
            "product",
            p.id(),
            1,
            false,
            null,
            "name",
            "",
            new Projection.Facts(
                1,
                new Projection.Product(
                    "name", "", "sku", new BigDecimal("999999999999.99"), 1000000),
                null));
    assertThat(BoundedDocument.render(maximum, 0).content()).contains("999999999999.99");
    var same =
        new Projection(
            maximum.tenantId(),
            maximum.type(),
            maximum.id(),
            1,
            false,
            null,
            "name",
            "",
            new Projection.Facts(
                1, new Projection.Product("name", "", "sku", new BigDecimal("1.0"), 1), null));
    var normalized =
        new Projection(
            same.tenantId(),
            same.type(),
            same.id(),
            1,
            false,
            null,
            "name",
            "",
            new Projection.Facts(
                1, new Projection.Product("name", "", "sku", new BigDecimal("1.00"), 1), null));
    assertThat(BoundedDocument.render(same, 0).hash())
        .isEqualTo(BoundedDocument.render(normalized, 0).hash());
  }

  @Test
  void rejectsMalformedTypedContractsBeforeEmbedding() {
    var p = product("name", "description");
    var invalid = new ArrayList<Projection>();
    invalid.add(product("x".repeat(201), ""));
    invalid.add(product(" ", ""));
    invalid.add(product("name", "x".repeat(4001)));
    invalid.add(product("\uD800", ""));
    invalid.add(product("\uDC00", ""));
    for (var facts :
        Arrays.asList(
            null,
            new Projection.Facts(2, p.facts().product(), null),
            new Projection.Facts(null, p.facts().product(), null),
            new Projection.Facts(1, null, null),
            new Projection.Facts(
                1, new Projection.Product("a", "", "sku", new BigDecimal("-1"), 1), null),
            new Projection.Facts(
                1, new Projection.Product("a", "", "sku", new BigDecimal("1.001"), 1), null),
            new Projection.Facts(
                1,
                new Projection.Product("a", "", "sku", new BigDecimal("1000000000000"), 1),
                null),
            new Projection.Facts(1, new Projection.Product("a", "", "sku", null, 1), null),
            new Projection.Facts(
                1, new Projection.Product("a", "", "sku", BigDecimal.ONE, null), null),
            new Projection.Facts(
                1, new Projection.Product("a", "", "sku", BigDecimal.ONE, -1), null),
            new Projection.Facts(
                1, new Projection.Product("a", "", "sku", BigDecimal.ONE, 1000001), null)))
      invalid.add(new Projection(p.tenantId(), p.type(), p.id(), 1, false, null, "x", "x", facts));
    for (var bad : invalid)
      assertThatThrownBy(() -> BoundedDocument.render(bad, 0))
          .isInstanceOf(PermanentIndexException.class);
    assertThatThrownBy(() -> BoundedDocument.render(p, -1))
        .isInstanceOf(PermanentIndexException.class);
    assertThatThrownBy(() -> BoundedDocument.render(p, 3))
        .isInstanceOf(PermanentIndexException.class);
    var order = order();
    var lines = new ArrayList<>(order.facts().order().lines());
    Collections.reverse(lines);
    var bad =
        new Projection(
            order.tenantId(),
            order.type(),
            order.id(),
            1,
            false,
            order.ownerId(),
            "",
            "",
            new Projection.Facts(
                1, null, new Projection.Order("CREATED", new BigDecimal("100.00"), lines)));
    assertThatThrownBy(() -> BoundedDocument.render(bad, 0))
        .isInstanceOf(PermanentIndexException.class);
  }
}
