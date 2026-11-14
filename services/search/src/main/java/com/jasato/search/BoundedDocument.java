package com.jasato.search;

import java.math.BigDecimal;
import java.util.*;

/** Immutable v3 rendering. Limits are text budgets, not token estimates. */
record BoundedDocument(int variant, String content) {
  String hash() {
    return Hashes.sha256(content);
  }

  static BoundedDocument render(Projection p, int variant) {
    require(variant >= 0 && variant <= 2);
    validate(p);
    StringBuilder out =
        new StringBuilder("Entity: ")
            .append(p.type())
            .append("\nID: ")
            .append(p.id())
            .append("\nVersion: ")
            .append(p.version());
    var facts = p.facts();
    if (facts.product() != null) {
      var product = facts.product();
      out.append("\nPrice EUR: ")
          .append(product.price().setScale(2).toPlainString())
          .append("\nStock: ")
          .append(product.stock());
      if (variant == 2) out.append("\nName, SKU and description omitted; full details in source.");
      else {
        out.append("\nName: ")
            .append(fragment(product.name(), variant == 0 ? 200 : 40))
            .append("\nSKU: ")
            .append(fragment(product.sku(), variant == 0 ? 80 : 20))
            .append("\nDescription: ")
            .append(fragment(product.description(), variant == 0 ? 3000 : 400));
      }
    } else {
      var order = facts.order();
      int represented = Math.min(order.lines().size(), variant == 0 ? 40 : variant == 1 ? 8 : 0);
      out.append("\nStatus: ")
          .append(order.status())
          .append("\nTotal EUR: ")
          .append(order.total().setScale(2).toPlainString())
          .append("\nTotal lines: ")
          .append(order.lines().size())
          .append("\nTotal quantity: ")
          .append(order.lines().stream().mapToInt(Projection.Line::quantity).sum())
          .append("\nRepresented lines: ")
          .append(represented)
          .append("\nOmitted lines: ")
          .append(order.lines().size() - represented);
      for (var line : order.lines().subList(0, represented))
        out.append("\n")
            .append(line.quantity())
            .append(" x ")
            .append(fragment(line.name(), variant == 0 ? 120 : 40))
            .append(" (EUR ")
            .append(line.unitPrice().setScale(2).toPlainString())
            .append(")");
      out.append("\nFull purchase details in source.");
    }
    String content = out.toString();
    require(content.length() <= 16000);
    return new BoundedDocument(variant, content);
  }

  static String fragment(String text, int limit) {
    int count = text.codePointCount(0, text.length());
    return count <= limit
        ? text
        : text.substring(0, text.offsetByCodePoints(0, limit)) + " [shortened]";
  }

  static void validate(Projection p) {
    require(p.id() != null && p.tenantId() != null && p.version() > 0 && !p.deleted());
    var f = p.facts();
    require(f != null && f.revision() != null && f.revision() == 1);
    // The legacy body is still bounded by the maximum legal source shape, not arbitrary input.
    text(p.title(), 250, false);
    text(p.text(), 25000, false);
    if ("product".equals(p.type())) {
      require(f.product() != null && f.order() == null && p.ownerId() == null);
      var product = f.product();
      text(product.name(), 200, true);
      text(product.description(), 4000, false);
      text(product.sku(), 80, true);
      money(product.price(), "999999999999.99");
      require(product.stock() != null && product.stock() >= 0 && product.stock() <= 1000000);
    } else {
      require(
          "order".equals(p.type())
              && f.product() == null
              && f.order() != null
              && p.ownerId() != null);
      var order = f.order();
      require(
          Set.of("CREATED", "CONFIRMED", "SHIPPED", "DELIVERED", "CANCELLED")
              .contains(String.valueOf(order.status())));
      money(order.total(), "99999999999999.99");
      require(order.lines() != null && !order.lines().isEmpty() && order.lines().size() <= 100);
      String previous = "";
      BigDecimal sum = BigDecimal.ZERO;
      for (var line : order.lines()) {
        require(
            line != null
                && line.productId() != null
                && line.productId().toString().compareTo(previous) > 0);
        previous = line.productId().toString();
        text(line.name(), 200, true);
        money(line.unitPrice(), "999999999999.99");
        require(line.quantity() != null && line.quantity() >= 1 && line.quantity() <= 10000);
        sum = sum.add(line.unitPrice().multiply(BigDecimal.valueOf(line.quantity())));
      }
      require(sum.compareTo(order.total()) == 0);
    }
  }

  private static void money(BigDecimal number, String maximum) {
    require(
        number != null
            && number.scale() <= 2
            && number.signum() >= 0
            && number.compareTo(new BigDecimal(maximum)) <= 0);
  }

  private static void text(String text, int maximum, boolean nonblank) {
    require(text != null && text.length() <= maximum && (!nonblank || !text.isBlank()));
    for (int i = 0; i < text.length(); i++) {
      char c = text.charAt(i);
      if (Character.isHighSurrogate(c))
        require(++i < text.length() && Character.isLowSurrogate(text.charAt(i)));
      else require(!Character.isLowSurrogate(c));
    }
  }

  private static void require(boolean valid) {
    if (!valid) throw new PermanentIndexException("Invalid typed projection contract");
  }
}
