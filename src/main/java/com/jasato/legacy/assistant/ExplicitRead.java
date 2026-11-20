package com.jasato.legacy.assistant;

import java.text.Normalizer;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/** Resolves explicit single-entity questions before asking the intent model. */
final class ExplicitRead {
  private static final String ID = "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}";
  private static final Pattern IDENTIFIER = Pattern.compile(ID);
  private static final Pattern ENTITY =
      Pattern.compile(
          "\\b(producto|producte|product|pedido|comanda|order)\\s+(" + ID + ")[\\s?.!]*$");
  private static final Pattern PREFIX =
      Pattern.compile("^[¿¡\\s]*(?:(?:por favor|si us plau|please|puedes|pots|can you)[,\\s]+)*");
  private static final Pattern DIRECT_WRITE =
      Pattern.compile(
          "^(?:borra|elimina|cancela|confirma|envia|actualiza|crea|cobra|modifica|esborra|elimina|cancel\\.la|"
              + "envia|actualitza|crea|cobra|modifica|delete|remove|cancel|confirm|ship|update|create|charge|change)\\b");
  private static final Pattern WRITE_REFERENCE =
      Pattern.compile(
          "\\b(?:borrar|eliminar|cancelar|confirmar|enviar|actualizar|crear|cobrar|modificar|"
              + "esborrar|eliminar|confirmar|actualitzar|canviar|delete|remove|cancel|confirm|ship|update|"
              + "create|charge|change)\\b");
  private static final Pattern READ_WORD =
      Pattern.compile(
          "\\b(?:consulta|consultar|muestra|muestrame|mostra|mostram|dame|donam|preu|precio|stock|"
              + "existencias|existencies|cuanto|cuesta|quant|costa|estado|estat|importe|import|"
              + "contiene|conte|name|precio|check|look up|show|what|how much|get|price|status|total|"
              + "which|tell me|como|com)\\b");
  private static final Set<String> PRODUCTS = Set.of("producto", "producte", "product");

  private ExplicitRead() {}

  record Intent(String tool, String id) {}

  static Intent resolve(String question) {
    String normalized =
        Normalizer.normalize(question, Normalizer.Form.NFD)
            .replaceAll("\\p{M}", "")
            .toLowerCase(Locale.ROOT)
            .strip();
    String request = PREFIX.matcher(normalized).replaceFirst("");
    if (DIRECT_WRITE.matcher(request).find()) return new Intent("abstain", "");
    var entity = ENTITY.matcher(request);
    if (!entity.find()) return null;
    String introduction = request.substring(0, entity.start());
    if (IDENTIFIER.matcher(introduction).find()
        || WRITE_REFERENCE.matcher(introduction).find()
        || !READ_WORD.matcher(introduction).find()) return null;
    return new Intent(
        PRODUCTS.contains(entity.group(1)) ? "get_product" : "get_order", entity.group(2));
  }
}
