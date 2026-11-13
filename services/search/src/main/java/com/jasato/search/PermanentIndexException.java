package com.jasato.search;

/** A validated per-record contract failure; transport failures must never use this type. */
final class PermanentIndexException extends IllegalArgumentException {
  PermanentIndexException(String message) {
    super(message);
  }
}
