-- Applied representation belongs to the immutable generation descriptor and applied version.
ALTER TABLE indexing.generation_state ADD COLUMN document_variant integer
  CHECK (document_variant BETWEEN 0 AND 2);
