package com.cdclab.sink.decode;

import org.apache.avro.Schema;

/** Resolves a Schema Registry schema ID to its Avro writer schema. */
@FunctionalInterface
public interface SchemaLookup {

  /**
   * Looks the schema up.
   *
   * @param schemaId the ID from the Confluent wire-format header
   * @return the writer schema
   * @throws PoisonPillException if the registry has no such Avro schema
   * @throws TransientSinkException if the registry cannot be reached
   */
  Schema byId(int schemaId) throws PoisonPillException;
}
