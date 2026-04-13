/*
 * Copyright 2018 Confluent Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions
 * and
 * limitations under the License.
 */

package io.confluent.connect.avro;

import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.avro.AvroSchemaProvider;
import io.confluent.kafka.schemaregistry.avro.AvroSchemaUtils;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClientFactory;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.schemaregistry.utils.ExceptionUtils;
import io.confluent.kafka.serializers.AbstractKafkaAvroDeserializer;
import io.confluent.kafka.serializers.AbstractKafkaAvroSerializer;
import io.confluent.kafka.serializers.GenericContainerWithVersion;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializerConfig;
import io.confluent.kafka.serializers.NonRecordContainer;
import org.apache.avro.generic.GenericContainer;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.IndexedRecord;
import org.apache.avro.io.DatumWriter;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.NetworkException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.storage.Converter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Implementation of Converter that uses Avro schemas and objects.
 */
public class AvroConverter implements Converter {

  private static final Logger log = LoggerFactory.getLogger(AvroConverter.class);
  public static final String BACKUP_MODE_CONFIG = "backup.mode";
  public static final String BACKUP_WRAPPER_NAME = "io.confluent.connect.backup.Wrapper";
  private static final byte MAGIC_BYTE = 0x0;

  private SchemaRegistryClient schemaRegistry;
  private Serializer serializer;
  private Deserializer deserializer;

  private boolean isKey;
  private AvroData avroData;
  private boolean backupEnvelopeMode;
  private final Map<Integer, String> rawSchemaCache = new HashMap<>();
  private final Map<Schema, Schema> wrapperSchemaCache = new HashMap<>();

  public AvroConverter() {
  }

  // Public only for testing
  public AvroConverter(SchemaRegistryClient client) {
    schemaRegistry = client;
  }

  @Override
  public void configure(Map<String, ?> configs, boolean isKey) {
    this.isKey = isKey;
    Object backupMode = configs.get(BACKUP_MODE_CONFIG);
    this.backupEnvelopeMode = "envelope".equalsIgnoreCase(
        backupMode != null ? backupMode.toString() : null);
    log.info("AvroConverter backup.mode={}, envelope={}, isKey={}",
        backupMode, backupEnvelopeMode, isKey);
    AvroConverterConfig avroConverterConfig = new AvroConverterConfig(configs);

    if (schemaRegistry == null) {
      schemaRegistry = SchemaRegistryClientFactory.newClient(
          avroConverterConfig.getSchemaRegistryUrls(),
          avroConverterConfig.getMaxSchemasPerSubject(),
          Collections.singletonList(new AvroSchemaProvider()),
          configs,
          avroConverterConfig.requestHeaders()
      );
    }

    serializer = new Serializer(configs, schemaRegistry);
    deserializer = new Deserializer(configs, schemaRegistry);
    avroData = new AvroData(new AvroDataConfig(configs));
  }

  @Override
  public byte[] fromConnectData(String topic, Schema schema, Object value) {
    return fromConnectData(topic, null, schema, value);
  }

  @Override
  public byte[] fromConnectData(String topic, Headers headers, Schema schema, Object value) {
    // Restore mode: unwrap backup wrapper and serialize with original schema
    // Detect wrapper by schema name — works even if backup.mode wasn't
    // explicitly set on the converter (the wrapper is self-identifying)
    if (schema != null
        && BACKUP_WRAPPER_NAME.equals(schema.name())
        && value instanceof Struct) {
      return restoreFromWrapper(topic, headers, schema, (Struct) value);
    }
    try {
      org.apache.avro.Schema avroSchema = avroData.fromConnectSchema(schema);
      return serializer.serialize(
          topic,
          isKey,
          headers,
          avroData.fromConnectData(schema, avroSchema, value),
          new AvroSchema(avroSchema));
    } catch (TimeoutException e) {
      throw new RetriableException(
          String.format("Failed to serialize Avro data from topic %s :", topic),
          e
      );
    } catch (SerializationException e) {
      if (ExceptionUtils.isNetworkConnectionException(e.getCause())) {
        throw new NetworkException(
            String.format("Network connection error while serializing Avro data for topic %s: %s",
                topic, e.getCause().getMessage()),
            e
        );
      } else {
        throw new DataException(
            String.format("Failed to serialize Avro data from topic %s:", topic),
            e
        );
      }
    } catch (InvalidConfigurationException e) {
      throw new ConfigException(
          String.format("Failed to access Avro data from topic %s : %s", topic, e.getMessage())
      );
    }
  }

  private byte[] restoreFromWrapper(
      String topic, Headers headers, Schema wrapperSchema, Struct wrapper) {
    try {
      Object actualData = wrapper.get("data");
      Schema actualConnectSchema = wrapperSchema.field("data").schema();
      int schemaId = wrapper.getInt32("schemaId");
      String rawSchema = wrapper.getString("rawSchema");
      String subject = wrapper.getString("schemaSubject");

      // Register pristine schema in SR
      if (rawSchema != null) {
        registerBackedUpSchema(schemaId, rawSchema, subject);
      }

      // Use the PRISTINE schema from the .avsc file for conversion
      // fromConnectData(connectSchema, avroSchema, data) builds a
      // GenericRecord bound to avroSchema — so the serializer
      // will write using the pristine schema
      org.apache.avro.Schema avroSchema;
      if (rawSchema != null) {
        avroSchema = new org.apache.avro.Schema.Parser().parse(rawSchema);
      } else {
        avroSchema = avroData.fromConnectSchema(actualConnectSchema);
      }
      Object avroValue = avroData.fromConnectData(
          actualConnectSchema, avroSchema, actualData);

      // Re-parse the pristine schema to ensure no connect.*
      // metadata was injected by fromConnectData
      AvroSchema serializeSchema;
      if (rawSchema != null) {
        serializeSchema = new AvroSchema(rawSchema);
      } else {
        serializeSchema = new AvroSchema(avroSchema);
      }

      return serializer.serialize(topic, isKey, headers,
          avroValue, serializeSchema);
    } catch (Exception e) {
      throw new DataException(
          String.format("Failed to restore Avro data for topic %s", topic), e);
    }
  }

  private void registerBackedUpSchema(
      int schemaId, String rawSchema, String subject) {
    try {
      org.apache.avro.Schema avroSchema =
          new org.apache.avro.Schema.Parser().parse(rawSchema);
      AvroSchema parsed = new AvroSchema(avroSchema);
      schemaRegistry.register(subject, parsed);
      log.debug("Registered backed-up schema: subject={}, id={}",
          subject, schemaId);
    } catch (IOException | RestClientException e) {
      log.warn("Failed to register backed-up schema: subject={}, id={}",
          subject, schemaId, e);
    }
  }

  @Override
  public SchemaAndValue toConnectData(String topic, byte[] value) {
    return toConnectData(topic, null, value);
  }

  @Override
  public SchemaAndValue toConnectData(String topic, Headers headers, byte[] value) {
    try {
      Integer schemaId = backupEnvelopeMode ? extractSchemaId(value) : null;
      GenericContainerWithVersion containerWithVersion =
          deserializer.deserialize(topic, isKey, headers, value);
      if (containerWithVersion == null) {
        return SchemaAndValue.NULL;
      }
      GenericContainer deserialized = containerWithVersion.container();
      Integer version = containerWithVersion.version();
      SchemaAndValue result;
      if (deserialized instanceof IndexedRecord) {
        result = avroData.toConnectData(deserialized.getSchema(), deserialized, version);
      } else if (deserialized instanceof NonRecordContainer) {
        result = avroData.toConnectData(
            deserialized.getSchema(), ((NonRecordContainer) deserialized).getValue(), version);
      } else {
        throw new DataException(
            String.format("Unsupported type returned during deserialization of topic %s ", topic));
      }
      if (backupEnvelopeMode && schemaId != null && result.schema() != null) {
        result = wrapWithBackupMetadata(result, topic, schemaId);
      }
      return result;
    } catch (TimeoutException e) {
      throw new RetriableException(
          String.format("Failed to deserialize data for topic %s to Avro: ", topic),
          e
      );
    } catch (SerializationException e) {
      if (ExceptionUtils.isNetworkConnectionException(e.getCause())) {
        throw new NetworkException(
            String.format("Network connection error while deserializing data for topic %s: %s",
                topic, e.getCause().getMessage()),
            e
        );
      } else {
        throw new DataException(
            String.format("Failed to deserialize data for topic %s to Avro:", topic),
            e
        );
      }
    } catch (InvalidConfigurationException e) {
      throw new ConfigException(
          String.format("Failed to access Avro data from topic %s : %s", topic, e.getMessage())
      );
    }
  }


  private SchemaAndValue wrapWithBackupMetadata(
      SchemaAndValue original, String topic, int schemaId) {
    String rawSchema = fetchRawSchema(schemaId);
    String subject = topic + (isKey ? "-key" : "-value");
    Schema wrapperSchema = wrapperSchemaCache.computeIfAbsent(
        original.schema(), ds -> SchemaBuilder.struct()
            .name(BACKUP_WRAPPER_NAME)
            .field("data", ds)
            .field("schemaId", Schema.INT32_SCHEMA)
            .field("schemaType", Schema.STRING_SCHEMA)
            .field("schemaSubject", Schema.STRING_SCHEMA)
            .field("rawSchema", Schema.OPTIONAL_STRING_SCHEMA)
            .build());
    Struct wrapper = new Struct(wrapperSchema);
    wrapper.put("data", original.value());
    wrapper.put("schemaId", schemaId);
    wrapper.put("schemaType", "AVRO");
    wrapper.put("schemaSubject", subject);
    wrapper.put("rawSchema", rawSchema);
    log.debug("Wrapped backup metadata: topic={}, isKey={}, schemaId={}",
        topic, isKey, schemaId);
    return new SchemaAndValue(wrapperSchema, wrapper);
  }

  private Integer extractSchemaId(byte[] data) {
    if (data == null || data.length < 5 || data[0] != MAGIC_BYTE) {
      return null;
    }
    return ByteBuffer.wrap(data, 1, 4).getInt();
  }

  private String fetchRawSchema(int schemaId) {
    return rawSchemaCache.computeIfAbsent(schemaId, id -> {
      try {
        ParsedSchema parsed = schemaRegistry.getSchemaById(id);
        return parsed.canonicalString();
      } catch (IOException | RestClientException e) {
        log.warn("Failed to fetch raw schema for id={}", id, e);
        return null;
      }
    });
  }

  static class Serializer extends AbstractKafkaAvroSerializer {

    public Serializer(SchemaRegistryClient client, boolean autoRegisterSchema) {
      schemaRegistry = client;
      this.autoRegisterSchema = autoRegisterSchema;
    }

    public Serializer(Map<String, ?> configs, SchemaRegistryClient client) {

      this(client, false);
      configure(new KafkaAvroSerializerConfig(configs));
    }

    public byte[] serialize(
        String topic, boolean isKey, Headers headers, Object value, AvroSchema schema) {
      if (value == null) {
        return null;
      }
      return serializeImpl(
          getSubjectName(topic, isKey, value, schema),
          topic,
          isKey,
          headers,
          value,
          schema);
    }

    @Override
    protected DatumWriter<?> getDatumWriter(
        Object value, org.apache.avro.Schema schema, boolean useLogicalTypes, boolean allowNull) {
      GenericData data = AvroSchemaUtils.getThreadLocalGenericData();
      if (data == null) {
        data = AvroSchemaUtils.getGenericData(useLogicalTypes);
      }
      return new GenericDatumWriter<>(schema, data);
    }
  }

  static class Deserializer extends AbstractKafkaAvroDeserializer {

    public Deserializer(SchemaRegistryClient client) {
      schemaRegistry = client;
    }

    public Deserializer(Map<String, ?> configs, SchemaRegistryClient client) {
      this(client);
      configure(new KafkaAvroDeserializerConfig(configs));
    }

    public GenericContainerWithVersion deserialize(
        String topic, boolean isKey, Headers headers, byte[] payload) {
      return deserializeWithSchemaAndVersion(topic, isKey, headers, payload);
    }
  }
}
