/*
 * Copyright 2020 Confluent Inc.
 *
 * Licensed under the Confluent Community License (the "License"); you may not use
 * this file except in compliance with the License.  You may obtain a copy of the
 * License at
 *
 * http://www.confluent.io/confluent-community-license
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OF ANY KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations under the License.
 */

package io.confluent.connect.json;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.annotations.VisibleForTesting;
import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClientFactory;
import io.confluent.kafka.schemaregistry.utils.ExceptionUtils;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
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

import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.json.JsonSchema;
import io.confluent.kafka.schemaregistry.json.JsonSchemaProvider;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDe;
import io.confluent.kafka.serializers.json.AbstractKafkaJsonSchemaDeserializer;
import io.confluent.kafka.serializers.json.AbstractKafkaJsonSchemaSerializer;
import io.confluent.kafka.serializers.json.JsonSchemaAndValue;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializerConfig;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializerConfig;

/**
 * Implementation of Converter that supports JSON with JSON Schema.
 */
public class JsonSchemaConverter extends AbstractKafkaSchemaSerDe implements Converter {

  private static final Logger log = LoggerFactory.getLogger(JsonSchemaConverter.class);
  public static final String BACKUP_MODE_CONFIG = "backup.mode";
  public static final String BACKUP_WRAPPER_NAME = "io.confluent.connect.backup.Wrapper";
  private static final byte MAGIC_BYTE = 0x0;

  private SchemaRegistryClient schemaRegistry;
  private Serializer serializer;
  private Deserializer deserializer;

  private boolean isKey;
  private JsonSchemaData jsonSchemaData;
  private boolean backupEnvelopeMode;
  private final Map<Integer, String> rawSchemaCache = new HashMap<>();
  private final Map<Schema, Schema> wrapperSchemaCache = new HashMap<>();

  public JsonSchemaConverter() {
  }

  @VisibleForTesting
  public JsonSchemaConverter(SchemaRegistryClient client) {
    schemaRegistry = client;
  }

  @Override
  public void configure(Map<String, ?> configs, boolean isKey) {
    this.isKey = isKey;
    Object backupMode = configs.get(BACKUP_MODE_CONFIG);
    this.backupEnvelopeMode = "envelope".equalsIgnoreCase(
        backupMode != null ? backupMode.toString() : null);
    log.info("JsonSchemaConverter backup.mode={}, envelope={}, isKey={}",
        backupMode, backupEnvelopeMode, isKey);
    JsonSchemaConverterConfig jsonSchemaConverterConfig = new JsonSchemaConverterConfig(configs);

    if (schemaRegistry == null) {
      schemaRegistry = SchemaRegistryClientFactory.newClient(
          jsonSchemaConverterConfig.getSchemaRegistryUrls(),
          jsonSchemaConverterConfig.getMaxSchemasPerSubject(),
          Collections.singletonList(new JsonSchemaProvider()),
          configs,
          jsonSchemaConverterConfig.requestHeaders()
      );
    }

    serializer = new Serializer(configs, schemaRegistry);
    deserializer = new Deserializer(configs, schemaRegistry);
    jsonSchemaData = new JsonSchemaData(new JsonSchemaDataConfig(configs));
  }

  @Override
  public byte[] fromConnectData(String topic, Schema schema, Object value) {
    return fromConnectData(topic, null, schema, value);
  }

  @Override
  public byte[] fromConnectData(String topic, Headers headers, Schema schema, Object value) {
    if (schema != null
        && BACKUP_WRAPPER_NAME.equals(schema.name())
        && value instanceof Struct) {
      return restoreFromWrapper(topic, headers, schema, (Struct) value);
    }
    if (schema == null && value == null) {
      return null;
    }
    JsonSchema jsonSchema = jsonSchemaData.fromConnectSchema(schema);
    JsonNode jsonValue = jsonSchemaData.fromConnectData(schema, value);
    try {
      return serializer.serialize(topic, headers, isKey, jsonValue, jsonSchema);
    } catch (TimeoutException e) {
      throw new RetriableException(String.format("Converting Kafka Connect data to byte[] failed "
          + "due to serialization error of topic %s: ",
          topic),
          e
      );
    } catch (SerializationException e) {
      if (ExceptionUtils.isNetworkConnectionException(e.getCause())) {
        throw new NetworkException(
            String.format("Network connection error while serializing Json data for topic %s: %s",
                topic, e.getCause().getMessage()),
            e
        );
      } else {
        throw new DataException(
            String.format("Converting Kafka Connect data to byte[] failed due to "
                    + "serialization error of topic %s: ",
                topic),
            e
        );
      }
    } catch (InvalidConfigurationException e) {
      throw new ConfigException(
          String.format("Failed to access JSON Schema data from "
                  + "topic %s : %s", topic, e.getMessage())
      );
    }
  }

  private byte[] restoreFromWrapper(
      String topic, Headers headers, Schema wrapperSchema, Struct wrapper) {
    try {
      Object actualData = wrapper.get("data");
      Schema actualConnectSchema = wrapperSchema.field("data").schema();
      String rawSchema = wrapper.getString("rawSchema");
      String subject = wrapper.getString("schemaSubject");

      if (rawSchema != null) {
        registerBackedUpSchema(rawSchema, subject);
      }

      JsonNode jsonValue = jsonSchemaData.fromConnectData(
          actualConnectSchema, actualData);

      // Re-parse the pristine schema to ensure no connect.*
      // metadata was injected by fromConnectData
      JsonSchema serializeSchema;
      if (rawSchema != null) {
        serializeSchema = new JsonSchema(rawSchema);
      } else {
        serializeSchema = jsonSchemaData.fromConnectSchema(
            actualConnectSchema);
      }
      return serializer.serialize(topic, headers, isKey,
          jsonValue, serializeSchema);
    } catch (Exception e) {
      throw new DataException(
          String.format("Failed to restore JSON Schema data for topic %s", topic), e);
    }
  }

  private void registerBackedUpSchema(String rawSchema, String subject) {
    try {
      JsonSchema parsed = new JsonSchema(rawSchema);
      schemaRegistry.register(subject, parsed);
      log.debug("Registered backed-up JSON schema: subject={}", subject);
    } catch (IOException | RestClientException e) {
      log.warn("Failed to register backed-up schema: subject={}", subject, e);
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
      JsonSchemaAndValue deserialized = deserializer.deserialize(topic, isKey, headers, value);

      if (deserialized == null || deserialized.getValue() == null) {
        return SchemaAndValue.NULL;
      }

      JsonSchema jsonSchema = deserialized.getSchema();
      Schema schema = jsonSchemaData.toConnectSchema(jsonSchema);
      SchemaAndValue result = new SchemaAndValue(schema, jsonSchemaData.toConnectData(schema,
          (JsonNode) deserialized.getValue()));
      if (backupEnvelopeMode && schemaId != null && result.schema() != null) {
        result = wrapWithBackupMetadata(result, topic, schemaId);
      }
      return result;
    } catch (TimeoutException e) {
      throw new RetriableException(String.format("Converting byte[] to Kafka Connect data failed "
          + "due to serialization error of topic %s: ",
          topic),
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
            String.format("Converting byte[] to Kafka Connect data failed due to "
                    + "serialization error of topic %s: ",
                topic),
            e
        );
      }
    } catch (InvalidConfigurationException e) {
      throw new ConfigException(
          String.format("Failed to access JSON Schema data from "
                  + "topic %s : %s", topic, e.getMessage())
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
    wrapper.put("schemaType", "JSON_SCHEMA");
    wrapper.put("schemaSubject", subject);
    wrapper.put("rawSchema", rawSchema);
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

  static class Serializer extends AbstractKafkaJsonSchemaSerializer {

    public Serializer(SchemaRegistryClient client, boolean autoRegisterSchema) {
      schemaRegistry = client;
      this.autoRegisterSchema = autoRegisterSchema;
    }

    public Serializer(Map<String, ?> configs, SchemaRegistryClient client) {

      this(client, false);
      configure(new KafkaJsonSchemaSerializerConfig(configs));
    }

    public byte[] serialize(
        String topic, Headers headers, boolean isKey, Object value, JsonSchema schema) {
      if (value == null) {
        return null;
      }
      return serializeImpl(
          getSubjectName(topic, isKey, value, schema), topic, isKey, headers, value, schema);
    }
  }

  static class Deserializer extends AbstractKafkaJsonSchemaDeserializer {

    public Deserializer(SchemaRegistryClient client) {
      schemaRegistry = client;
    }

    public Deserializer(Map<String, ?> configs, SchemaRegistryClient client) {
      this(client);
      configure(new KafkaJsonSchemaDeserializerConfig(configs), null);
    }

    public JsonSchemaAndValue deserialize(
        String topic, boolean isKey, Headers headers, byte[] payload) {
      return deserializeWithSchemaAndVersion(topic, isKey, headers, payload);
    }
  }
}
