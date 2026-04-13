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

package io.confluent.connect.protobuf;

import com.google.protobuf.Message;
import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClientFactory;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.schemaregistry.utils.ExceptionUtils;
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
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchema;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchemaProvider;
import io.confluent.kafka.serializers.protobuf.AbstractKafkaProtobufDeserializer;
import io.confluent.kafka.serializers.protobuf.AbstractKafkaProtobufSerializer;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializerConfig;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializerConfig;
import io.confluent.kafka.serializers.protobuf.ProtobufSchemaAndValue;


/**
 * Implementation of Converter that uses Protobuf schemas and objects.
 */
public class ProtobufConverter implements Converter {

  private static final Logger log = LoggerFactory.getLogger(ProtobufConverter.class);
  public static final String BACKUP_MODE_CONFIG = "backup.mode";
  public static final String BACKUP_WRAPPER_NAME = "io.confluent.connect.backup.Wrapper";
  private static final byte MAGIC_BYTE = 0x0;

  private SchemaRegistryClient schemaRegistry;
  private Serializer serializer;
  private Deserializer deserializer;

  private boolean isKey;
  private ProtobufData protobufData;
  private boolean backupEnvelopeMode;
  private final Map<Integer, String> rawSchemaCache = new HashMap<>();
  private final Map<Schema, Schema> wrapperSchemaCache = new HashMap<>();

  public ProtobufConverter() {
  }

  // Public only for testing
  public ProtobufConverter(SchemaRegistryClient client) {
    schemaRegistry = client;
  }

  @Override
  public void configure(Map<String, ?> configs, boolean isKey) {
    this.isKey = isKey;
    Object backupMode = configs.get(BACKUP_MODE_CONFIG);
    this.backupEnvelopeMode = "envelope".equalsIgnoreCase(
        backupMode != null ? backupMode.toString() : null);
    log.info("ProtobufConverter backup.mode={}, envelope={}, isKey={}",
        backupMode, backupEnvelopeMode, isKey);
    ProtobufConverterConfig protobufConverterConfig = new ProtobufConverterConfig(configs);

    if (schemaRegistry == null) {
      schemaRegistry = SchemaRegistryClientFactory.newClient(
          protobufConverterConfig.getSchemaRegistryUrls(),
          protobufConverterConfig.getMaxSchemasPerSubject(),
          Collections.singletonList(new ProtobufSchemaProvider()),
          configs,
          protobufConverterConfig.requestHeaders()
      );
    }

    serializer = new Serializer(configs, schemaRegistry);
    deserializer = new Deserializer(configs, schemaRegistry);
    protobufData = new ProtobufData(new ProtobufDataConfig(configs));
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
    try {
      ProtobufSchemaAndValue schemaAndValue = protobufData.fromConnectData(schema, value);
      Object v = schemaAndValue.getValue();
      if (v == null) {
        return null;
      } else if (v instanceof Message) {
        return serializer.serialize(topic,
            isKey,
            headers,
            (Message) v,
            schemaAndValue.getSchema()
        );
      } else {
        throw new DataException("Unsupported object of class " + v.getClass().getName());
      }
    } catch (TimeoutException e) {
      throw new RetriableException(String.format(
          "Failed to serialize Protobuf data from topic %s :",
          topic
      ), e);
    } catch (SerializationException e) {
      if (ExceptionUtils.isNetworkConnectionException(e.getCause())) {
        throw new NetworkException(
            String.format(
                "Network connection error while serializing Protobuf data for topic %s: %s",
                topic, e.getCause().getMessage()),
            e
        );
      } else {
        throw new DataException(String.format(
            "Failed to serialize Protobuf data from topic %s:",
            topic
        ), e);
      }
    } catch (InvalidConfigurationException e) {
      throw new ConfigException(
          String.format("Failed to access Protobuf data from topic %s : %s", topic, e.getMessage())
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

      ProtobufSchemaAndValue schemaAndValue =
          protobufData.fromConnectData(actualConnectSchema, actualData);
      Object v = schemaAndValue.getValue();

      // Re-parse the pristine schema to ensure no connect.*
      // metadata was injected by fromConnectData
      ProtobufSchema serializeSchema;
      if (rawSchema != null) {
        serializeSchema = new ProtobufSchema(rawSchema);
      } else {
        serializeSchema = schemaAndValue.getSchema();
      }

      if (v instanceof Message) {
        return serializer.serialize(topic, isKey, headers,
            (Message) v, serializeSchema);
      }
      throw new DataException("Unsupported type during restore: "
          + (v != null ? v.getClass().getName() : "null"));
    } catch (Exception e) {
      throw new DataException(
          String.format("Failed to restore Protobuf data for topic %s", topic), e);
    }
  }

  private void registerBackedUpSchema(String rawSchema, String subject) {
    try {
      ProtobufSchema parsed = new ProtobufSchema(rawSchema);
      schemaRegistry.register(subject, parsed);
      log.debug("Registered backed-up Protobuf schema: subject={}", subject);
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
      ProtobufSchemaAndValue deserialized = deserializer.deserialize(topic, isKey, headers, value);

      if (deserialized == null || deserialized.getValue() == null) {
        return SchemaAndValue.NULL;
      }
      Object object = deserialized.getValue();
      SchemaAndValue result;
      if (object instanceof Message) {
        result = protobufData.toConnectData(deserialized.getSchema(), (Message) object);
      } else {
        throw new DataException(String.format(
            "Unsupported type %s returned during deserialization of topic %s ",
            object.getClass().getName(), topic));
      }
      if (backupEnvelopeMode && schemaId != null && result.schema() != null) {
        result = wrapWithBackupMetadata(result, topic, schemaId);
      }
      return result;
    } catch (TimeoutException e) {
      throw new RetriableException(String.format(
          "Failed to deserialize data for topic %s to Protobuf: ",
          topic
      ), e);
    } catch (SerializationException e) {
      if (ExceptionUtils.isNetworkConnectionException(e.getCause())) {
        throw new NetworkException(
            String.format("Network connection error while deserializing data for topic %s: %s",
                topic, e.getCause().getMessage()),
            e
        );
      } else {
        throw new DataException(String.format(
            "Failed to deserialize data for topic %s to Protobuf:",
            topic
        ), e);
      }
    } catch (InvalidConfigurationException e) {
      throw new ConfigException(
          String.format("Failed to access Protobuf data from topic %s : %s", topic, e.getMessage())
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
    wrapper.put("schemaType", "PROTOBUF");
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

  static class Serializer extends AbstractKafkaProtobufSerializer {

    public Serializer(SchemaRegistryClient client, boolean autoRegisterSchema) {
      schemaRegistry = client;
      this.autoRegisterSchema = autoRegisterSchema;
    }

    public Serializer(Map<String, ?> configs, SchemaRegistryClient client) {
      this(client, false);
      configure(new KafkaProtobufSerializerConfig(configs));
    }

    public byte[] serialize(
        String topic, boolean isKey, Headers headers, Message value, ProtobufSchema schema) {
      if (value == null) {
        return null;
      }
      return serializeImpl(getSubjectName(topic, isKey, value, schema),
          topic, isKey, headers, value, schema);
    }
  }

  static class Deserializer extends AbstractKafkaProtobufDeserializer {

    public Deserializer(SchemaRegistryClient client) {
      schemaRegistry = client;
    }

    public Deserializer(Map<String, ?> configs, SchemaRegistryClient client) {
      this(client);
      configure(new KafkaProtobufDeserializerConfig(configs), null);
    }

    public ProtobufSchemaAndValue deserialize(
        String topic, boolean isKey, Headers headers, byte[] payload) {
      return deserializeWithSchemaAndVersion(topic, isKey, headers, payload);
    }
  }
}
