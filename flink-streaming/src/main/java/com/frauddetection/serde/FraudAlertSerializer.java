package com.frauddetection.serde;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.frauddetection.model.FraudAlert;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import java.nio.charset.StandardCharsets;

/**
 * Serializes {@link FraudAlert} POJOs into JSON Kafka records for the
 * {@code fraud-alerts} topic. The record key is the {@code user_id} so all
 * alerts for a given user land on the same partition (mirrors the producer).
 */
public class FraudAlertSerializer implements KafkaRecordSerializationSchema<FraudAlert> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(FraudAlertSerializer.class);

    private final String topic;
    private transient ObjectMapper mapper;

    public FraudAlertSerializer(String topic) {
        this.topic = topic;
    }

    @Override
    public void open(SerializationSchema.InitializationContext context, KafkaSinkContext sinkContext) {
        this.mapper = new ObjectMapper();
    }

    @Nullable
    @Override
    public ProducerRecord<byte[], byte[]> serialize(FraudAlert alert, KafkaSinkContext context, Long timestamp) {
        try {
            byte[] value = mapper.writeValueAsBytes(alert);
            byte[] key = alert.userId != null ? alert.userId.getBytes(StandardCharsets.UTF_8) : null;
            return new ProducerRecord<>(topic, null, key, value);
        } catch (JsonProcessingException e) {
            LOG.error("Failed to serialize FraudAlert {}: {}", alert, e.getMessage());
            return null;
        }
    }
}
