package com.frauddetection.serde;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.frauddetection.model.Transaction;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/**
 * Deserializes Kafka records into {@link Transaction} POJOs using Jackson.
 * Malformed messages are logged and dropped so a single bad record cannot
 * halt the streaming job.
 */
public class TransactionDeserializer implements KafkaRecordDeserializationSchema<Transaction> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(TransactionDeserializer.class);

    private transient ObjectMapper mapper;

    @Override
    public void open(DeserializationSchema.InitializationContext context) {
        this.mapper = new ObjectMapper()
                .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    }

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Transaction> out) {
        if (record.value() == null || record.value().length == 0) {
            return;
        }
        try {
            Transaction tx = mapper.readValue(record.value(), Transaction.class);
            if (tx.transactionId != null && tx.userId != null) {
                out.collect(tx);
            }
        } catch (IOException e) {
            LOG.warn("Dropping malformed transaction record from partition {} offset {}: {}",
                    record.partition(), record.offset(), e.getMessage());
        }
    }

    @Override
    public TypeInformation<Transaction> getProducedType() {
        return TypeInformation.of(Transaction.class);
    }
}
