package com.frauddetection;

import com.frauddetection.function.FraudDetectionProcessFunction;
import com.frauddetection.model.FraudAlert;
import com.frauddetection.model.Transaction;
import com.frauddetection.serde.FraudAlertSerializer;
import com.frauddetection.serde.TransactionDeserializer;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Properties;

/**
 * Entry point for the Flink fraud detection job.
 *
 * <p>Pipeline:
 * <pre>
 * Kafka(transactions) -&gt; JSON deserialize -&gt; watermarks(event_time)
 *                      -&gt; keyBy(user_id)
 *                      -&gt; FraudDetectionProcessFunction (rules + stateful velocity)
 *                      -&gt; { Kafka(fraud-alerts), print (debug) }
 * </pre>
 */
public class FraudDetector {

    private static final Logger LOG = LoggerFactory.getLogger(FraudDetector.class);

    private static final String TRANSACTIONS_TOPIC = "transactions";
    private static final String FRAUD_ALERTS_TOPIC = "fraud-alerts";
    private static final String CONSUMER_GROUP = "flink-fraud-detector";

    public static void main(String[] args) throws Exception {
        String bootstrapServers = env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092");
        LOG.info("Starting Flink FraudDetector against Kafka {}", bootstrapServers);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        env.enableCheckpointing(10_000L, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(5_000L);
        env.getCheckpointConfig().setCheckpointTimeout(60_000L);
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, Duration.ofSeconds(10).toMillis()));

        Properties consumerProps = new Properties();
        consumerProps.setProperty("auto.offset.reset", "latest");

        KafkaSource<Transaction> source = KafkaSource.<Transaction>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(TRANSACTIONS_TOPIC)
                .setGroupId(CONSUMER_GROUP)
                .setStartingOffsets(OffsetsInitializer.latest())
                .setDeserializer(new TransactionDeserializer())
                .setProperties(consumerProps)
                .build();

        WatermarkStrategy<Transaction> watermarks = WatermarkStrategy
                .<Transaction>forBoundedOutOfOrderness(Duration.ofSeconds(30))
                .withTimestampAssigner((tx, ts) -> tx.eventTime)
                .withIdleness(Duration.ofSeconds(30));

        DataStream<Transaction> transactions = env.fromSource(
                source, watermarks, "kafka-transactions");

        DataStream<FraudAlert> alerts = transactions
                .keyBy(tx -> tx.userId)
                .process(new FraudDetectionProcessFunction())
                .name("fraud-detection")
                .uid("fraud-detection");

        KafkaSink<FraudAlert> sink = KafkaSink.<FraudAlert>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(new FraudAlertSerializer(FRAUD_ALERTS_TOPIC))
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        alerts.sinkTo(sink).name("kafka-fraud-alerts").uid("kafka-fraud-alerts");

        alerts.print().name("console-debug").uid("console-debug");

        env.execute("FraudDetection");
    }

    private static String env(String key, String defaultValue) {
        String v = System.getenv(key);
        return (v == null || v.isEmpty()) ? defaultValue : v;
    }
}
