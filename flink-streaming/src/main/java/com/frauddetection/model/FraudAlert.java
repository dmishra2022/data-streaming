package com.frauddetection.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.io.Serializable;

/**
 * Enriched fraud alert emitted to the {@code fraud-alerts} Kafka topic.
 * Field layout matches the Spark job's output so the shared consumer works
 * unchanged against both engines.
 */
public class FraudAlert implements Serializable {

    private static final long serialVersionUID = 1L;

    @JsonProperty("transaction_id")
    public String transactionId;

    @JsonProperty("user_id")
    public String userId;

    @JsonProperty("event_timestamp")
    public String eventTimestamp;

    @JsonProperty("amount")
    public double amount;

    @JsonProperty("merchant")
    public String merchant;

    @JsonProperty("location")
    public String location;

    @JsonProperty("fraud_score")
    public double fraudScore;

    @JsonProperty("fraud_flags")
    public String fraudFlags;

    @JsonProperty("device_id")
    public String deviceId;

    @JsonProperty("detection_time")
    public String detectionTime;

    public FraudAlert() {
    }

    @Override
    public String toString() {
        return "FraudAlert{" +
                "transactionId='" + transactionId + '\'' +
                ", userId='" + userId + '\'' +
                ", amount=" + amount +
                ", merchant='" + merchant + '\'' +
                ", location='" + location + '\'' +
                ", fraudScore=" + fraudScore +
                ", fraudFlags='" + fraudFlags + '\'' +
                ", eventTimestamp='" + eventTimestamp + '\'' +
                '}';
    }
}
