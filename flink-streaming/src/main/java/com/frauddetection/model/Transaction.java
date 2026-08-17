package com.frauddetection.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.io.Serializable;

/**
 * Incoming transaction payload from the {@code transactions} Kafka topic.
 * Field names match the JSON produced by {@code producer/transaction_producer.py}.
 * Nullable/optional fields use boxed types.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class Transaction implements Serializable {

    private static final long serialVersionUID = 1L;

    @JsonProperty("transaction_id")
    public String transactionId;

    @JsonProperty("user_id")
    public String userId;

    @JsonProperty("timestamp")
    public String timestamp;

    @JsonProperty("event_time")
    public long eventTime;

    @JsonProperty("amount")
    public double amount;

    @JsonProperty("currency")
    public String currency;

    @JsonProperty("merchant")
    public String merchant;

    @JsonProperty("location")
    public String location;

    @JsonProperty("payment_method")
    public String paymentMethod;

    @JsonProperty("card_last4")
    public String cardLast4;

    @JsonProperty("device_id")
    public String deviceId;

    @JsonProperty("ip_address")
    public String ipAddress;

    @JsonProperty("fraud_type")
    public String fraudType;

    @JsonProperty("fraud_score")
    public Double fraudScore;

    @JsonProperty("velocity_flag")
    public Boolean velocityFlag;

    public Transaction() {
    }
}
