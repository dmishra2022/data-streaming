package com.frauddetection.function;

import com.frauddetection.model.FraudAlert;
import com.frauddetection.model.Transaction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

/**
 * Applies the fraud detection rules that mirror the Spark implementation and
 * augments them with a per-user, event-time stateful counter that flags bursts
 * of {@value #VELOCITY_THRESHOLD}+ transactions within a
 * {@value #VELOCITY_WINDOW_MS}ms window.
 *
 * <p>Rules and thresholds intentionally match {@code spark-streaming/fraud_detector.py}
 * so both engines emit identical alerts.
 */
public class FraudDetectionProcessFunction extends KeyedProcessFunction<String, Transaction, FraudAlert> {

    private static final long serialVersionUID = 1L;

    private static final Set<String> HIGH_RISK_LOCATIONS =
            new HashSet<>(Arrays.asList("RU", "CN", "NG", "VN", "KP", "IR"));

    private static final double AMOUNT_SPIKE_THRESHOLD = 1000.0;
    private static final double SCORE_AMOUNT_SPIKE = 0.85;
    private static final double SCORE_LOCATION_MISMATCH = 0.75;
    private static final double SCORE_HIGH_VELOCITY = 0.70;
    private static final double SCORE_EXPLICIT_FRAUD_DEFAULT = 0.80;
    private static final double SCORE_STATEFUL_VELOCITY = 0.70;
    private static final double ALERT_THRESHOLD = 0.5;

    private static final int VELOCITY_THRESHOLD = 5;
    private static final long VELOCITY_WINDOW_MS = 10_000L;

    private static final DateTimeFormatter EVENT_TS_FORMAT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter DETECTION_TS_FORMAT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneOffset.UTC);

    private transient ValueState<Long> recentTxCount;
    private transient ValueState<Long> windowStartMs;

    @Override
    public void open(Configuration parameters) {
        this.recentTxCount = getRuntimeContext().getState(
                new ValueStateDescriptor<>("recentTxCount", Long.class));
        this.windowStartMs = getRuntimeContext().getState(
                new ValueStateDescriptor<>("windowStartMs", Long.class));
    }

    @Override
    public void processElement(Transaction tx, Context ctx, Collector<FraudAlert> out) throws Exception {
        StringBuilder flags = new StringBuilder();
        double score = 0.0;

        boolean amountSpike = tx.amount > AMOUNT_SPIKE_THRESHOLD;
        boolean locationMismatch = (tx.location != null && HIGH_RISK_LOCATIONS.contains(tx.location))
                || "location_mismatch".equals(tx.fraudType);
        boolean highVelocity = Boolean.TRUE.equals(tx.velocityFlag)
                || "velocity".equals(tx.fraudType);
        boolean hasExplicitFraud = tx.fraudType != null;

        if (amountSpike) {
            score = SCORE_AMOUNT_SPIKE;
            appendFlag(flags, "AMOUNT_SPIKE");
        } else if (locationMismatch) {
            score = SCORE_LOCATION_MISMATCH;
            appendFlag(flags, "LOCATION_MISMATCH");
        } else if (highVelocity) {
            score = SCORE_HIGH_VELOCITY;
            appendFlag(flags, "HIGH_VELOCITY");
        } else if (hasExplicitFraud) {
            score = tx.fraudScore != null ? tx.fraudScore : SCORE_EXPLICIT_FRAUD_DEFAULT;
        }

        long statefulCount = incrementVelocityWindow(tx.eventTime, ctx);
        if (statefulCount >= VELOCITY_THRESHOLD) {
            appendFlag(flags, "STATEFUL_VELOCITY");
            if (score < SCORE_STATEFUL_VELOCITY) {
                score = SCORE_STATEFUL_VELOCITY;
            }
        }

        double finalScore = tx.fraudScore != null ? tx.fraudScore : score;

        String finalFlags;
        if (flags.length() > 0) {
            finalFlags = flags.toString();
        } else if (tx.fraudType != null) {
            finalFlags = tx.fraudType;
        } else {
            finalFlags = "SUSPICIOUS_ACTIVITY";
        }

        if (finalScore >= ALERT_THRESHOLD) {
            out.collect(buildAlert(tx, finalScore, finalFlags));
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<FraudAlert> out) throws Exception {
        Long start = windowStartMs.value();
        if (start != null && timestamp >= start + VELOCITY_WINDOW_MS) {
            recentTxCount.clear();
            windowStartMs.clear();
        }
    }

    private long incrementVelocityWindow(long eventTime, Context ctx) throws Exception {
        Long start = windowStartMs.value();
        Long count = recentTxCount.value();

        if (start == null || eventTime >= start + VELOCITY_WINDOW_MS) {
            start = eventTime;
            count = 0L;
            windowStartMs.update(start);
            ctx.timerService().registerEventTimeTimer(start + VELOCITY_WINDOW_MS);
        }
        count = count + 1;
        recentTxCount.update(count);
        return count;
    }

    private static void appendFlag(StringBuilder flags, String flag) {
        if (flags.length() > 0) {
            flags.append(", ");
        }
        flags.append(flag);
    }

    private static FraudAlert buildAlert(Transaction tx, double score, String flags) {
        FraudAlert alert = new FraudAlert();
        alert.transactionId = tx.transactionId;
        alert.userId = tx.userId;
        alert.eventTimestamp = EVENT_TS_FORMAT.format(Instant.ofEpochMilli(tx.eventTime));
        alert.amount = tx.amount;
        alert.merchant = tx.merchant;
        alert.location = tx.location;
        alert.fraudScore = score;
        alert.fraudFlags = flags;
        alert.deviceId = tx.deviceId;
        alert.detectionTime = DETECTION_TS_FORMAT.format(Instant.now());
        return alert;
    }
}
