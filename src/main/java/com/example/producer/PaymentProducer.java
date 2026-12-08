package com.example.producer;

import com.example.model.PaymentEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Service
public class PaymentProducer {

    private static final Logger log =
            LoggerFactory.getLogger(PaymentProducer.class);

    private static final String TOPIC = "payment-events";

    private final KafkaTemplate<String, PaymentEvent> kafkaTemplate;

    public PaymentProducer(
            KafkaTemplate<String, PaymentEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    // One message every 12 seconds = 5 per minute
    @Scheduled(fixedRate = 12_000)
    public void publishPayment() {

        PaymentEvent event = new PaymentEvent(
                "PAY-" + UUID.randomUUID(),
                BigDecimal.valueOf(5000),
                "INR",
                "SUCCESS",
                Instant.now()
        );

        kafkaTemplate.send(
                TOPIC,
                event.paymentId(),
                event
        ).whenComplete((result, exception) -> {

            if (exception != null) {
                log.error("Payment publishing failed", exception);
            } else {
                log.info(
                        "Payment published: {} | Partition: {} | Offset: {}",
                        event.paymentId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset()
                );
            }
        });
    }
}
