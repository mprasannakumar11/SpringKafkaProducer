package com.example.model;

import java.math.BigDecimal;
import java.time.Instant;

public record PaymentEvent(
        String paymentId,
        BigDecimal amount,
        String currency,
        String status,
        Instant createdAt
) {}
