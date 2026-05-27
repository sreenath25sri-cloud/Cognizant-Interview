package com.sample.demo.listener;

import com.sample.demo.dto.ClaimEvent;
import com.sample.demo.service.EventPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class FraudListener {
    private final Logger log = LoggerFactory.getLogger(FraudListener.class);
    private final EventPublisher publisher;

    public FraudListener(EventPublisher publisher) {
        this.publisher = publisher;
    }

    @KafkaListener(topics = "${claims.topics.eligible}", groupId = "fraud-service", containerFactory = "kafkaListenerContainerFactory")
    public void handleEligible(ClaimEvent event) {
        log.info("FraudDetectionService received claim: {} amount={}", event.getId(), event.getAmount());

        if (event.getAmount() == null) {
            throw new IllegalArgumentException("missing amount");
        }

        if (event.getAmount() > 1000) {
            event.setStatus("FLAGGED");
            event.setReason("Amount exceeds threshold");
            publisher.publish("claim.flagged", event);
            log.info("Claim {} flagged as potential fraud", event.getId());
        } else {
            event.setStatus("APPROVED");
            publisher.publish("claim.approved", event);
            log.info("Claim {} approved", event.getId());
        }
    }
}
