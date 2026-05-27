package com.sample.demo.listener;

import com.sample.demo.dto.ClaimEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class NotificationListener {
    private final Logger log = LoggerFactory.getLogger(NotificationListener.class);

    @KafkaListener(topics = "${claims.topics.ineligible}", groupId = "notification-service")
    public void handleIneligible(ClaimEvent event) {
        log.info("[Notification] Claim {} is INELIGIBLE for patient {}. Reason: {}", event.getId(),
                event.getPatientId(), event.getReason());
    }

    @KafkaListener(topics = "${claims.topics.flagged}", groupId = "notification-service")
    public void handleFlagged(ClaimEvent event) {
        log.info("[Notification] Claim {} is FLAGGED for review. Amount: {} Reason: {}", event.getId(),
                event.getAmount(), event.getReason());
    }

    @KafkaListener(topics = "${claims.topics.approved}", groupId = "notification-service")
    public void handleApproved(ClaimEvent event) {
        log.info("[Notification] Claim {} is APPROVED for patient {}. Amount: {}", event.getId(), event.getPatientId(),
                event.getAmount());
    }
}
