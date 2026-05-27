package com.sample.demo.listener;

import com.sample.demo.dto.ClaimEvent;
import com.sample.demo.service.EventPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class EligibilityListener {

    private final Logger log = LoggerFactory.getLogger(EligibilityListener.class);
    private final EventPublisher publisher;

    public EligibilityListener(EventPublisher publisher) {
        this.publisher = publisher;
    }

    @KafkaListener(topics = "${claims.topics.created}", groupId = "eligibility-service", containerFactory = "kafkaListenerContainerFactory")
    public void handleClaimCreated(ClaimEvent event) {
        log.info("EligibilityService received claim: {}", event.getId());

        if (event.getPatientId() != null && event.getPatientId().contains("error")) {
            // simulate processing error to exercise DLT
            throw new IllegalStateException("simulated eligibility processing failure");
        }

        boolean eligible = Math.abs(event.getPatientId().hashCode()) % 2 == 0;

        if (eligible) {
            event.setStatus("ELIGIBLE");
            publisher.publish("claim.eligible", event);
            log.info("Claim {} eligible", event.getId());
        } else {
            event.setStatus("INELIGIBLE");
            event.setReason("Patient not eligible per mock rules");
            publisher.publish("claim.ineligible", event);
            log.info("Claim {} ineligible", event.getId());
        }
    }
}
