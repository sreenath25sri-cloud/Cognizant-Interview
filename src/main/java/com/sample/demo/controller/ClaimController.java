package com.sample.demo.controller;

import com.sample.demo.dto.ClaimEvent;
import com.sample.demo.dto.ClaimRequest;
import com.sample.demo.service.EventPublisher;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import jakarta.validation.Valid;
import java.time.Instant;
import java.util.UUID;

@RestController
@RequestMapping("/api/claims")
@Validated
public class ClaimController {

    private final EventPublisher publisher;

    public ClaimController(EventPublisher publisher) {
        this.publisher = publisher;
    }

    @PostMapping
    public ResponseEntity<ClaimEvent> createClaim(@Valid @RequestBody ClaimRequest req) {
        ClaimEvent event = ClaimEvent.builder()
                .id(UUID.randomUUID())
                .patientId(req.getPatientId())
                .providerId(req.getProviderId())
                .amount(req.getAmount())
                .claimType(req.getClaimType())
                .status("CREATED")
                .createdAt(Instant.now())
                .build();

        publisher.publish("claim.created", event);
        return ResponseEntity.accepted().body(event);
    }
}
