package com.sample.demo.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.UUID;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ClaimEvent {
    private UUID id;
    private String patientId;
    private String providerId;
    private Double amount;
    private String claimType;
    private String status;
    private String reason;
    private Instant createdAt;
}
