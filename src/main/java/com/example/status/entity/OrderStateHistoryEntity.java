package com.example.status.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Data
@Entity
@NoArgsConstructor
@AllArgsConstructor
@Table(name = "order_state_history")
public class OrderStateHistoryEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "distributor_id", nullable = false)
    private String distributorId;

    @Column(name = "fund_id", nullable = false)
    private String fundId;

    @Column(name = "order_id", nullable = false)
    private String orderId;

    @Column(name = "previous_state")
    private String previousState;

    @Column(name = "current_state", nullable = false)
    private String currentState;

    @Column(name = "event_time", nullable = false)
    private LocalDateTime eventTime;  
}