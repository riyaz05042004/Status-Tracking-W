package com.example.status.dao;
import com.example.status.entity.OrderStateHistoryEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import java.util.Optional;  
public interface OrderStateHistoryDao extends JpaRepository<OrderStateHistoryEntity, Long> {

    Optional<OrderStateHistoryEntity> findTopByDistributorIdAndFundIdAndOrderIdOrderByEventTimeDesc(
        String distributorId,
        String fundId,
        String orderId
    );

}   