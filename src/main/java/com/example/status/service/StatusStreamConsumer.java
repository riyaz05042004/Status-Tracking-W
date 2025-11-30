package com.example.status.stream;
import com.fasterxml.jackson.databind.ObjectMapper;

import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.connection.stream.*;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.beans.factory.annotation.Autowired;
import com.example.status.dao.OrderStateHistoryDao;
import com.example.status.entity.OrderStateHistoryEntity;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;
import java.util.Map;
import java.util.Optional;
@Service
public class StatusStreamConsumer {

    @Autowired
    private  StringRedisTemplate redisTemplate;


    @Value("${app.redis.stream}")
    private  String STREAM_KEY ;

    @Value("${app.redis.group}")
    private String GROUP_NAME;

    @Value("${app.redis.consumer}")
    private String CONSUMER_NAME;

    @Autowired
    private  OrderStateHistoryDao historyDao;

    @PostConstruct
    public void init() {
        startConsuming();
    }

    private void startConsuming() {

                    try {
                redisTemplate.opsForStream().createGroup(STREAM_KEY, GROUP_NAME);
            } catch (Exception e) {
                System.out.println("Group might already exist: " + e.getMessage());
            }

         
                try {
                    StreamOffset<String> offset  = StreamOffset.create(STREAM_KEY, ReadOffset.lastConsumed());

                    List<MapRecord<String, Object, Object>> messages =
                        redisTemplate.opsForStream().read(
                            Consumer.from(GROUP_NAME, CONSUMER_NAME),
                            StreamReadOptions.empty()
                                .count(10)
                                .block(Duration.ofSeconds(5)),
                            offset
                        );
                        System.out.println("offset:"+ offset);
                    System.out.println("messages being sent: " + messages);

                  for (MapRecord<String, Object, Object> message : messages) {
    System.out.println("Record ID: " + message.getId());
    System.out.println("Payload map: " + message.getValue());
}
                    if (messages != null) {
                        for (MapRecord<String, Object, Object> message : messages) {

                            String recordId = message.getId().getValue();
                            Map<Object, Object> data = message.getValue();
                            System.out.println(" New message received");
                            System.out.println("ID: " + recordId);
                            System.out.println("Data: " + data);

                           try {
                                writeToDatabase(recordId,data);
                                redisTemplate.opsForStream()
                                        .acknowledge(STREAM_KEY,GROUP_NAME, message.getId());

                                System.out.println("ACK SENT for " + recordId);

                            } 
                            catch (Exception e) {
                             System.err.println(" DB failed. Message NOT ACKED: " + recordId);
                                e.printStackTrace();
                            }
                        }
                    }

                } catch (Exception e) {
                    System.err.println("Error while reading stream: " + e.getMessage());
                }
            
        
    }
   private void writeToDatabase(String recordId,Map<Object, Object> data) throws Exception{

    try {

        Object payloadObj = data.get("payload"); 
        if (payloadObj == null) {
            System.err.println("Payload missing for record: " + recordId);
            return;
        }

       
        ObjectMapper objectMapper = new ObjectMapper();
        Map<String, Object> payloadMap = objectMapper.readValue(payloadObj.toString(), Map.class);
        String distributorId = payloadMap.get("distributorId").toString();
        String fundId        = payloadMap.get("fileid").toString();
       
        String currentState  = payloadMap.get("status").toString();
        String sourceService = payloadMap.get("sourceservice").toString();
        String timestampPart = recordId.split("-")[0];   
        long timestampMillis = Long.parseLong(timestampPart);

          String orderId = null;

        if (payloadMap.get("orderid") != null) {
            orderId = String.valueOf(payloadMap.get("orderid")).trim();
            if (orderId.isEmpty()) {
                orderId = null; 
            }
        }

        if (!"trade-capture".equalsIgnoreCase(sourceService) && orderId == null) {
            throw new IllegalArgumentException(
                    "orderId is required from this service: " + sourceService
            );
        }

        LocalDateTime eventTime = Instant
                .ofEpochMilli(timestampMillis)
                .atZone(ZoneId.systemDefault())
                .toLocalDateTime();

      
        String previousState = null;

        var lastRecord = historyDao.findTopByDistributorIdAndFundIdAndOrderIdOrderByEventTimeDesc(
    distributorId,
    fundId,
    orderId
);


        if (lastRecord.isPresent()) {
            previousState = lastRecord.get().getCurrentState();
        }

        OrderStateHistoryEntity entity = new OrderStateHistoryEntity();
        entity.setDistributorId(distributorId);
        entity.setFundId(fundId);
        entity.setOrderId(orderId);
        entity.setPreviousState(previousState);
        entity.setCurrentState(currentState);
        entity.setEventTime(eventTime);

        historyDao.save(entity);

        System.out.println("Order " + orderId +
                " [" + distributorId + "," + fundId + "] : " +
                previousState + " → " + currentState);

    } 
    catch (NullPointerException e) {
        System.err.println(" Missing required field in Redis message: " + e.getMessage());
         throw e; 
    }
    catch (Exception e) {
        System.err.println(" DB write failed for message: " + data);
        e.printStackTrace();
         throw e; 
    }
}

}
