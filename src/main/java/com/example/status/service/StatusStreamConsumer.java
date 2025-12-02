package com.example.status.service;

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
import org.springframework.data.domain.Range;
import java.util.ArrayList;
import org.springframework.data.redis.connection.stream.PendingMessage;
import org.springframework.data.redis.connection.stream.PendingMessages;
import org.springframework.data.redis.connection.stream.RecordId;
import java.util.List;
import java.util.Map;

@Service
public class StatusStreamConsumer {

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Value("${app.redis.stream}")
    private String STREAM_KEY;

    @Value("${app.redis.group}")
    private String GROUP_NAME;

    @Value("${app.redis.consumer}")
    private String CONSUMER_NAME;

    @Autowired
    private OrderStateHistoryDao historyDao;

    @PostConstruct
    public void init() {
        // Run consumer in a dedicated thread so it keeps polling for new messages
        Thread t = new Thread(() -> {
            try {
                Thread.sleep(2000); // give Redis and DB a moment to be ready
                startConsuming();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "status-stream-consumer");
        t.setDaemon(true);
        t.start();
    }

    private void startConsuming() {
        while (true) {
            try {
                try {
                    redisTemplate.opsForStream().createGroup(STREAM_KEY, GROUP_NAME);
                } catch (Exception e) {
                    // group may already exist
                }

                // Re-claim stale pending messages (those that failed earlier)
                reclaimPending(Duration.ofSeconds(30), 50);

                // Use the consumer-group offset to fetch NEW messages (XREADGROUP ... >)
                StreamOffset<String> offset = StreamOffset.create(STREAM_KEY, ReadOffset.lastConsumed());

                List<MapRecord<String, Object, Object>> messages = redisTemplate.opsForStream().read(
                        Consumer.from(GROUP_NAME, CONSUMER_NAME),
                        StreamReadOptions.empty().count(10).block(Duration.ofSeconds(5)),
                        offset);

                if (messages != null && !messages.isEmpty()) {
                    for (MapRecord<String, Object, Object> message : messages) {
                        handleWithAck(message);
                    }
                }

            } catch (Exception e) {
                System.err.println("Error while reading stream: " + e.getMessage());
                try {
                    Thread.sleep(2000);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    /**
     * Handle a single record with DB write + ACK. Leaves message pending on failure
     * for retry via reclaimPending.
     */
    private void handleWithAck(MapRecord<String, Object, Object> message) {
        String recordId = message.getId().getValue();
        Map<Object, Object> data = message.getValue();
        try {
            writeToDatabase(recordId, data);
            redisTemplate.opsForStream().acknowledge(STREAM_KEY, GROUP_NAME, message.getId());
            System.out.println("ACK SENT for " + recordId);
        } catch (Exception e) {
            System.err.println("DB failed. Message NOT ACKED: " + recordId);
            e.printStackTrace();
        }
    }

    /**
     * Re-claim pending messages that have been idle for at least minIdle and
     * attempt to process them again.
     */
    private void reclaimPending(Duration minIdle, int batchSize) {
        try {
            PendingMessages pending = redisTemplate.opsForStream().pending(STREAM_KEY, GROUP_NAME, Range.unbounded(),
                    batchSize);
            if (pending == null || pending.isEmpty()) {
                return;
            }

            List<RecordId> toClaim = new ArrayList<>();
            for (PendingMessage pm : pending) {
                if (pm.getElapsedTimeSinceLastDelivery().compareTo(minIdle) >= 0) {
                    toClaim.add(pm.getId());
                }
            }

            if (toClaim.isEmpty()) {
                return;
            }

            List<MapRecord<String, Object, Object>> claimed = redisTemplate.opsForStream().claim(
                    STREAM_KEY, GROUP_NAME, CONSUMER_NAME, minIdle, toClaim.toArray(new RecordId[0]));

            if (claimed != null) {
                for (MapRecord<String, Object, Object> record : claimed) {
                    handleWithAck(record);
                }
            }
        } catch (Exception e) {
            System.err.println("Failed to reclaim pending messages: " + e.getMessage());
        }
    }

    private void writeToDatabase(String recordId, Map<Object, Object> data) throws Exception {
        try {
            Object payloadObj = data.get("payload");
            if (payloadObj == null) {
                System.err.println("Payload missing for record: " + recordId);
                return;
            }

            ObjectMapper objectMapper = new ObjectMapper();
            Map<String, Object> payloadMap;
            if (payloadObj instanceof Map) {
                payloadMap = (Map<String, Object>) payloadObj;
            } else {
                String raw = payloadObj.toString();
                // Log raw payload for debugging
                System.out.println("Raw payload for record " + recordId + ": " + raw);
                try {
                    payloadMap = (Map<String, Object>) objectMapper.readValue(raw, Map.class);
                } catch (com.fasterxml.jackson.core.JsonParseException ex) {
                    // Try to repair common bad-JSON patterns (single quotes) and reparse
                    boolean reparsed = false;
                    payloadMap = new java.util.HashMap<>();
                    String trimmed = raw.trim();
                    try {
                        String attempt = trimmed.replace('\'', '"');
                        payloadMap = (Map<String, Object>) objectMapper.readValue(attempt, Map.class);
                        reparsed = true;
                    } catch (Exception ex2) {
                        // reparsing failed; fall back to a forgiving parser
                    }

                    if (!reparsed) {
                        if (trimmed.startsWith("{") && trimmed.endsWith("}")) {
                            String inner = trimmed.substring(1, trimmed.length() - 1);
                            // split on commas not inside quotes is complex; do a simple scan
                            java.util.List<String> parts = new java.util.ArrayList<>();
                            StringBuilder cur = new StringBuilder();
                            boolean inDouble = false;
                            boolean inSingle = false;
                            for (int i = 0; i < inner.length(); i++) {
                                char c = inner.charAt(i);
                                if (c == '"' && !inSingle)
                                    inDouble = !inDouble;
                                else if (c == '\'' && !inDouble)
                                    inSingle = !inSingle;
                                if (c == ',' && !inDouble && !inSingle) {
                                    parts.add(cur.toString());
                                    cur.setLength(0);
                                } else {
                                    cur.append(c);
                                }
                            }
                            if (cur.length() > 0)
                                parts.add(cur.toString());

                            for (String part : parts) {
                                String[] kv = part.split(":", 2);
                                if (kv.length == 2) {
                                    String k = kv[0].trim();
                                    String v = kv[1].trim();
                                    // strip surrounding quotes (single or double)
                                    k = k.replaceAll("^[\"']|[\"']$", "");
                                    v = v.replaceAll("^[\"']|[\"']$", "");
                                    payloadMap.put(k, v);
                                }
                            }
                        }
                    }
                }
                // Log parsed payload for debugging
                System.out.println("Parsed payload for record " + recordId + ": " + payloadMap);
            }

            // Extract necessary fields - handle both trade-capture and other-services
            // formats
            String sourceService = getStringValue(payloadMap, "sourceservice");
            String status = getStringValue(payloadMap, "status");
            String fileId = getStringValue(payloadMap, "fileId", "files_id", "file_id");
            String orderId = getStringValue(payloadMap, "orderId", "order_id");
            String distributorId = getStringValue(payloadMap, "distributorId", "distributor_id");
            // mqid may be provided by upstream systems — if present, process without fileId
            // checks
            String mqid = getStringValue(payloadMap, "mqid");

            // If distributorId is not found, try to get it from firmId / firm_id (backwards
            // compatibility)
            if (distributorId == null) {
                distributorId = getStringValue(payloadMap, "firmId", "firm_id");
            }

            // Validation rules:
            // - Incoming must contain either fileId or mqid. If neither present, skip
            // processing.
            // - If mqid is present, process the message without additional identifier
            // checks.
            // - If mqid is absent but fileId present: for trade-capture fileId is required;
            // for other services orderId+distributorId are required.

            if (fileId == null && mqid == null) {
                System.err.println("Skipping record " + recordId + ": neither fileId nor mqid present");
                return;
            }

            if (mqid == null) {
                // mqid absent: validate identifiers based on service type
                if ("trade-capture".equalsIgnoreCase(sourceService)) {
                    // Trade-capture messages require fileId
                    if (fileId == null) {
                        System.err.println("fileId required for trade-capture service: " + recordId);
                        return;
                    }
                } else {
                    // Other services require orderId + distributorId (from firm_id)
                    if (orderId == null || distributorId == null) {
                        System.err.println("orderId and distributorId (from firm_id) required for service: "
                                + sourceService + " in record: " + recordId);
                        return;
                    }
                    // Also require the related fileId record to already exist in DB
                    if (fileId != null && !historyDao.existsByFileId(fileId)) {
                        throw new IllegalStateException(
                                "fileId " + fileId + " not found yet for order: " + orderId + " (" + recordId + ")");
                    }
                }

            }

            // Extract timestamp from Redis Stream ID (format: timestamp-sequence, e.g.,
            // 1764575922859-0)
            String timestampPart = recordId.split("-")[0];
            long timestampMillis = Long.parseLong(timestampPart);

            // Convert milliseconds to LocalDateTime
            LocalDateTime eventTime = Instant
                    .ofEpochMilli(timestampMillis)
                    .atZone(ZoneId.systemDefault())
                    .toLocalDateTime();

            System.out.println("⏰ Event Time extracted from Redis ID '" + recordId + "': " + eventTime);

            // Get previous state from DB when helpful.
            // If mqid is present, we skip previous-state lookup (process as a
            // new/independent message).
            String previousState = null;
            java.util.Optional<com.example.status.entity.OrderStateHistoryEntity> lastRecord = java.util.Optional
                    .empty();

            if (mqid == null) {
                if (fileId != null) {
                    lastRecord = historyDao.findTopByFileIdOrderByEventTimeDesc(fileId);
                } else if (orderId != null && distributorId != null) {
                    lastRecord = historyDao.findTopByOrderIdAndDistributorIdOrderByEventTimeDesc(orderId,
                            distributorId);
                }

                if (lastRecord.isPresent()) {
                    previousState = lastRecord.get().getCurrentState();
                }
            }

            // Create and save entity
            OrderStateHistoryEntity entity = new OrderStateHistoryEntity();
            entity.setFileId(fileId);
            entity.setOrderId(orderId);
            entity.setDistributorId(distributorId);
            entity.setMqid(mqid);
            entity.setPreviousState(previousState);
            entity.setCurrentState(status);
            entity.setSourceService(sourceService);
            entity.setEventTime(eventTime);

            historyDao.save(entity);

            System.out.println("💾 Saved to DB: fileId=" + fileId +
                    " orderId=" + orderId +
                    " [distributor=" + distributorId + "] : " +
                    previousState + " → " + status +
                    " (source: " + sourceService + ")");

        } catch (NullPointerException e) {
            System.err.println("Missing required field in Redis message: " + e.getMessage());
            throw e;
        } catch (Exception e) {
            System.err.println("DB write failed for message: " + data);
            e.printStackTrace();
            throw e;
        }
    }

    /**
     * Extract string value from map, trying multiple possible field names
     * 
     * @param map        the payload map
     * @param fieldNames possible names for the field (case-sensitive)
     * @return the value or null if not found
     */
    private String getStringValue(Map<String, Object> map, String... fieldNames) {
        if (map == null || fieldNames == null || fieldNames.length == 0) {
            return null;
        }

        for (String fieldName : fieldNames) {
            Object value = map.get(fieldName);
            if (value != null) {
                String strValue = String.valueOf(value).trim();
                if (!strValue.isEmpty() && !"null".equalsIgnoreCase(strValue)) {
                    return strValue;
                }
            }
        }
        return null;
    }

}
