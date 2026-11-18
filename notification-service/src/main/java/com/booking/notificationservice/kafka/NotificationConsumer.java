package com.booking.notificationservice.kafka;

import com.booking.common.events.MessageHeaders;
import com.booking.common.idempotency.IdempotencyGuard;
import com.booking.common.messaging.KafkaRecords;
import com.booking.notificationservice.event.NotificationMsg;
import com.booking.notificationservice.services.EmailService;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import lombok.experimental.FieldDefaults;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

import java.util.List;
import java.util.UUID;

import static com.booking.notificationservice.common.Constant.TOPIC_USER_OB;

@Component
@Slf4j
@FieldDefaults(level = AccessLevel.PRIVATE, makeFinal = true)
@RequiredArgsConstructor
public class NotificationConsumer {

    static final String CONSUMER = "notification-service.user-ob";

    EmailService emailService;
    IdempotencyGuard idempotencyGuard;
    ObjectMapper objectMapper;


    @KafkaListener(topics = TOPIC_USER_OB)
    @Transactional
    public void listenNotificationDelivery(ConsumerRecord<String, String> record) {
        // only outbox producers (keycloak-account-service) set x-message-id; profile-service and
        // identity-service publish directly, so their messages cannot be de-duplicated
        if (record.headers().lastHeader(MessageHeaders.MESSAGE_ID) != null) {
            UUID messageId = KafkaRecords.messageId(record);
            if (!idempotencyGuard.tryAcquire(messageId, CONSUMER)) {
                log.info("Duplicate notification {} skipped", messageId);
                return;
            }
        }

        NotificationMsg message = objectMapper.readValue(record.value(), NotificationMsg.class);
        log.info("Message received: {}", message);
        log.info("Sending email..........");
//        emailService.sendEmail(SendEmail.builder()
//                .to(List.of(Recipient.builder()
//                        .email(message.getRecipient())
//                        .name("Recipient name")
//                        .build()))
//                .subject(message.getSubject())
//                .htmlContent(message.getBody())
//                .build());
    }
}
