package demo.ws.listener;

import com.rabbitmq.client.Channel;
import demo.ws.websocket.NotificationHandler;
import events.UserRatedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.*;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.io.IOException;

@Component
public class NotificationListener {
    private static final Logger log = LoggerFactory.getLogger(NotificationListener.class);
    private final NotificationHandler notificationHandler;

    public NotificationListener(NotificationHandler notificationHandler) {
        this.notificationHandler = notificationHandler;
    }

    @RabbitListener(bindings = @QueueBinding(
                    value = @Queue(name = "q.notifications.browser", durable = "true", arguments = {
                            @Argument(name = "x-dead-letter-exchange", value = "dlx-exchange-rating"),
                            @Argument(name = "x-dead-letter-routing-key", value = "dlq.notifications-rating")}),
                    exchange = @Exchange(name = "analytics-fanout", type = "fanout")
            )
    )
    public void handleUserRatedEvent(@Payload UserRatedEvent event, Channel channel, @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws IOException {
        try {
            log.info("Received event from RabbitMQ: {}", event);

            // Формируем сообщение для пользователя
            String userMessage = String.format(
                    "{\"type\": \"RATING_UPDATE\", \"userId\": %d,\"score\": %d, \"verdict\": \"%s\"}", event.userId(), event.score(), event.verdict());

            // Отправляем в браузер
            notificationHandler.broadcast(userMessage);

            channel.basicAck(deliveryTag, false);
        } catch (Exception e) {
            channel.basicNack(deliveryTag, false, false);
        }
    }

    @RabbitListener(bindings = @QueueBinding(
            value = @Queue(name = "q.notifications.browser.dlq", durable = "true"),
            exchange = @Exchange(name = "dlx-exchange-rating", type = "topic", durable = "true"),
            key = "dlq.notifications-rating"))
    public void handleDlqMessagesRating(Object failedMessage) {
        log.error("!!! Received message in DLQ user-rating: {}", failedMessage);
    }
}
