package com.tricore.pedidos.config;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitConfig {

    public static final String EXCHANGE = "saga.events";
    public static final String DLX = "saga.dlx";
    public static final String DLQ = "saga.dlq";

    @Bean
    TopicExchange sagaEventsExchange() {
        return new TopicExchange(EXCHANGE);
    }

    @Bean
    TopicExchange sagaDlx() {
        return new TopicExchange(DLX, true, false);
    }

    // Cola de negocio: alertas de stock bajo publicadas por el Servicio B (Python).
    @Bean
    Queue stockBajoQueue() {
        return QueueBuilder.durable("java.stock_bajo")
                .withArgument("x-dead-letter-exchange", DLX)
                .build();
    }

    @Bean
    Binding stockBajoBinding(Queue stockBajoQueue,
                             @Qualifier("sagaEventsExchange") TopicExchange sagaEventsExchange) {
        return BindingBuilder.bind(stockBajoQueue)
                .to(sagaEventsExchange)
                .with("inventario.stock_bajo");
    }

    // Dead Letter Queue comun: recibe mensajes no procesables de todas las colas.
    @Bean
    Queue sagaDlq() {
        return QueueBuilder.durable(DLQ).build();
    }

    @Bean
    Binding sagaDlqBinding(Queue sagaDlq, @Qualifier("sagaDlx") TopicExchange sagaDlx) {
        return BindingBuilder.bind(sagaDlq).to(sagaDlx).with("#");
    }

    @Bean
    MessageConverter jsonMessageConverter() {
        return new Jackson2JsonMessageConverter();
    }

    @Bean
    RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory,
                                  MessageConverter jsonMessageConverter) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(jsonMessageConverter);
        template.setConfirmCallback((correlationData, ack, cause) -> {
            if (!ack) {
                String eventId = correlationData != null ? correlationData.getId() : "null";
                org.slf4j.LoggerFactory.getLogger(RabbitConfig.class)
                        .warn("NACK del broker: eventId={} causa={}",
                                eventId, cause != null ? cause : "sin causa");
            }
        });
        return template;
    }
}
