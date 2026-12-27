package io.happysat.kafkalab;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

import io.happysat.kafkalab.model.CustomMessage;
import io.happysat.kafkalab.service.MessageConsumer;

public class MessageConsumerUnitTest {
    
    private final MessageConsumer consumer = new MessageConsumer();

    @Test
    void processValidOrderWithoutThrowing() {
        assertThatCode(() -> 
            consumer.listen(new CustomMessage("ord-1", "created"), 0)
        ).doesNotThrowAnyException();
    }

    @Test
    void throwsWhenDescriptionIsFail() {
        assertThatThrownBy(() -> 
            consumer.listen(new CustomMessage("ord-2", "fail"), 1)
        )
        .isInstanceOf(RuntimeException.class)
        .hasMessage("Simulated failure for ord-2");
    }
}
