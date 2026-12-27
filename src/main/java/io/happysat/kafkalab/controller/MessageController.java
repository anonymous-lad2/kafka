package io.happysat.kafkalab.controller;

import io.happysat.kafkalab.model.CustomMessage;
import io.happysat.kafkalab.service.MessageProducer;
import lombok.RequiredArgsConstructor;

import org.springframework.web.bind.annotation.*;

@RestController
@RequiredArgsConstructor
@RequestMapping("/app")
public class MessageController {

    private final MessageProducer messageProducer;

    @GetMapping()
    public String Welcome() {
        return "Welcome! Have a great day ahead";
    }

    @PostMapping("/send")
    public void SendMessage(@RequestBody CustomMessage message) {
        messageProducer.sendMessage(message);
    }
}
