package org.example.chatapplication.consumer;

import org.example.chatapplication.model.Messages;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

@Service
public class ChatConsumer {
    private final List<Messages> messageStore = new CopyOnWriteArrayList<>();

    @KafkaListener(topics = "chat-message", groupId = "chat-group")
    public void listen(Messages msg) {
        messageStore.add(msg);
        System.out.println("Received message: " + msg);
    }

    public List<Messages> getMessages() {
        return new ArrayList<>(messageStore);
    }
}
