package io.happysat.kafkalab.model;

public class CustomMessage {
    private String orderId;
    private String description;

    public CustomMessage() {
    }

    public CustomMessage(String orderId, String description) {
        this.orderId = orderId;
        this.description = description;
    }

    public String getOrderId() {
        return orderId;
    }

    public String getDescription() {
        return description;
    }

    public void setOrderId(String orderId) {
        this.orderId = orderId;
    }

    public void setDescription(String description) {
        this.description = description;
    }
}
