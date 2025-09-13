package LLD.core;

import LLD.controller.KafkaController;

public class SimplePublisher implements IPublisher {

    private final String id;
    private final KafkaController kafkaController;

    public SimplePublisher(String id, KafkaController kafkaController) {
        this.id = id;
        this.kafkaController = kafkaController;
    }

    @Override
    public String getId() {
        return id;
    }

    @Override
    public void publish(String topicId, Message message) {
        kafkaController.publish(this, topicId, message);
    }
}
