package LLD.core;

public interface IPublisher {
    String getId();
    void publish(String topicId, Message message);
}
