package LLD.core;

public interface ISubscriber {
    String getId();
    void onMessage(String topicId, Message message) throws InterruptedException;
}
