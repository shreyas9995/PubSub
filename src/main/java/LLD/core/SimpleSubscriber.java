package LLD.core;

public class SimpleSubscriber implements ISubscriber {
    private final String id;

    public SimpleSubscriber(String id) {
        this.id = id;
    }

    @Override
    public String getId() {
        return id;
    }

    @Override
    public void onMessage(String topicId, Message message) throws InterruptedException{
        System.out.println("Subscriber " + id + " received the message: " + message.getMessage());
        Thread.sleep(500);
    }
}
