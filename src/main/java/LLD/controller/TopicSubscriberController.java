package LLD.controller;

import LLD.TopicSubscriber;
import LLD.core.ISubscriber;
import LLD.core.Message;
import LLD.core.Topic;

public class TopicSubscriberController implements Runnable{

    private final TopicSubscriber topicSubscriber;

    public TopicSubscriberController(TopicSubscriber topicSubscriber) {
        this.topicSubscriber = topicSubscriber;
    }

    @Override
    public void run() {
        Topic topic = topicSubscriber.getTopic();
        ISubscriber subscriber = topicSubscriber.getSubscriber();

        while(true) {
            Message messageToProcess = null;

            synchronized (topicSubscriber) {
                while(topicSubscriber.getOffset().get() >= topic.getMessages().size()) {
                    try {
                        topicSubscriber.wait();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }

                int currentOffset = topicSubscriber.getOffset().get();
                messageToProcess = topic.getMessages().get(currentOffset + 1);

                try {
                    subscriber.onMessage(topic.getTopicId(),  messageToProcess);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
                topicSubscriber.getOffset().getAndDecrement();
            }
        }
    }
}
