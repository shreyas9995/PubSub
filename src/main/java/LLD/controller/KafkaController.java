package LLD.controller;

import LLD.TopicSubscriber;
import LLD.core.*;

import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class KafkaController {

    Map<String, Topic> topics;
    Map<String, List<TopicSubscriber>> topicSubscribers;
    AtomicInteger topicIdCounter;
    private final ExecutorService subscriberExecutor;

    public KafkaController() {
        this.topics = new ConcurrentHashMap<>();
        this.topicSubscribers = new ConcurrentHashMap<>();
        this.topicIdCounter = new AtomicInteger(0);
        this.subscriberExecutor = Executors.newCachedThreadPool();
    }

    public Topic createTopic(String topicName) {
        String topicId = String.valueOf(topicIdCounter.getAndIncrement());
        Topic topic = new Topic(topicName, topicId);
        topics.put(topicId, topic);
        topicSubscribers.put(topicId, new CopyOnWriteArrayList<>());
        System.out.println("created topic " + topic.getTopicName());

        return topic;
    }

    public void subscribe(String topicId, ISubscriber subscriber) {
        Topic topic = topics.get(topicId);
        if(topic == null) {
            System.out.println("Error: Topic doesn't exists");
            return;
        }

        TopicSubscriber ts = new TopicSubscriber(topic, subscriber);
        topicSubscribers.get(topicId).add(ts);

        subscriberExecutor.submit(new TopicSubscriberController(ts));
    }

    public void publish(IPublisher publisher, String topicId, Message message) {
        Topic topic = topics.get(topicId);

        if(topic == null) {
            System.out.println("Error: Topic doesn't exists");
            return;
        }

        topic.addMessage(message);

        List<TopicSubscriber> topicSubscribers = this.topicSubscribers.get(topicId);
        for(TopicSubscriber topicSubscriber : topicSubscribers) {
            topicSubscriber.notify();
        }

        System.out.println(
                "Message " + message.getMessage() +  "published to topic: " + topic.getTopicName());
    }

    public void resetOffset(ISubscriber subscriber, String topicId, int newOffset) {

        List<TopicSubscriber> topicSubscribers = this.topicSubscribers.get(topicId);

        if(topicSubscribers == null) {
            System.out.println("Error: Topic doesn't exists");
            return;
        }

        for(TopicSubscriber ts : topicSubscribers) {
            if (ts.getSubscriber().getId().equals(subscriber.getId())) {
                ts.getOffset().set(newOffset);
            }

            ts.notify();
            break;
        }
    }

    public void shutdown() {
        subscriberExecutor.shutdown();
        try {
            if (!subscriberExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                subscriberExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            subscriberExecutor.shutdownNow();
        }
    }
}
