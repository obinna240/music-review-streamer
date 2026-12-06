package com.osztech.dataflow.utils;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubIO;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubMessage;
import org.apache.beam.sdk.values.PCollection;


public class MusicPubsourceUtils {

    String subscription;

    public MusicPubsourceUtils(String subscription) {
        this.subscription = subscription;
    }

    PCollection<PubsubMessage> createSource(Pipeline p)  {
        var io = PubsubIO
                .readMessagesWithAttributes()
                .withTimestampAttribute("ce-time")
                .fromSubscription(subscription);
        return p.apply(String.format("Read events from PubSub %s subscription", subscription), io);
    }

}
