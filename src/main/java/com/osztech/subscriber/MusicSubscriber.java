package com.osztech.subscriber;

import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.grpc.GrpcTransportChannel;
import com.google.api.gax.rpc.FixedTransportChannelProvider;
import com.google.cloud.pubsub.v1.SubscriptionAdminClient;
import com.google.cloud.pubsub.v1.SubscriptionAdminSettings;
import com.google.pubsub.v1.PushConfig;
import com.google.pubsub.v1.Subscription;
import com.google.pubsub.v1.SubscriptionName;
import com.google.pubsub.v1.TopicName;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.apache.beam.repackaged.core.org.apache.commons.lang3.StringUtils;

import java.io.IOException;
import java.util.Optional;
import java.util.Objects;

public class MusicSubscriber {

    public static void createSubscription(String project, String topic) throws IOException {

        String validProject = Objects.requireNonNull(project, "project must not be null");
        String validTopic = Objects.requireNonNull(topic, "topic must not be null");

        if (validProject.isBlank()) {
            throw new IllegalArgumentException("project must not be blank");
        }
        if (validTopic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }

        try (SubscriptionAdminClient subscriptionAdminClient = SubscriptionAdminClient.create(createSubscriptionAdminSettings())) {
            TopicName topicName = TopicName.of(project, topic);
            SubscriptionName subscriptionName = SubscriptionName.of("", "");
            Subscription subscription = subscriptionAdminClient.createSubscription(subscriptionName,
                    topicName,
                    PushConfig.getDefaultInstance(),
                    20);
        }
    }

    private static SubscriptionAdminSettings createSubscriptionAdminSettings() throws IOException {
        SubscriptionAdminSettings.Builder pubsubClientSettings = SubscriptionAdminSettings.newBuilder();

        String pubsubEmulatorHost = System.getenv("PUBSUB_EMULATOR_HOST");
//        Optional.ofNullable(pubsubEmulatorHost)
//                .filter(StringUtils::isNotBlank)
//                .map(host -> {
//                    ManagedChannel channel = ManagedChannelBuilder.forTarget(host)
//                            .usePlaintext()
//                            .build();
//                    return builder
//                            .setTransportChannelProvider(
//                                    FixedTransportChannelProvider.create(GrpcTransportChannel.create(channel))
//                            )
//                            .setCredentialsProvider(NoCredentialsProvider.create());
//                })
//                .orElse(builder);
        if (StringUtils.isNotBlank(pubsubEmulatorHost)) {
            ManagedChannel channel = ManagedChannelBuilder.forTarget(pubsubEmulatorHost).usePlaintext().build();
            FixedTransportChannelProvider channelProvider = FixedTransportChannelProvider.create(GrpcTransportChannel.create(channel));
            NoCredentialsProvider credentialsProvider = NoCredentialsProvider.create();
            pubsubClientSettings.setTransportChannelProvider(channelProvider).setCredentialsProvider(credentialsProvider);
        }
        return pubsubClientSettings.build();
    }
}
