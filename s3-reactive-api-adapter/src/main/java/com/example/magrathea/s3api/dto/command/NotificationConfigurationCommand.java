package com.example.magrathea.s3api.dto.command;

import tools.jackson.dataformat.xml.annotation.JacksonXmlElementWrapper;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

import java.util.List;

/**
 * Command DTO for PutBucketNotification XML body.
 * Accepts both legacy {@code <EventConfiguration>} and canonical AWS S3
 * {@code <QueueConfiguration>}, {@code <TopicConfiguration>}, and {@code <CloudFunctionConfiguration>}.
 */
@JacksonXmlRootElement(localName = "NotificationConfiguration")
public record NotificationConfigurationCommand(
    @JacksonXmlElementWrapper(localName = "EventConfiguration", useWrapping = false)
    @JacksonXmlProperty(localName = "EventConfiguration")
    List<EventConfiguration> eventConfigurations,
    @JacksonXmlElementWrapper(localName = "QueueConfiguration", useWrapping = false)
    @JacksonXmlProperty(localName = "QueueConfiguration")
    List<QueueConfiguration> queueConfigurations,
    @JacksonXmlElementWrapper(localName = "TopicConfiguration", useWrapping = false)
    @JacksonXmlProperty(localName = "TopicConfiguration")
    List<TopicConfiguration> topicConfigurations,
    @JacksonXmlElementWrapper(localName = "CloudFunctionConfiguration", useWrapping = false)
    @JacksonXmlProperty(localName = "CloudFunctionConfiguration")
    List<CloudFunctionConfiguration> cloudFunctionConfigurations
) {
    public record EventConfiguration(
        @JacksonXmlProperty(localName = "Event")
        String event,
        @JacksonXmlProperty(localName = "TopicARN")
        String topicArn,
        @JacksonXmlProperty(localName = "QueueARN")
        String queueArn,
        @JacksonXmlProperty(localName = "LambdaARN")
        String lambdaArn,
        @JacksonXmlElementWrapper(localName = "FilterRule", useWrapping = false)
        @JacksonXmlProperty(localName = "FilterRule")
        List<String> filterRules
    ) {}

    public record QueueConfiguration(
        @JacksonXmlProperty(localName = "Id")
        String id,
        @JacksonXmlProperty(localName = "Queue")
        String queue,
        @JacksonXmlElementWrapper(localName = "Event", useWrapping = false)
        @JacksonXmlProperty(localName = "Event")
        List<String> events,
        @JacksonXmlProperty(localName = "Filter")
        NotificationFilter filter
    ) {
        public List<String> extractedFilterRules() {
            return extractRules(filter);
        }
    }

    public record TopicConfiguration(
        @JacksonXmlProperty(localName = "Id")
        String id,
        @JacksonXmlProperty(localName = "Topic")
        String topic,
        @JacksonXmlElementWrapper(localName = "Event", useWrapping = false)
        @JacksonXmlProperty(localName = "Event")
        List<String> events,
        @JacksonXmlProperty(localName = "Filter")
        NotificationFilter filter
    ) {
        public List<String> extractedFilterRules() {
            return extractRules(filter);
        }
    }

    public record CloudFunctionConfiguration(
        @JacksonXmlProperty(localName = "Id")
        String id,
        @JacksonXmlProperty(localName = "CloudFunction")
        String cloudFunction,
        @JacksonXmlElementWrapper(localName = "Event", useWrapping = false)
        @JacksonXmlProperty(localName = "Event")
        List<String> events,
        @JacksonXmlProperty(localName = "Filter")
        NotificationFilter filter
    ) {
        public List<String> extractedFilterRules() {
            return extractRules(filter);
        }
    }

    public record NotificationFilter(
        @JacksonXmlProperty(localName = "S3Key")
        S3KeyFilter s3Key
    ) {}

    public record S3KeyFilter(
        @JacksonXmlElementWrapper(localName = "FilterRule", useWrapping = false)
        @JacksonXmlProperty(localName = "FilterRule")
        List<KeyFilterRule> filterRules
    ) {}

    public record KeyFilterRule(
        @JacksonXmlProperty(localName = "Name")
        String name,
        @JacksonXmlProperty(localName = "Value")
        String value
    ) {}

    private static List<String> extractRules(NotificationFilter filter) {
        if (filter == null || filter.s3Key() == null || filter.s3Key().filterRules() == null) {
            return List.of();
        }
        return filter.s3Key().filterRules().stream()
            .filter(r -> r != null && r.name() != null && r.value() != null)
            .map(r -> r.name().trim() + ":" + r.value())
            .toList();
    }
}
