package com.hilabs.lakehouse.control.web;

import com.hilabs.lakehouse.control.model.KafkaLag;
import com.hilabs.lakehouse.control.model.KafkaMessage;
import com.hilabs.lakehouse.control.model.KafkaTopicInfo;
import com.hilabs.lakehouse.control.service.KafkaService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

@RestController
@RequestMapping("/api/v1/kafka")
@RequiredArgsConstructor
public class KafkaController {

    private final KafkaService kafka;

    @GetMapping("/topics")
    public Flux<KafkaTopicInfo> topics() {
        return Mono.fromCallable(kafka::listTopics)
                .subscribeOn(Schedulers.boundedElastic())
                .flatMapMany(Flux::fromIterable);
    }

    @GetMapping("/topics/{topic}")
    public Mono<KafkaTopicInfo> describe(@PathVariable String topic) {
        return Mono.fromCallable(() -> kafka.describeTopic(topic))
                .subscribeOn(Schedulers.boundedElastic());
    }

    @GetMapping("/topics/{topic}/peek")
    public Flux<KafkaMessage> peek(@PathVariable String topic,
                                   @RequestParam(defaultValue = "20") int limit) {
        return Mono.fromCallable(() -> kafka.peek(topic, limit))
                .subscribeOn(Schedulers.boundedElastic())
                .flatMapMany(Flux::fromIterable);
    }

    @GetMapping("/topics/{topic}/lag")
    public Mono<KafkaLag> lag(@PathVariable String topic) {
        return Mono.fromCallable(() -> kafka.lag(topic))
                .subscribeOn(Schedulers.boundedElastic());
    }
}
