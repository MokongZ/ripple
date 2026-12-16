package demo;

import com.ripple.*;

import org.springframework.boot.*;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;

import java.time.*;
import java.util.concurrent.*;

@SpringBootApplication
public class Example {
    final BlockingQueue<Order> received = new LinkedBlockingQueue<>();

    public static void main(String[] args) throws Exception {
        try (ConfigurableApplicationContext app = SpringApplication.run(Example.class, args)) {
            StorageEngine store = app.getBean(StorageEngine.class);
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (store.pending("orders", "demo", false) > 0 && System.nanoTime() < end) {
                Thread.sleep(50);
            }
            if (store.pending("orders", "demo", true) + store.pending("orders", "demo", false)
                > 0) {
                throw new IllegalStateException("Delivery incomplete");
            }
        }
    }

    @RippleListener(topic = "orders", group = "demo", concurrency = 2)
    public void process(Order event) {
        received.add(event);
        System.out.println("Received " + event);
    }

    @Bean
    ApplicationRunner publish(
            ApplicationEventPublisher publisher, RippleJson json, RippleTemplate template) {
        return args -> {
            Message first = json.message("orders", new Order(42, "created")).ordered("42");
            publisher.publishEvent(new RippleEventBridge.Outbox(first));
            template.send(
                    json.message("orders", new Order(42, "paid"))
                            .ordered("42")
                            .at(Instant.now().plusMillis(350)));
        };
    }

    public record Order(int id, String state) {
    }
}
