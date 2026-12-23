package demo;

import com.ripple.*;

import org.springframework.boot.*;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;

import java.time.*;
import java.util.Objects;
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

    public static final class Order {
        private int id;
        private String state;

        public Order() {
        }

        public Order(int id, String state) {
            this.id = id;
            this.state = state;
        }

        public int id() {
            return id;
        }

        public int getId() {
            return id;
        }

        public void setId(int id) {
            this.id = id;
        }

        public String state() {
            return state;
        }

        public String getState() {
            return state;
        }

        public void setState(String state) {
            this.state = state;
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }
            if (!(other instanceof Order)) {
                return false;
            }
            Order order = (Order) other;
            return id == order.id && Objects.equals(state, order.state);
        }

        @Override
        public int hashCode() {
            return Objects.hash(id, state);
        }

        @Override
        public String toString() {
            return "Order[id=" + id + ", state=" + state + "]";
        }
    }
}
