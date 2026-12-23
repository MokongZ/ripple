package demo;

import com.ripple.*;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.concurrent.*;

@SpringBootApplication
public class PostgresDemo {
    private final BlockingQueue<String> results = new LinkedBlockingQueue<>();

    public static void main(String[] args) throws Exception {
        try (ConfigurableApplicationContext context =
                SpringApplication.run(PostgresDemo.class, args)) {
            RippleTemplate template = context.getBean(RippleTemplate.class);
            BlockingQueue<String> results = context.getBean(PostgresDemo.class).results;
            template.send("smoke", "normal");
            template.sendOrderly("smoke", "key", "first");
            template.sendOrderly("smoke", "key", "second");
            template.sendDelayed("smoke", "delayed", Duration.ofMillis(500));
            ArrayList<String> bodies = new ArrayList<String>();
            for (int i = 0; i < 4; i++) {
                bodies.add(results.poll(3, TimeUnit.SECONDS));
            }
            if (!bodies.containsAll(Arrays.asList("normal", "first", "second", "delayed"))
                    || bodies.indexOf("first") >= bodies.indexOf("second")) {
                throw new IllegalStateException("Unexpected deliveries " + bodies);
            }
            for (int i = 0;
                    i < 100 && template.storage().pending("smoke", "sample", false) > 0;
                    i++) {
                Thread.sleep(20);
            }
            if (template.storage().pending("smoke", "sample", false) != 0) {
                throw new IllegalStateException("ACK incomplete");
            }
            System.out.println("PostgreSQL smoke passed " + bodies);
        }
    }

    @RippleListener(topic = "smoke", group = "sample", concurrency = 2)
    public void receive(String body) {
        results.add(body);
    }
}
