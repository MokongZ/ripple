package demo;

import java.util.concurrent.BlockingQueue;
import org.springframework.context.ConfigurableApplicationContext;

import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.SpringApplication;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

class ExampleTest {
    @Test void runWithoutDatabaseServer(@TempDir Path temp) throws Exception {
        assertThrows(ClassNotFoundException.class, () -> Class.forName("org.postgresql.Driver"));
        try (ConfigurableApplicationContext app=SpringApplication.run(Example.class,"--ripple.storage.path="+temp.resolve("demo.db"))) {
            assertTrue(app.getBeansOfType(javax.sql.DataSource.class).isEmpty());
            BlockingQueue<Example.Order> queue=app.getBean(Example.class).received;
            assertEquals(new Example.Order(42,"created"),queue.poll(5,TimeUnit.SECONDS));
            assertEquals(new Example.Order(42,"paid"),queue.poll(5,TimeUnit.SECONDS));
        }
    }
}
