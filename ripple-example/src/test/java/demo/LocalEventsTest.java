package demo;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.*;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.*;

import java.util.concurrent.*;

class LocalEventsTest {
    @Test
    void syncAndAsync() throws Exception {
        try (AnnotationConfigApplicationContext ctx =
                     new AnnotationConfigApplicationContext(Config.class)) {
            ctx.publishEvent(new Local("test"));
            assertSame(Thread.currentThread(), Events.sync.getNow(null));
            assertNotSame(Thread.currentThread(), Events.async.get(2, TimeUnit.SECONDS));
        }
    }

    static final class Local {
        private final String data;

        Local(String data) {
            this.data = data;
        }

        String data() {
            return data;
        }
    }

    @Configuration
    @EnableAsync
    static class Config {
        @Bean
        Events events() {
            return new Events();
        }

        @Bean
        ExecutorService taskExecutor() {
            return Executors.newSingleThreadExecutor();
        }
    }

    static class Events {
        static final CompletableFuture<Thread> sync = new CompletableFuture<>();
        static final CompletableFuture<Thread> async = new CompletableFuture<>();

        @EventListener
        public void sync(Local event) {
            sync.complete(Thread.currentThread());
        }

        @Async
        @EventListener
        public void async(Local event) {
            async.complete(Thread.currentThread());
        }
    }
}
