package com.ripple;

import com.ripple.api.*;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

class EmsClientTest {
    @Test void fileClient(@TempDir Path dir) throws Exception {
        try(var broker=new DefaultBroker(new FileStorage(dir.resolve("ems.db")),"file",8,false,0)) {
            check(broker);
        }
    }

    @Test void bothApiDirections(@TempDir Path dir) throws Exception {
        var store=new FileStorage(dir.resolve("bridge.db"));
        var broker=new DefaultBroker(store,"node",4096,false,0);
        try(broker) {
            var client=new RippleClient(broker);
            var seen=new LinkedBlockingQueue<String>();
            var subscription=broker.subscribe("bridge","native",GroupType.CLUSTER,1,
                    java.time.Duration.ofSeconds(10),java.time.Duration.ZERO,0,d->seen.add(d.message().payload()));
            client.create().send(Msg.builder().topic("bridge").body("legacy").build());
            assertEquals("legacy",seen.poll(3,TimeUnit.SECONDS));
            subscription.close();
            var broadcast=client.create("updates","bridge",1,GroupType.BROADCASTING);
            broadcast.register(messages->{
                seen.add(messages.get(0).getBody());
                return ConsumerResult.success();
            });
            broadcast.start();
            new RippleTemplate(broker).sendOrderly("bridge","key","native");
            assertEquals("native",seen.poll(3,TimeUnit.SECONDS));
            assertTrue(new StreamAdminImpl(broker,true).isBroadcast("updates"));
        }
        assertThrows(IllegalStateException.class,()->broker.send(new Message("bridge","closed")));
        try(var readOnly=new DefaultBroker(store,"limited",4096,false,0,RippleAdmin.Rule.READ)) {
            assertEquals(3,new StreamAdminImpl(readOnly,true).getEmsRule());
            assertThrows(IllegalStateException.class,()->readOnly.send(new Message("bridge","no")));
        }
    }

    static void check(DefaultBroker broker) throws Exception {
        var client=new RippleClient(broker);
        var strict=new RippleClient(broker,false,3);
        var missing=strict.create("missing","ems",1,GroupType.CLUSTER);
        missing.register(list->ConsumerResult.success());
        assertThrows(IllegalStateException.class,missing::start);
        StreamAdmin admin=new StreamAdminImpl(broker,true);
        assertTrue(admin.createTopic("control"));
        assertFalse(admin.createTopic("control"));
        assertTrue(admin.createGroup("ops","control",GroupType.CLUSTER));
        assertTrue(admin.reviewSubRelation("control","ops"));
        assertTrue(admin.setTopicRule("control",3));
        assertEquals(3,admin.getTopicRule("control"));
        assertFalse(admin.setTopicRule("control",9));
        assertTrue(admin.deleteGroup("ops"));
        assertTrue(admin.deleteTopic("control"));
        var consumer=client.create("orders","ems",2,GroupType.CLUSTER);
        assertThrows(IllegalStateException.class,consumer::start);
        var received=new LinkedBlockingQueue<Msg>();
        consumer.register(list->{
            var msg=list.get(0);
            received.add(msg);
            return msg.getConsumerTimes()==1?ConsumerResult.fail():ConsumerResult.success();
        });
        consumer.start();
        consumer.start();
        assertEquals(Set.of("orders"),broker.getSubGroups());
        SimpleProducer producer=client.create();
        var properties=new Properties();
        properties.setProperty("key","value");
        assertThrows(IllegalArgumentException.class,()->producer.send(Msg.builder().topic("ems").body("三个字").build()));
        var sent=producer.send(Msg.builder().topic("ems").body("订单").tags("tag").properties(properties).build());
        assertTrue(sent.isSuccess());
        for(int i=1;i<=2;i++) {
            var msg=received.poll(5,TimeUnit.SECONDS);
            assertNotNull(msg);
            assertEquals(sent.getMsgId(),msg.getMsgId());
            assertEquals(i,msg.getConsumerTimes());
            assertEquals("value",msg.getProperties().getProperty("key"));
            assertEquals("tag",msg.getTags());
            assertTrue(msg.getOffset()>0);
        }
        assertTrue(admin.monitorAll().stream().anyMatch(topic->topic.getTopicName().equals("ems")
                && !topic.getGroups().get(0).getClients().isEmpty()));
        consumer.stop();
        consumer.stop();
        assertEquals(0,broker.storage().pending("ems","orders",false));
        assertTrue(broker.getSubGroups().isEmpty());
        consumer.start();
        broker.stop();
        consumer.start();
        assertTrue(broker.getSubGroups().contains("orders"));
        consumer.stop();
        assertTrue(broker.getSubGroups().isEmpty());
    }
}
