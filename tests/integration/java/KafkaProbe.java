import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/** Runs against the Kafka libraries shipped in the actual broker image. */
public final class KafkaProbe {
    static Properties properties;
    static <T> T await(org.apache.kafka.common.KafkaFuture<T> future) throws Exception {
        return future.get(60, TimeUnit.SECONDS);
    }
    static void require(boolean valid, String message) {
        if (!valid) throw new IllegalStateException(message);
    }
    static TopicDescription describe(Admin admin, String topic) throws Exception {
        return await(admin.describeTopics(List.of(topic)).allTopicNames()).get(topic);
    }
    static void topicHealth(Admin admin, String topic, int isr) throws Exception {
        TopicDescription d = describe(admin, topic);
        for (var p : d.partitions()) {
            require(p.replicas().size() == 3, topic + " replication factor must be 3");
            require(p.isr().size() >= isr, topic + "-" + p.partition() + " ISR=" + p.isr().size() + " expected >=" + isr);
            require(p.leader() != null && p.leader().id() >= 0, "No partition leader");
        }
        System.out.println("Healthy topic " + topic + " partitions=" + d.partitions().size() + " RF=3 ISR>=" + isr);
    }
    static String env(String key, String fallback) { return System.getenv().getOrDefault(key, fallback); }
    static void create(Admin admin, String topic, int partitions, boolean tiered) throws Exception {
        Map<String,String> configs = new HashMap<>();
        configs.put("min.insync.replicas", "2");
        configs.put("cleanup.policy", "delete");
        if (tiered) {
            configs.put("remote.storage.enable", "true");
            configs.put("segment.bytes", env("DEMO_SEGMENT_BYTES", "1048576"));
            configs.put("segment.ms", env("DEMO_SEGMENT_MS", "10000"));
            configs.put("local.retention.bytes", env("DEMO_LOCAL_RETENTION_BYTES", "1048576"));
            configs.put("local.retention.ms", env("DEMO_LOCAL_RETENTION_MS", "60000"));
            configs.put("retention.bytes", env("DEMO_RETENTION_BYTES", "1073741824"));
            configs.put("retention.ms", env("DEMO_RETENTION_MS", "86400000"));
            configs.put("file.delete.delay.ms", "1000");
        }
        try {
            await(admin.createTopics(List.of(new NewTopic(topic, partitions, (short)3).configs(configs))).all());
        } catch (java.util.concurrent.ExecutionException e) {
            if (!(e.getCause() instanceof TopicExistsException)) throw e;
            TopicDescription d = describe(admin, topic);
            require(d.partitions().size() == partitions, "Existing topic partition count differs");
            Config current = await(admin.describeConfigs(List.of(new org.apache.kafka.common.config.ConfigResource(
                org.apache.kafka.common.config.ConfigResource.Type.TOPIC, topic))).all()).values().iterator().next();
            for (var expected : configs.entrySet()) require(expected.getValue().equals(current.get(expected.getKey()).value()),
                "Existing topic config differs: " + expected.getKey());
        }
        topicHealth(admin, topic, 2);
    }
    static byte[] payload(String run, int index, int bytes) {
        byte[] value = new byte[bytes];
        // Deterministic pseudo-random bytes avoid relying on compressible test data.
        Random random = new Random(31L * run.hashCode() + index);
        random.nextBytes(value);
        return value;
    }
    static void produce(String topic, int count, int bytes, String run, int partitions, int base) throws Exception {
        Properties p = new Properties(); p.putAll(properties);
        p.put("key.serializer", ByteArraySerializer.class.getName());
        p.put("value.serializer", ByteArraySerializer.class.getName());
        p.put("acks", "all"); p.put("enable.idempotence", "true"); p.put("compression.type", "none");
        p.put("delivery.timeout.ms", "120000"); p.put("request.timeout.ms", "30000");
        try (KafkaProducer<byte[],byte[]> producer = new KafkaProducer<>(p)) {
            List<java.util.concurrent.Future<RecordMetadata>> pending = new ArrayList<>();
            for (int i=base; i<base+count; i++) {
                pending.add(producer.send(new ProducerRecord<>(topic, i % partitions,
                    Integer.toString(i).getBytes(StandardCharsets.UTF_8), payload(run,i,bytes))));
                if (pending.size() == 512) {
                    for (var f : pending) f.get(150, TimeUnit.SECONDS);
                    pending.clear();
                }
            }
            for (var f : pending) f.get(150, TimeUnit.SECONDS);
        }
        System.out.println("Produced " + count + " records bytes=" + bytes + " run=" + run + " base=" + base);
    }
    static void verify(String topic, int count, int bytes, String run, int partitions, int seconds) {
        Properties p = new Properties(); p.putAll(properties);
        p.put("key.deserializer", ByteArrayDeserializer.class.getName());
        p.put("value.deserializer", ByteArrayDeserializer.class.getName());
        p.put("enable.auto.commit", "false"); p.put("auto.offset.reset", "none");
        p.put("max.partition.fetch.bytes", "4194304"); p.put("request.timeout.ms", "60000");
        BitSet seen = new BitSet(count);
        try (KafkaConsumer<byte[],byte[]> consumer = new KafkaConsumer<>(p)) {
            List<TopicPartition> assigned = new ArrayList<>();
            for(int i=0; i<partitions; i++) assigned.add(new TopicPartition(topic,i));
            consumer.assign(assigned);
            for(var tp : assigned) consumer.seek(tp,0);
            long deadline=System.nanoTime()+Duration.ofSeconds(seconds).toNanos();
            while (seen.cardinality() < count && System.nanoTime() < deadline) {
                for (var r : consumer.poll(Duration.ofSeconds(2))) {
                    require(r.key()!=null, "Missing key at " + r.offset());
                    int index=Integer.parseInt(new String(r.key(),StandardCharsets.UTF_8));
                    require(index>=0 && index<count, "Unexpected record index="+index);
                    require(r.partition()==index%partitions, "Incorrect partition for record="+index);
                    require(r.offset()==index/partitions, "Unexpected offset for record="+index);
                    require(!seen.get(index), "Duplicate record="+index);
                    require(Arrays.equals(r.value(),payload(run,index,bytes)), "Payload mismatch record="+index);
                    seen.set(index);
                }
            }
            require(seen.cardinality()==count, "Read timed out: received="+seen.cardinality()+" expected="+count);
        }
        System.out.println("Verified " + count + " records byte-for-byte from offset 0; run=" + run);
    }
    static void eviction(Admin admin, String topic) throws Exception {
        Map<TopicPartition,OffsetSpec> local=new HashMap<>(), global=new HashMap<>();
        for(var p : describe(admin,topic).partitions()) {
            var tp = new TopicPartition(topic,p.partition());
            local.put(tp,OffsetSpec.earliestLocal()); global.put(tp,OffsetSpec.earliest());
        }
        var localOffsets=await(admin.listOffsets(local).all());
        var globalOffsets=await(admin.listOffsets(global).all());
        for(var tp : local.keySet()) {
            long firstLocal=localOffsets.get(tp).offset(), firstGlobal=globalOffsets.get(tp).offset();
            System.out.println(tp + " global-start="+firstGlobal+" local-start="+firstLocal);
            require(firstGlobal==0, "Offset zero expired globally; remote read cannot be proven");
            require(firstLocal>0, "Local retention has not removed offset zero on leader");
        }
    }
    public static void main(String[] args) throws Exception {
        require(args.length>=3,"Usage: KafkaProbe bootstrap client.properties|- action [args]");
        properties=new Properties();
        if (!args[1].equals("-")) try(InputStream in=Files.newInputStream(Path.of(args[1]))) {properties.load(in);}
        properties.put("bootstrap.servers",args[0]); properties.put("default.api.timeout.ms","60000");
        String action=args[2];
        if(action.equals("produce")) {produce(args[3],Integer.parseInt(args[4]),Integer.parseInt(args[5]),args[6],Integer.parseInt(args[7]),args.length>8?Integer.parseInt(args[8]):0);return;}
        if(action.equals("verify")) {verify(args[3],Integer.parseInt(args[4]),Integer.parseInt(args[5]),args[6],Integer.parseInt(args[7]),Integer.parseInt(args[8]));return;}
        try(Admin admin=Admin.create(properties)) {
            switch(action) {
                case "health" -> {
                    var cluster=admin.describeCluster(); var nodes=await(cluster.nodes());
                    require(nodes.size()==3,"Expected exactly 3 registered brokers, found "+nodes.size());
                    require(await(cluster.controller())!=null,"No KRaft controller");
                    System.out.println("Cluster="+await(cluster.clusterId())+" brokers="+nodes);
                }
                case "create" -> create(admin,args[3],Integer.parseInt(args[4]),Boolean.parseBoolean(args[5]));
                case "topic-health" -> topicHealth(admin,args[3],args.length>4?Integer.parseInt(args[4]):3);
                case "eviction" -> eviction(admin,args[3]);
                default -> throw new IllegalArgumentException("Unknown action="+action);
            }
        }
    }
}
