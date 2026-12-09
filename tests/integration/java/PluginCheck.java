import java.io.File;
import java.nio.file.*;
import java.util.*;
import org.apache.kafka.server.log.remote.storage.RemoteStorageManager;
import org.apache.kafka.common.utils.ChildFirstClassLoader;
/** Validates plugin linkage against THIS image's Kafka SPI with an isolated loader. */
public final class PluginCheck {
    public static void main(String[] args) throws Exception {
        Path directory=Path.of(args[0]);
        StringJoiner classpath=new StringJoiner(File.pathSeparator);
        int jarCount=0;
        try(var files=Files.list(directory)) {
            for(Path jar : files.filter(p -> p.toString().endsWith(".jar")).sorted().toList()) {
                classpath.add(jar.toAbsolutePath().toString()); jarCount++;
            }
        }
        if(jarCount==0) throw new IllegalStateException("RemoteStorageManager JARs missing: "+directory);
        // Kafka's classloader isolation shares the SPI but loads plugin dependencies separately.
        try(var loader=new ChildFirstClassLoader(classpath.toString(),RemoteStorageManager.class.getClassLoader())) {
            Thread.currentThread().setContextClassLoader(loader);
            Class<?> klass=Class.forName("io.aiven.kafka.tieredstorage.RemoteStorageManager",true,loader);
            var instance=klass.getDeclaredConstructor().newInstance();
            if(!(instance instanceof RemoteStorageManager)) throw new IllegalStateException("Incompatible Kafka SPI");
            Class.forName("io.aiven.kafka.tieredstorage.storage.s3.S3Storage",true,loader);
            Class.forName("software.amazon.awssdk.services.sts.StsClient",true,loader);
            Class.forName("software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider",true,loader);
            // Configure only when requested; no object-store requests, mock local credentials for this audit.
            if(args.length>1 && args[1].equals("configure")) {
                Map<String,Object> config=new HashMap<>();
                config.put("broker.id",1); config.put("node.id",1);
                config.put("chunk.size",4194304);
                config.put("storage.backend.class","io.aiven.kafka.tieredstorage.storage.s3.S3Storage");
                config.put("storage.s3.bucket.name","validation"); config.put("storage.s3.region","us-east-1");
                config.put("storage.s3.endpoint.url","http://127.0.0.1:9");
                config.put("storage.s3.path.style.access.enabled",true);
                config.put("storage.aws.access.key.id","validation"); config.put("storage.aws.secret.access.key","validation");
                ((RemoteStorageManager)instance).configure(config);
                ((RemoteStorageManager)instance).close();
            }
            System.out.println("RemoteStorageManager loads against Kafka SPI; AWS S3/STS/default credential provider available");
        }
    }
}
