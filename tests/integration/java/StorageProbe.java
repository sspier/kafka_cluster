import java.net.URI;
import java.time.Duration;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.*;
/** Uses the same pinned AWS SDK/default credentials chain as the plugin. */
public final class StorageProbe {
    public static void main(String[] args) {
        if(args.length<5) throw new IllegalArgumentException("Usage: StorageProbe init|check|list bucket region prefix endpoint|-");
        var builder=S3Client.builder().region(Region.of(args[2])).overrideConfiguration(c ->
            c.apiCallTimeout(Duration.ofSeconds(45)).apiCallAttemptTimeout(Duration.ofSeconds(15)));
        if(!args[4].equals("-")) builder.endpointOverride(URI.create(args[4]))
            .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build());
        try(var client=builder.build()) {
            if(args[0].equals("init")) {
                try {
                    var create=CreateBucketRequest.builder().bucket(args[1]);
                    if(!args[2].equals("us-east-1")) create.createBucketConfiguration(c -> c.locationConstraint(args[2]));
                    client.createBucket(create.build());
                } catch(BucketAlreadyOwnedByYouException ignored) {
                    // Idempotence only for the documented already-owned error, never permission failures.
                }
                client.listObjectsV2(r -> r.bucket(args[1]).prefix(args[3]).maxKeys(1));
                System.out.println("Bucket ready: "+args[1]);
            } else if(args[0].equals("list") || args[0].equals("check")) {
                var response=client.listObjectsV2(r -> r.bucket(args[1]).prefix(args[3]).maxKeys(1000));
                for(var object : response.contents()) System.out.println(object.key()+" bytes="+object.size());
                if(args[0].equals("list") && response.contents().isEmpty()) throw new IllegalStateException("No objects under "+args[1]+"/"+args[3]);
                if(args[0].equals("check")) System.out.println("Bucket accessible with workload credentials: "+args[1]);
            } else throw new IllegalArgumentException("Unknown storage action");
        }
    }
}
