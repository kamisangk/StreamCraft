import java.util.List;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;

class ProbeCluster {
    public static void main(String[] args) throws Exception {
        // The probe starts Flink from the same shaded JAR it submits. Flink loads its bundled
        // Kafka connector parent-first, so keep that connector and its Kafka client together.
        var config = new Configuration();
        config.set(org.apache.flink.configuration.JobManagerOptions.BIND_HOST, "127.0.0.1");
        config.set(org.apache.flink.configuration.RestOptions.BIND_ADDRESS, "127.0.0.1");
        config.set(CoreOptions.ALWAYS_PARENT_FIRST_LOADER_PATTERNS_ADDITIONAL, List.of("org.apache.kafka."));
        try (var cluster = new MiniCluster(new MiniClusterConfiguration.Builder()
                .setConfiguration(config).setCommonBindAddress("127.0.0.1").withRandomPorts().build())) {
            cluster.start();
            System.out.println(cluster.getRestAddress().get().getPort());
            if (args.length == 1 && "--lab".equals(args[0])) {
                new java.util.concurrent.CountDownLatch(1).await();
            } else {
                System.in.read();
            }
        }
    }
}
