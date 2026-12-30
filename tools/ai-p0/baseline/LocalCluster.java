import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;

class LocalCluster {
    public static void main(String[] args) throws Exception {
        var config = new Configuration();
        config.set(JobManagerOptions.BIND_HOST, "127.0.0.1");
        config.set(RestOptions.BIND_ADDRESS, "127.0.0.1");
        try (var cluster = new MiniCluster(new MiniClusterConfiguration.Builder()
                .setConfiguration(config).setCommonBindAddress("127.0.0.1").withRandomPorts().build())) {
            cluster.start();
            System.out.println(cluster.getRestAddress().get().getPort());
            System.in.read();
        }
    }
}
