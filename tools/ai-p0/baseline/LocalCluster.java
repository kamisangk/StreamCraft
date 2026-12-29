import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;

class LocalCluster {
    public static void main(String[] args) throws Exception {
        try (var cluster = new MiniCluster(new MiniClusterConfiguration.Builder()
                .setCommonBindAddress("127.0.0.1").withRandomPorts().build())) {
            cluster.start();
            System.out.println(cluster.getRestAddress().get().getPort());
            System.in.read();
        }
    }
}
