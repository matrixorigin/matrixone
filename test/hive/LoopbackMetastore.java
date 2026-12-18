// Local integration launcher for Hive 2.3.10, whose CLI binds all interfaces.
// Uses the genuine Hive handler and binary Thrift processor on loopback only.
import java.net.InetSocketAddress;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.HiveMetaStore;
import org.apache.hadoop.hive.metastore.api.ThriftHiveMetastore;
import org.apache.thrift.server.TThreadPoolServer;
import org.apache.thrift.transport.TServerSocket;

public final class LoopbackMetastore {
  public static void main(String[] args) throws Exception {
    HiveConf conf = new HiveConf();
    ThriftHiveMetastore.Iface handler =
        HiveMetaStore.newRetryingHMSHandler("integration", conf, true);
    TServerSocket socket = new TServerSocket(new InetSocketAddress("127.0.0.1", 19083));
    TThreadPoolServer server = new TThreadPoolServer(new TThreadPoolServer.Args(socket)
        .processor(new ThriftHiveMetastore.Processor<>(handler)).minWorkerThreads(2).maxWorkerThreads(8));
    Runtime.getRuntime().addShutdownHook(new Thread(server::stop));
    server.serve();
  }
}
