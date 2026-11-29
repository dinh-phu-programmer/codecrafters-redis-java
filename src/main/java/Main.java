import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;

public class Main {
    public static void main(String[] args) {
        // You can use print statements as follows for debugging, they'll be visible when running tests.
        System.out.println("Logs from your program will appear here!");

//      Uncomment the code below to pass the first stage
        final int port = 6379;
        ServerSocket serverSocket = null;
        Socket clientSocket = null;
        try {
            serverSocket = new ServerSocket(port);
            // Since the tester restarts your program quite often, setting SO_REUSEADDR
            // ensures that we don't run into 'Address already in use' errors
            serverSocket.setReuseAddress(true);
            // Wait for connection from client.
            ExecutorService executor = Executors.newFixedThreadPool(10);
            while (true) {
                clientSocket = serverSocket.accept();
                final InputStream clientInputStr = clientSocket.getInputStream();
                final OutputStream clientOutputStr = clientSocket.getOutputStream();
                executor.submit(() -> {
                    byte[] buffer = new byte[1024];
                    int bytesRead;
                    try {
                        String responseMessages = null;
                        while ((bytesRead = clientInputStr.read(buffer)) != -1) {
                            responseMessages = new String(buffer, 0, bytesRead);
                            switch (responseMessages) {
                                case String s when s.trim().toLowerCase().startsWith("echo") -> {
                                    String[] params = s.split(" ");
                                    if (params == null || params.length < 1) {
                                        clientOutputStr.write("invalid echo command".getBytes());
                                    } else {
                                        StringBuilder responseStringParams = new StringBuilder();
                                        for (int i = 1; i < params.length;i++){
                                            responseStringParams.append(params[i]);
                                            responseStringParams.append(" ");
                                        }
                                        clientOutputStr.write(responseStringParams.toString().getBytes());
                                    }
                                }
                                case String ping when ping.trim().equalsIgnoreCase("ping") -> clientOutputStr.write("+PONG\r\n".getBytes());
                                default -> clientOutputStr.write("+ERR unknown command\r\n".getBytes());
                            }
                        }
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });
            }

        } catch (IOException e) {
            System.out.println("IOException: " + e.getMessage());
        } finally {
            try {
                if (clientSocket != null) {
                    clientSocket.close();
                }
            } catch (IOException e) {
                System.out.println("IOException: " + e.getMessage());
            }
        }
    }
}
