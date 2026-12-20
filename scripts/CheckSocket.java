import java.net.URI;
import java.net.http.*;
import java.util.concurrent.*;

public final class CheckSocket implements WebSocket.Listener {
  private final BlockingQueue<String> messages = new LinkedBlockingQueue<>();
  private final StringBuilder frame = new StringBuilder();

  public CompletionStage<?> onText(WebSocket socket, CharSequence part, boolean last) {
    frame.append(part);
    if (last) {
      messages.add(frame.toString());
      frame.setLength(0);
    }
    socket.request(1);
    return null;
  }

  void expect(String prefix, String field) throws Exception {
    String response = messages.poll(10, TimeUnit.SECONDS);
    if (response == null || !response.startsWith(prefix) || !response.contains(field))
      throw new AssertionError("Expected " + prefix + " with " + field);
  }

  public static void main(String[] args) throws Exception {
    var listener = new CheckSocket();
    try (var http = HttpClient.newHttpClient()) {
      var socket =
          http.newWebSocketBuilder()
              .header("Authorization", "Bearer " + System.getenv("CHECK_TOKEN"))
              .subprotocols("v12.stomp")
              .buildAsync(URI.create(args[0]), listener)
              .get(10, TimeUnit.SECONDS);
      try {
        socket.sendText("CONNECT\naccept-version:1.2\nhost:localhost\n\n\0", true).join();
        listener.expect("CONNECTED", "version:1.2");
        socket
            .sendText("SUBSCRIBE\nid:/app/snapshot\ndestination:/app/snapshot\n\n\0", true)
            .join();
        listener.expect("MESSAGE", "observedAt");
        socket
            .sendText(
                "SUBSCRIBE\nid:/user/queue/snapshot\ndestination:/user/queue/snapshot\n\n\0", true)
            .join();
        socket
            .sendText("SUBSCRIBE\nid:/topic/overview\ndestination:/topic/overview\n\n\0", true)
            .join();
        listener.expect("MESSAGE", "ready");
        socket.sendText("UNSUBSCRIBE\nid:/topic/overview\n\n\0", true).join();
        socket.sendText("SEND\ndestination:/app/refresh\n\n\0", true).join();
        listener.expect("MESSAGE", "observedAt");
        socket.sendText("SEND\ndestination:/topic/overview\n\ninvalid\0", true).join();
        listener.expect("ERROR", "message:");
      } finally {
        socket.abort();
      }
    }
  }
}
