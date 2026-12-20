package io.github.thuantran161.taskflow.server;

import java.time.Instant;
import java.util.Set;
import java.util.concurrent.*;
import org.springframework.context.annotation.Configuration;
import org.springframework.messaging.*;
import org.springframework.messaging.simp.config.*;
import org.springframework.messaging.simp.stomp.*;
import org.springframework.messaging.support.*;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.web.socket.*;
import org.springframework.web.socket.config.annotation.*;
import org.springframework.web.socket.handler.WebSocketHandlerDecorator;

/** The HTTP upgrade requires ops.read. Clients cannot publish into broker destinations. */
@Configuration(proxyBeanMethods = false)
@EnableWebSocketMessageBroker
class OpsSocket implements WebSocketMessageBrokerConfigurer, AutoCloseable {
  private final ScheduledThreadPoolExecutor expiry =
      new ScheduledThreadPoolExecutor(1, Thread.ofPlatform().daemon().factory());
  private final ConcurrentMap<String, ScheduledFuture<?>> sessions = new ConcurrentHashMap<>();
  private final Semaphore slots = new Semaphore(64);

  public void registerStompEndpoints(StompEndpointRegistry endpoints) {
    endpoints.addEndpoint("/ws/ops");
  }

  public void configureMessageBroker(MessageBrokerRegistry registry) {
    registry.enableSimpleBroker("/topic", "/queue");
    registry.setApplicationDestinationPrefixes("/app");
  }

  public void configureWebSocketTransport(WebSocketTransportRegistration registration) {
    expiry.setRemoveOnCancelPolicy(true);
    registration
        .setMessageSizeLimit(4096)
        .setSendBufferSizeLimit(131072)
        .setSendTimeLimit(5000)
        .setTimeToFirstMessage(5000);
    registration.addDecoratorFactory(
        delegate ->
            new WebSocketHandlerDecorator(delegate) {
              @Override
              public void afterConnectionEstablished(WebSocketSession session) throws Exception {
                if (!slots.tryAcquire()) {
                  session.close(CloseStatus.SERVICE_OVERLOAD);
                  return;
                }
                long duration = 300000;
                if (session.getPrincipal() instanceof JwtAuthenticationToken token) {
                  duration =
                      Math.min(
                          duration,
                          token.getToken().getExpiresAt().toEpochMilli()
                              - System.currentTimeMillis());
                }
                sessions.put(
                    session.getId(),
                    expiry.schedule(
                        () -> {
                          try {
                            session.close();
                          } catch (java.io.IOException ignored) {
                            /* already closed */
                          }
                        },
                        Math.max(0, duration),
                        TimeUnit.MILLISECONDS));
                super.afterConnectionEstablished(session);
              }

              @Override
              public void afterConnectionClosed(WebSocketSession session, CloseStatus status)
                  throws Exception {
                var timer = sessions.remove(session.getId());
                if (timer != null) {
                  timer.cancel(false);
                  slots.release();
                }
                super.afterConnectionClosed(session, status);
              }
            });
  }

  public void configureClientOutboundChannel(ChannelRegistration registration) {
    registration.taskExecutor().corePoolSize(2).maxPoolSize(4).queueCapacity(128);
  }

  public void configureClientInboundChannel(ChannelRegistration registration) {
    registration.taskExecutor().corePoolSize(2).maxPoolSize(4).queueCapacity(128);
    registration.interceptors(
        new ChannelInterceptor() {
          @Override
          public Message<?> preSend(Message<?> message, MessageChannel channel) {
            var headers = MessageHeaderAccessor.getAccessor(message, StompHeaderAccessor.class);
            if (headers == null) return message;
            var cmd = headers.getCommand();
            if (cmd == null || cmd == StompCommand.DISCONNECT || cmd == StompCommand.UNSUBSCRIBE)
              return message;
            if (headers.getUser() instanceof JwtAuthenticationToken token
                && !Instant.now().isBefore(token.getToken().getExpiresAt()))
              throw new MessageDeliveryException("Expired");
            if (cmd == StompCommand.CONNECT || cmd == StompCommand.STOMP) return message;
            if (cmd == StompCommand.SEND
                && "/app/refresh".equals(headers.getDestination())
                && message.getPayload() instanceof byte[] data
                && data.length == 0) return message;
            if (cmd == StompCommand.SUBSCRIBE
                && Set.of(
                        "/topic/overview",
                        "/topic/workers",
                        "/app/snapshot",
                        "/user/queue/snapshot")
                    .contains(headers.getDestination())
                && headers.getDestination().equals(headers.getSubscriptionId())) return message;
            throw new MessageDeliveryException(
                "Use a supported read-only subscription with id equal to destination");
          }
        });
  }

  public boolean active() {
    return !sessions.isEmpty();
  }

  public void close() {
    expiry.shutdownNow();
  }
}
