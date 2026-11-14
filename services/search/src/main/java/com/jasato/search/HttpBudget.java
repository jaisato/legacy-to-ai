package com.jasato.search;

import java.io.*;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.*;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.client.*;

/** A full-response elapsed deadline shared by all HTTP calls in one projection application. */
final class HttpBudget implements ClientHttpRequestFactory {
  private static final ThreadLocal<Long> DEADLINE = new ThreadLocal<>();
  private static final HttpClient CLIENT =
      HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
  private final int seconds;

  HttpBudget(int seconds) {
    this.seconds = seconds;
  }

  static void run(Runnable work) {
    call(
        () -> {
          work.run();
          return null;
        });
  }

  static <T> T call(java.util.function.Supplier<T> work) {
    Long previous = DEADLINE.get();
    if (previous == null) DEADLINE.set(System.nanoTime() + Duration.ofSeconds(30).toNanos());
    try {
      return work.get();
    } finally {
      if (previous == null) DEADLINE.remove();
    }
  }

  static long deadline(long requested) {
    Long shared = DEADLINE.get();
    long end = shared == null ? requested : Math.min(requested, shared);
    // Spring's holder exposes the real remaining transaction timeout, including earlier
    // lock waits and reconciliation reads. Leave two seconds for SQL acknowledgement.
    for (Object resource :
        org.springframework.transaction.support.TransactionSynchronizationManager.getResourceMap()
            .values()) {
      if (resource instanceof org.springframework.jdbc.datasource.ConnectionHolder holder
          && holder.hasTimeout())
        end =
            Math.min(
                end,
                System.nanoTime()
                    + Duration.ofMillis(Math.max(0, holder.getTimeToLiveInMillis() - 2000))
                        .toNanos());
    }
    return end;
  }

  // Bound accumulated response memory even for a peer that never closes its stream.
  static HttpResponse.BodySubscriber<byte[]> body() {
    return new HttpResponse.BodySubscriber<>() {
      private final CompletableFuture<byte[]> result = new CompletableFuture<>();
      private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      private java.util.concurrent.Flow.Subscription subscription;

      public java.util.concurrent.CompletionStage<byte[]> getBody() {
        return result;
      }

      public void onSubscribe(java.util.concurrent.Flow.Subscription value) {
        subscription = value;
        value.request(1);
      }

      public void onNext(java.util.List<java.nio.ByteBuffer> buffers) {
        for (var buffer : buffers) {
          if ((long) bytes.size() + buffer.remaining() > 8 * 1024 * 1024) {
            subscription.cancel();
            result.completeExceptionally(new IOException("HTTP response exceeds 8MiB bound"));
            return;
          }
          byte[] part = new byte[buffer.remaining()];
          buffer.get(part);
          bytes.writeBytes(part);
        }
        subscription.request(1);
      }

      public void onError(Throwable failed) {
        result.completeExceptionally(failed);
      }

      public void onComplete() {
        result.complete(bytes.toByteArray());
      }
    };
  }

  public ClientHttpRequest createRequest(URI uri, HttpMethod method) throws IOException {
    if (DEADLINE.get() == null) {
      var original = new SimpleClientHttpRequestFactory();
      original.setConnectTimeout(Duration.ofSeconds(3));
      original.setReadTimeout(Duration.ofSeconds(seconds));
      return original.createRequest(uri, method);
    }
    return new ClientHttpRequest() {
      private final HttpHeaders headers = new HttpHeaders();
      private final java.util.Map<String, Object> attributes = new java.util.HashMap<>();

      public java.util.Map<String, Object> getAttributes() {
        return attributes;
      }

      private final ByteArrayOutputStream body = new ByteArrayOutputStream();

      public HttpMethod getMethod() {
        return method;
      }

      public URI getURI() {
        return uri;
      }

      public HttpHeaders getHeaders() {
        return headers;
      }

      public OutputStream getBody() {
        return body;
      }

      public ClientHttpResponse execute() throws IOException {
        long end = deadline(System.nanoTime() + Duration.ofSeconds(seconds).toNanos());
        long remaining = end - System.nanoTime();
        if (remaining <= 0)
          throw new java.net.SocketTimeoutException("Projection HTTP deadline exhausted");
        var request =
            HttpRequest.newBuilder(uri)
                .timeout(Duration.ofNanos(remaining))
                .method(method.name(), HttpRequest.BodyPublishers.ofByteArray(body.toByteArray()));
        headers.forEach(
            (name, values) -> {
              // JDK owns framing; Spring may supply a calculated Content-Length.
              if (!name.equalsIgnoreCase("Content-Length"))
                values.forEach(value -> request.header(name, value));
            });
        var future = CLIENT.sendAsync(request.build(), response -> body());
        try {
          var response = future.get(Math.max(1, end - System.nanoTime()), TimeUnit.NANOSECONDS);
          return new ClientHttpResponse() {
            public HttpStatusCode getStatusCode() {
              return HttpStatusCode.valueOf(response.statusCode());
            }

            public String getStatusText() {
              return Integer.toString(response.statusCode());
            }

            public HttpHeaders getHeaders() {
              var result = new HttpHeaders();
              response.headers().map().forEach(result::put);
              return result;
            }

            public InputStream getBody() {
              return new ByteArrayInputStream(response.body());
            }

            public void close() {}
          };
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw new IOException("HTTP interrupted", interrupted);
        } catch (TimeoutException timeout) {
          throw new java.net.SocketTimeoutException("Projection HTTP deadline exhausted");
        } catch (ExecutionException failed) {
          throw new IOException("HTTP dependency unavailable", failed.getCause());
        } finally {
          future.cancel(true);
        }
      }
    };
  }
}
