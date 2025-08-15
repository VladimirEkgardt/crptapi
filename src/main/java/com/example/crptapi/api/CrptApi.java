package com.example.crptapi.api;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

@Slf4j
public class CrptApi {

    private final TimeUnit timeUnit;
    private final int requestLimit;
    private final long timeLimitationMillis;
    private final String apiUrl;
    private final HttpClient httpClient;
    private final ObjectMapper mapper;
    private final Lock lock;
    private final Queue<Long> requests;

    public CrptApi(TimeUnit timeUnit, int requestLimit, String apiUrl) {
        if (requestLimit <= 0) {
            throw new IllegalArgumentException("The request limit must be a positive number");
        }
        this.timeUnit = timeUnit;
        this.requestLimit = requestLimit;
        this.timeLimitationMillis = timeUnit.toMillis(1);
        this.apiUrl = apiUrl;

        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .version(HttpClient.Version.HTTP_1_1)
                .build();
        this.mapper = new ObjectMapper()
                .setSerializationInclusion(JsonInclude.Include.NON_NULL);
        this.lock = new ReentrantLock();

        this.requests = new ConcurrentLinkedDeque<>();
    }

    public void createDocument(Document document, String signature) {
        try {
            waitForRequestSlot();
            String requestBody = buildRequestBody(document, signature);

            HttpRequest httpRequest = buildHttpRequest(requestBody);

            HttpResponse<String> response = sendRequest(httpRequest);

            handleResponse(response);
        } catch (Exception e) {
            throw new ApiException("Error when creating the document", e);
        }

    }

    private void waitForRequestSlot() {
        lock.lock();
        try {
            long currentTime = System.currentTimeMillis();

            while (!requests.isEmpty() && currentTime - requests.peek() > timeLimitationMillis) {
                requests.poll();
            }

            if (requests.size() >= requestLimit) {
                long oldestRequest = requests.peek();
                long waitTime = oldestRequest + timeLimitationMillis - currentTime;

                if (waitTime > 0) {
                    TimeUnit.MILLISECONDS.sleep(waitTime);
                    waitForRequestSlot();
                    return;
                }
            }

            requests.add(System.currentTimeMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ApiException("The request was aborted", e);
        } finally {
            lock.unlock();
        }
    }

    private String buildRequestBody(Document document, String signature) {
        try {
            DocumentRequest request = new DocumentRequest(document, signature);
            return mapper.writeValueAsString(request);
        } catch (JsonProcessingException e) {
            throw new ApiException("Document serialization error", e);
        }
    }

    private HttpRequest buildHttpRequest(String requestBody) {
        return HttpRequest.newBuilder()
                .uri(URI.create(apiUrl + "lk/document/create"))
                .header("Content-type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(requestBody))
                .build();
    }

    private HttpResponse<String> sendRequest(HttpRequest request) throws IOException, InterruptedException {
        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());

        log.info("The request has been sent");
        return response;
    }

    private void handleResponse(HttpResponse<String> response) {
        int status = response.statusCode();
        if (status >= 400) {
            throw new ApiException("API request error. Status: " + status
                    + ", response bode: " + response.body());
        }
        log.info("The response was received successfully, status: {}", status);
    }

    public record Document(
            String participantInn,
            String docId,
            String docStatus
    ) {
    }

    private record DocumentRequest(Document document, String signature) {
    }

    private static class ApiException extends RuntimeException {
        public ApiException(String message, Throwable throwable) {
            super(message, throwable);
        }

        public ApiException(String message) {
            super(message);
        }
    }
}
