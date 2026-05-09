package WAL;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

public class OllamaClient {

    private static final String OLLAMA_URL = "http://localhost:11434/api/embeddings";
    private static final String MODEL = "nomic-embed-text";
    private final HttpClient httpClient;

    public OllamaClient() {
        this.httpClient = HttpClient.newHttpClient();
    }

    public float[] embed(String text) {
        try {
            // Escaping quotes in the text to avoid breaking JSON
            String safeText = text.replace("\"", "\\\"");
            String body = "{\"model\":\"" + MODEL + "\",\"prompt\":\"" + safeText + "\"}";

            HttpRequest request = HttpRequest.newBuilder().uri(URI.create(OLLAMA_URL)).header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body)).build();

            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());

            return parseEmbedding(response.body());

        } catch (Exception e) {
            System.err.println("Ollama embedding failed: " + e.getMessage());
            return null;
        }
    }

    private float[] parseEmbedding(String json) {
        // Finding the embedding array in the JSON response
    	// The response will basically be like a array of floats
        int start = json.indexOf("[");
        int end = json.lastIndexOf("]");
        if (start == -1 || end == -1) {
            System.err.println("Failed to parse embedding response: " + json);
            return null;
        }

        String arrayStr = json.substring(start + 1, end);
        String[] tokens = arrayStr.split(",");
        float[] embedding = new float[tokens.length];
        for (int i = 0; i < tokens.length; i++) {
            embedding[i] = Float.parseFloat(tokens[i].trim());
        }
        return embedding;
    }
}