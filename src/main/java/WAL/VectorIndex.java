package WAL;

import java.io.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class VectorIndex {

    // Mapping the key to the embedding float array
    private final ConcurrentHashMap<String, float[]> index = new ConcurrentHashMap<>();

    public void put(String key, float[] embedding) {
        if (embedding != null) {
            index.put(key, embedding);
        }
    }

    public void remove(String key) {
        index.remove(key);
    }

    // Returning the top K keys for the query embedding (sorted by cosine similarity)
    public List<SimilarityResult> findSimilar(float[] queryEmbedding, int topK) {
        List<SimilarityResult> results = new ArrayList<>();

        for (Map.Entry<String, float[]> entry : index.entrySet()) {
            float score = cosineSimilarity(queryEmbedding, entry.getValue());
            results.add(new SimilarityResult(entry.getKey(), score));
        }

        // Sorting the results in descending order by score
        results.sort((a, b) -> Float.compare(b.score, a.score));

        return results.subList(0, Math.min(topK, results.size()));
    }

    private float cosineSimilarity(float[] a, float[] b) {
        if (a.length != b.length) return 0f;

        double dot = 0, normA = 0, normB = 0;
        for (int i = 0; i < a.length; i++) {
            dot   += a[i] * b[i];
            normA += a[i] * a[i];
            normB += b[i] * b[i];
        }

        double denom = Math.sqrt(normA) * Math.sqrt(normB);
        return denom == 0 ? 0f : (float)(dot / denom);
    }

    // Serializing the entire index to a DataOutputStream (for the snapshot)
    public void serialize(DataOutputStream dos) throws IOException {
        dos.writeInt(index.size());
        for (Map.Entry<String, float[]> entry : index.entrySet()) {
            dos.writeUTF(entry.getKey());
            float[] vec = entry.getValue();
            dos.writeInt(vec.length);
            for (float f : vec) {
                dos.writeFloat(f);
            }
        }
    }

    // Deserializing the index from a DataInputStream (for snapshot recovery)
    public void deserialize(DataInputStream dis) throws IOException {
        int count = dis.readInt();
        for (int i = 0; i < count; i++) {
            String key = dis.readUTF();
            int len = dis.readInt();
            float[] vec = new float[len];
            for (int j = 0; j < len; j++) {
                vec[j] = dis.readFloat();
            }
            index.put(key, vec);
        }
    }

    public int size() { return index.size(); }

    public static class SimilarityResult {
        public final String key;
        public final float score;

        public SimilarityResult(String key, float score) {
            this.key = key;
            this.score = score;
        }

        @Override
        public String toString() {
            return key + " (score: " + String.format("%.4f", score) + ")";
        }
    }
}