
if ! curl -s http://localhost:11434 > /dev/null 2>&1; then
    echo "Starting Ollama..."
    ollama serve &
    sleep 2
fi

mvn clean compile javafx:run