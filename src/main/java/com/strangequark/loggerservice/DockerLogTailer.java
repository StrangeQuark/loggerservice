package com.strangequark.loggerservice;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Stream;

@Component
@ConditionalOnProperty(name = "logger.kubernetes.enabled", havingValue = "false", matchIfMissing = true)
public class DockerLogTailer {

    private static final Logger LOGGER = LoggerFactory.getLogger(DockerLogTailer.class);

    private final OpenSearchService openSearchService;
    private final ObjectMapper mapper = new ObjectMapper();
    private final Map<Path, Future<?>> activeTails = new ConcurrentHashMap<>();
    private ThreadPoolExecutor executor;
    private Thread watcherThread;

    private static final Path DOCKER_LOG_DIR = Paths.get("/var/lib/docker/containers");

    @Value("${logger.scan.interval.ms}")
    private int logScanInterval;

    @Value("${logger.tailer.thread-count}")
    private int tailerThreadCount;

    public DockerLogTailer(OpenSearchService openSearchService) {
        this.openSearchService = openSearchService;
    }

    @PostConstruct
    public void start() {
        start(DOCKER_LOG_DIR);
    }

    void start(Path dockerLogDir) {
        executor = new ThreadPoolExecutor(
                tailerThreadCount,
                tailerThreadCount,
                0,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(tailerThreadCount)
        );

        watcherThread = new Thread(() -> watchContainers(dockerLogDir), "docker-log-watcher");
        watcherThread.start();
    }

    @PreDestroy
    public void stop() {
        if (watcherThread != null)
            watcherThread.interrupt();

        activeTails.forEach((logFile, future) -> future.cancel(true));

        if (executor != null)
            executor.shutdownNow();
    }

    private void watchContainers(Path dockerLogDir) {
        LOGGER.info("Watching Docker containers directory: " + dockerLogDir);
        try {
            // Process existing logs on startup, including those from stopped containers.
            scanContainers(dockerLogDir, false);

            while (!Thread.currentThread().isInterrupted()) {
                Thread.sleep(logScanInterval);
                scanContainers(dockerLogDir, true);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            LOGGER.error("Error watching Docker containers: {}", e.getMessage());
        }
    }

    private void scanContainers(Path dockerLogDir, boolean runningOnly) throws IOException {
        try (Stream<Path> containerDirs = Files.list(dockerLogDir)) {
            containerDirs.filter(Files::isDirectory)
                    .forEach(containerDir -> startTailingIfNeeded(containerDir, runningOnly));
        }
    }

    private void startTailingIfNeeded(Path containerDir, boolean runningOnly) {
        Path logFile = containerDir.resolve(containerDir.getFileName().toString() + "-json.log");

        if (activeTails.containsKey(logFile) || !Files.isRegularFile(logFile)
                || !isLogCollectionEnabled(containerDir)
                || (runningOnly && !isContainerRunning(containerDir)))
            return;

        FutureTask<Void> tail = new FutureTask<>(() -> startTail(containerDir, logFile), null);
        if (activeTails.putIfAbsent(logFile, tail) != null)
            return;

        try {
            executor.execute(tail);
        } catch (RejectedExecutionException e) {
            activeTails.remove(logFile, tail);
            LOGGER.error("Unable to start log tail for {}. Active tails: {}, queued tasks: {}",
                    logFile, activeTails.size(), executor.getQueue().size());
        }
    }

    boolean isLogCollectionEnabled(Path containerDir) {
        try {
            Path configPath = containerDir.resolve("config.v2.json");
            if (!Files.exists(configPath))
                return false;

            JsonNode config = mapper.readTree(Files.readString(configPath));
            return config.path("Config")
                    .path("Labels")
                    .path("com.msinit.log")
                    .asBoolean(false);
        } catch (Exception e) {
            LOGGER.error("Error reading container config {}: {}", containerDir, e.getMessage());
            return false;
        }
    }

    private void startTail(Path containerDir, Path logFile) {
        try {
            // Process rotated log files before tailing the active log file
            try (Stream<Path> files = Files.list(containerDir)) {
                LOGGER.info("Processing existing logs: {}", logFile);
                files.filter(f -> f.getFileName().toString().startsWith(containerDir.getFileName().toString() + "-json.log"))
                        .filter(f -> !f.equals(logFile))
                        .sorted(Comparator.comparing(Path::toString))
                        .forEach(f -> processHistoricalLogs(containerDir, f));
            }

            LOGGER.info("Starting to tail {}. Active tails: {}, queued tasks: {}",
                    logFile, activeTails.size(), executor.getQueue().size());
            tailFile(containerDir, logFile);
        } catch (Exception e) {
            LOGGER.error("Failed to start tail for {}: {}", logFile, e.getMessage());
        } finally {
            activeTails.remove(logFile);
            LOGGER.info("Stopped tailing {}. Active tails: {}, queued tasks: {}",
                    logFile, activeTails.size(), executor.getQueue().size());
        }
    }

    void processHistoricalLogs(Path containerDir, Path file) {
        LOGGER.info("Processing historical logs from {}", file);
        try (BufferedReader reader = Files.newBufferedReader(file)) {
            String line;
            String containerId = containerDir.getFileName().toString();
            String serviceName = resolveServiceName(containerDir);

            while ((line = reader.readLine()) != null) {
                processLine(line, containerId, serviceName);
            }
        } catch (IOException e) {
            LOGGER.error("Error reading historical log file {}: {}", file, e.getMessage());
        }
    }


    private void tailFile(Path containerDir, Path logFile) {
        String containerId = containerDir.getFileName().toString();
        String serviceName = resolveServiceName(containerDir);

        RandomAccessFile raf = null;
        try {
            raf = new RandomAccessFile(logFile.toFile(), "r");
            Object fileKey = getFileKey(logFile);

            while (true) {
                String line = raf.readLine();
                if (line != null) {
                    processLine(line, containerId, serviceName);
                    continue;
                }

                if (!Files.exists(logFile) || !isContainerRunning(containerDir))
                    return;

                if (hasLogFileChanged(logFile, fileKey)) {
                    LOGGER.info("Log rotation detected: {}", logFile);
                    raf.close();
                    raf = new RandomAccessFile(logFile.toFile(), "r");
                    fileKey = getFileKey(logFile);
                    continue;
                }

                Thread.sleep(logScanInterval);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            LOGGER.info("Stopped tailing " + logFile + ": " + e.getMessage());
        } finally {
            try {
                if (raf != null)
                    raf.close();
            } catch (IOException e) {
                LOGGER.error("Error closing {}: {}", logFile, e.getMessage());
            }
        }
    }

    Object getFileKey(Path logFile) throws IOException {
        return Files.readAttributes(logFile, BasicFileAttributes.class).fileKey();
    }

    boolean hasLogFileChanged(Path logFile, Object fileKey) throws IOException {
        return !Objects.equals(fileKey, getFileKey(logFile));
    }

    boolean isContainerRunning(Path containerDir) {
        try {
            Path configPath = containerDir.resolve("config.v2.json");
            if (!Files.exists(configPath))
                return false;

            JsonNode config = mapper.readTree(Files.readString(configPath));
            return config.path("State").path("Running").asBoolean(false);
        } catch (Exception e) {
            LOGGER.error("Error reading container state {}: {}", containerDir, e.getMessage());
            return false;
        }
    }

    String getLogId(String containerId, String line) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest((containerId + ":" + line).getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    void processLine(String line, String containerId, String serviceName) {
        try {
            JsonNode node = mapper.readTree(line);
            LogEntry entry = new LogEntry();
            entry.setContainerId(containerId);
            entry.setServiceName(serviceName);
            entry.setStream(node.path("stream").asText("stdout"));
            entry.setMessage(node.path("log").asText().trim());
            entry.setTimestamp(Instant.parse(node.path("time").asText()));
            openSearchService.indexLog(entry, getLogId(containerId, line));
        } catch (Exception ex) {
            LOGGER.error(ex.getMessage());
        }
    }

    String resolveServiceName(Path containerDir) {
        try {
            Path configPath = containerDir.resolve("config.v2.json");

            if (Files.exists(configPath)) {
                JsonNode cfg = mapper.readTree(Files.readString(configPath));

                String serviceName = cfg.path("Config")
                        .path("Labels")
                        .path("com.msinit.service-name")
                        .asText();
                if (!serviceName.isEmpty())
                    return serviceName;

                return cfg.path("Name").asText("").replace("/", "");
            }
        } catch (Exception ex) {
            LOGGER.error(ex.getMessage());
        }

        return containerDir.getFileName().toString();
    }
}
