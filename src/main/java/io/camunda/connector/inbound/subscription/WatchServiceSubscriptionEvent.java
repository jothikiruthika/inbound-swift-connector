package io.camunda.connector.inbound.subscription;

import io.camunda.connector.api.inbound.CorrelationRequest;

import java.util.Map;
import java.util.Objects;

public class WatchServiceSubscriptionEvent extends CorrelationRequest {
    private final String directory;
    private final String fileName;
    private final String monitoredEvent;

    public WatchServiceSubscriptionEvent(String monitoredEvent, String directory, String fileName) {
        super(Map.of("monitoredEvent",monitoredEvent,"directory",directory, "fileName",fileName),directory+"-"+monitoredEvent);
        this.monitoredEvent = monitoredEvent;
        this.directory = directory;
        this.fileName = fileName;
    }


    public String getMonitoredEvent() {
        return monitoredEvent;
    }
    public String getDirectory() {
        return directory;
    }
    public String getFileName() {
        return fileName;
    }

    @Override
    public boolean equals(Object o) {
        System.out.println("checking...");
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        WatchServiceSubscriptionEvent that = (WatchServiceSubscriptionEvent) o;
        return Objects.equals(fileName, that.fileName);
    }

    @Override
    public String toString() {
        return "WatchServiceSubscriptionEvent{" +
                "monitoredEvent='" + monitoredEvent + '\'' +
                "directory='" + directory + '\'' +
                "fileName='" + fileName + '\'' +
                '}';
    }
}