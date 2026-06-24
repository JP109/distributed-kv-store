package com.kvstore.raft;

public class LogEntry {
    private final int term;
    private final String command;
    private final String key;
    private final String value;

    public enum CommandType {
        PUT, DELETE
    }

    public LogEntry(int term, String command, String key, String value) {
        this.term = term;
        this.command = command;
        this.key = key;
        this.value = value;
    }

    public int getTerm() {
        return term;
    }

    public String getCommand() {
        return command;
    }

    public String getKey() {
        return key;
    }

    public String getValue() {
        return value;
    }

    @Override
    public String toString() {
        return String.format("LogEntry{term=%d, cmd=%s, key=%s, val=%s}", term, command, key, value);
    }
}
