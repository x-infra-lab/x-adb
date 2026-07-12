package io.github.xinfra.lab.adb.fe.coordinator;

public class ResourceGroup {

    private final String name;
    private final int concurrencyLimit;
    private final long memoryLimitBytes;
    private final int cpuWeight;

    public ResourceGroup(String name, int concurrencyLimit, long memoryLimitBytes, int cpuWeight) {
        this.name = name;
        this.concurrencyLimit = concurrencyLimit;
        this.memoryLimitBytes = memoryLimitBytes;
        this.cpuWeight = cpuWeight;
    }

    public static ResourceGroup defaultGroup() {
        int cpuCores = Runtime.getRuntime().availableProcessors();
        long maxMemory = Runtime.getRuntime().maxMemory();
        return new ResourceGroup("default",
                cpuCores * 2,
                (long) (maxMemory * 0.8),
                100);
    }

    public String getName() { return name; }
    public int getConcurrencyLimit() { return concurrencyLimit; }
    public long getMemoryLimitBytes() { return memoryLimitBytes; }
    public int getCpuWeight() { return cpuWeight; }
}
