package io.github.xinfra.lab.adb.fe.catalog;

import java.time.DayOfWeek;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.temporal.TemporalAdjusters;
import java.util.Map;

public class DynamicPartitionProperty {

    private static final DateTimeFormatter DAY_FMT = DateTimeFormatter.ofPattern("yyyyMMdd");
    private static final DateTimeFormatter MONTH_FMT = DateTimeFormatter.ofPattern("yyyyMM");

    private final boolean enabled;
    private final String timeUnit;
    private final int start;
    private final int end;
    private final String prefix;

    public DynamicPartitionProperty(boolean enabled, String timeUnit, int start, int end, String prefix) {
        this.enabled = enabled;
        this.timeUnit = timeUnit.toUpperCase();
        this.start = start;
        this.end = end;
        this.prefix = prefix;
    }

    public static DynamicPartitionProperty fromProperties(Map<String, String> props) {
        String enableStr = props.get("dynamic_partition.enable");
        if (enableStr == null || !enableStr.equalsIgnoreCase("true")) {
            return null;
        }

        String timeUnit = props.getOrDefault("dynamic_partition.time_unit", "DAY");
        int start = Integer.parseInt(props.getOrDefault("dynamic_partition.start", "-3"));
        int end = Integer.parseInt(props.getOrDefault("dynamic_partition.end", "3"));
        String prefix = props.getOrDefault("dynamic_partition.prefix", "p");

        return new DynamicPartitionProperty(true, timeUnit, start, end, prefix);
    }

    public String getPartitionName(LocalDate date) {
        switch (timeUnit) {
            case "DAY":
                return prefix + date.format(DAY_FMT);
            case "WEEK":
                LocalDate weekStart = date.with(TemporalAdjusters.previousOrSame(DayOfWeek.MONDAY));
                return prefix + weekStart.format(DAY_FMT);
            case "MONTH":
                return prefix + date.format(MONTH_FMT);
            default:
                return prefix + date.format(DAY_FMT);
        }
    }

    public LocalDate getPartitionStartDate(LocalDate baseDate, int offset) {
        switch (timeUnit) {
            case "DAY":
                return baseDate.plusDays(offset);
            case "WEEK":
                return baseDate.with(TemporalAdjusters.previousOrSame(DayOfWeek.MONDAY)).plusWeeks(offset);
            case "MONTH":
                return baseDate.withDayOfMonth(1).plusMonths(offset);
            default:
                return baseDate.plusDays(offset);
        }
    }

    public boolean isEnabled() { return enabled; }
    public String getTimeUnit() { return timeUnit; }
    public int getStart() { return start; }
    public int getEnd() { return end; }
    public String getPrefix() { return prefix; }
}
