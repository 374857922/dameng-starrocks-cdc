package com.dm8.cdc.platform.service;

import java.time.*;
import java.time.temporal.ChronoUnit;
import java.util.*;

/** Five-field UTC cron, no seconds or Quartz extensions. Standard DOM/DOW OR semantics. */
final class JdbcBatchSchedule {
    private final BitSet minute, hour, day, month, weekday;
    private final boolean allDays, allWeekdays;

    private JdbcBatchSchedule(String expression) {
        if (expression == null || expression.length() > 128) throw new IllegalArgumentException("无效 Cron");
        String[] f = expression.trim().split("\\s+");
        if (f.length != 5) throw new IllegalArgumentException("Cron 需要五段：分 时 日 月 星期");
        minute = parse(f[0], 0, 59);
        hour = parse(f[1], 0, 23);
        day = parse(f[2], 1, 31);
        month = parse(f[3], 1, 12);
        weekday = parse(f[4], 0, 6);
        allDays = "*".equals(f[2]);
        allWeekdays = "*".equals(f[4]);
    }

    private static BitSet parse(String field, int min, int max) {
        BitSet b = new BitSet();
        for (String item : field.split(",", -1)) {
            if (!item.matches("(?:\\*|[0-9]{1,2}(?:-[0-9]{1,2})?)(?:/[0-9]{1,2})?"))
                throw new IllegalArgumentException("Cron 字段格式错误");
            String[] step = item.split("/");
            int n = step.length == 2 ? Integer.parseInt(step[1]) : 1;
            if (n < 1 || n > max - min + 1) throw new IllegalArgumentException("Cron 步长错误");
            int a = min, z = max;
            if (!"*".equals(step[0])) {
                String[] range = step[0].split("-");
                a = Integer.parseInt(range[0]);
                z = range.length == 2 ? Integer.parseInt(range[1]) : step.length == 2 ? max : a;
            }
            if (a < min || z > max || a > z) throw new IllegalArgumentException("Cron 范围错误");
            for (int i = a; i <= z; i += n) b.set(i);
        }
        return b;
    }

    static long next(String expression, long after) {
        return new JdbcBatchSchedule(expression).nextAfter(after);
    }

    private long nextAfter(long after) {
        ZonedDateTime t = Instant.ofEpochMilli(after)
                .atZone(ZoneOffset.UTC)
                .truncatedTo(ChronoUnit.MINUTES)
                .plusMinutes(1);
        ZonedDateTime limit = t.plusYears(5);
        while (t.isBefore(limit)) {
            if (!month.get(t.getMonthValue())) {
                t = t.plusMonths(1).withDayOfMonth(1).truncatedTo(ChronoUnit.DAYS);
                continue;
            }
            boolean d = day.get(t.getDayOfMonth()),
                    w = weekday.get(t.getDayOfWeek().getValue() % 7);
            boolean date = allDays ? w : allWeekdays ? d : d || w;
            if (!date) {
                t = t.plusDays(1).truncatedTo(ChronoUnit.DAYS);
                continue;
            }
            if (!hour.get(t.getHour())) {
                t = t.plusHours(1).truncatedTo(ChronoUnit.HOURS);
                continue;
            }
            int m = minute.nextSetBit(t.getMinute());
            if (m < 0) {
                t = t.plusHours(1).truncatedTo(ChronoUnit.HOURS);
                continue;
            }
            return t.withMinute(m).toInstant().toEpochMilli();
        }
        throw new IllegalArgumentException("未来五年无可执行的 Cron 时间");
    }
}
