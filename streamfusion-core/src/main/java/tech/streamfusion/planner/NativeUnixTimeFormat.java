package tech.streamfusion.planner;

import java.text.DecimalFormat;
import java.text.SimpleDateFormat;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.TimeZone;
import java.util.TreeSet;
import java.util.Locale;

/** Compiles numeric patterns and the running JDK's TimeZone offset history. */
final class NativeUnixTimeFormat {
  private static final long JDK_HISTORY_START = -2208988800000L; // 1900-01-01 UTC
  private static final long JDK_HISTORY_END = 2145916799000L; // 2037-12-31 23:59:59 UTC
  private static final long JDK_FINAL_STANDARD_YEAR = 2114380800000L; // 2037-01-01
  private static final int FIRST_CYCLE_YEAR = 2400;
  private static final long CYCLE_START = yearStart(FIRST_CYCLE_YEAR);
  private static final long CYCLE_END = yearStart(FIRST_CYCLE_YEAR + 400);
  private static final long CYCLE_LENGTH = CYCLE_END - CYCLE_START;
  private static final long DAY_MILLIS = 86_400_000L;
  private static final long TAIL_START = Long.MAX_VALUE - 3 * 366 * DAY_MILLIS;

  private NativeUnixTimeFormat() {}

  /** Formatter uses this worker's default legacy time zone. */
  public static String printfTimeZoneId() {
    var zone = TimeZone.getDefault();
    return zone.equals(TimeZone.getTimeZone(zone.getID())) ? zone.getID() : null;
  }

  public static String printfTimeZoneHistory(String zoneId) {
    var zone = TimeZone.getTimeZone(zoneId);
    var id = zone.toZoneId();
    String offsets = encodeCalendarOffsets(id.getId());
    if (offsets == null) return null;
    String name = id.getRules().isFixedOffset() ? zone.getDisplayName(false, TimeZone.SHORT, Locale.US) : "";
    return name + "|" + offsets;
  }

  static String encode(String pattern, String zoneId) {
    if (pattern == null || zoneId == null) {
      return null;
    }
    if (pattern.codePoints().anyMatch(c -> c >= 0xd800 && c <= 0xdfff)) return null;
    boolean quoted = false;
    for (int i = 0; i < pattern.length(); ) {
      char c = pattern.charAt(i++);
      if (c == '\'') {
        if (i < pattern.length() && pattern.charAt(i) == '\'') i++;
        else quoted = !quoted;
      } else if (!quoted && (c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z')) {
        int width = 1;
        while (i < pattern.length() && pattern.charAt(i) == c) {
          i++;
          width++;
        }
        if (!(c == 'y' && width == 4 || "MdHms".indexOf(c) >= 0 && width == 2)) return null;
      }
    }
    if (quoted) return null;
    var format = new SimpleDateFormat(pattern);
    Object numbersCandidate;
    if (!format.getCalendar().getCalendarType().equals("gregory")
        || !((numbersCandidate = format.getNumberFormat()) instanceof DecimalFormat)
        || ((DecimalFormat) numbersCandidate).getDecimalFormatSymbols().getZeroDigit() != '0')
      return null;

    String offsets = encodeCalendarOffsets(zoneId);
    return offsets == null ? null : offsets + "|" + pattern;
  }

  static String encodeOffsets(String zoneId) {
    if (zoneId == null) return null;
    // Use the same ZoneId -> TimeZone conversion and serialized zone ID as Flink code generation.
    var zone = TimeZone.getTimeZone(TimeZone.getTimeZone(ZoneId.of(zoneId)).getID());
    var rules = ZoneId.of(zoneId).getRules();
    if (!rules.getTransitionRules().isEmpty() || zone.useDaylightTime()) return null;
    if (!rules.isFixedOffset() && !zone.getClass().getName().equals("sun.util.calendar.ZoneInfo"))
      return null;
    var boundaries = new TreeSet<Long>();
    // java.util.TimeZone starts its historical table at 1900, uses the final raw offset
    // before that, and may append a final standard-time entry after finite history. ZoneRules alone
    // would use local mean time before 1900 and produce different Flink results.
    boundaries.add(JDK_HISTORY_START);
    boundaries.add(JDK_FINAL_STANDARD_YEAR - zone.getRawOffset());
    for (var transition : rules.getTransitions()) {
      long millis = transition.getInstant().toEpochMilli();
      if (millis > JDK_HISTORY_END) return null;
      if (millis >= JDK_HISTORY_START) boundaries.add(millis);
    }
    // ZoneInfo appends a raw-offset boundary after finite history. Its year varies
    // by JDK (2037 or 2100); locate it through the public API instead of assuming a year.
    long last = boundaries.last();
    int lastOffset = zone.getOffset(last);
    if (lastOffset != zone.getOffset(Long.MAX_VALUE)) {
      long end = Long.MAX_VALUE;
      while (end - last > 1) {
        long middle = last + (end - last) / 2;
        if (zone.getOffset(middle) == lastOffset) last = middle;
        else end = middle;
      }
      boundaries.add(end);
    }
    return encodeHistory(zone, boundaries, Long.MIN_VALUE);
  }

  static String encodeDateTimeFormatterOffsets(ZoneId zone) {
    var rules = zone.getRules();
    var explicit = rules.getTransitions();
    var recurring = rules.getTransitionRules();
    var boundaries = new TreeSet<Long>();
    for (var transition : explicit) boundaries.add(transition.getInstant().toEpochMilli());
    if (!recurring.isEmpty()) {
      if (boundaries.isEmpty() || boundaries.last() >= CYCLE_START) return null;
      long lastExplicit = boundaries.last();
      int lastYear = Instant.ofEpochMilli(lastExplicit).atOffset(ZoneOffset.UTC).getYear();
      // The recurring Gregorian rules repeat every 400 years. Include the neighboring
      // rule years because a local transition near midnight may cross a UTC year boundary.
      for (int year = lastYear - 1; year <= FIRST_CYCLE_YEAR + 400; year++) {
        for (var rule : recurring) {
          long at = rule.createTransition(year).getInstant().toEpochMilli();
          if (at > lastExplicit && at < CYCLE_END) boundaries.add(at);
        }
      }
      if (!rules.getOffset(Instant.ofEpochMilli(CYCLE_START))
          .equals(rules.getOffset(Instant.ofEpochMilli(CYCLE_END)))) return null;
    }
    // DATE_FORMAT uses java.time and sees historical offsets before the legacy 1900 boundary.
    int offset = rules.getOffset(Instant.ofEpochMilli(Long.MIN_VALUE)).getTotalSeconds() * 1000;
    var encoded = new StringBuilder().append(offset);
    for (long at : boundaries) {
      int next = rules.getOffset(Instant.ofEpochMilli(at)).getTotalSeconds() * 1000;
      if (next != offset) {
        encoded.append(',').append(at).append(':').append(next);
        offset = next;
      }
    }
    if (!recurring.isEmpty()) encoded.append('~').append(CYCLE_START).append(':').append(CYCLE_LENGTH);
    return encoded.toString();
  }

  static String encodeCalendarOffsets(String zoneId) {
    String finite = encodeOffsets(zoneId);
    if (finite != null || zoneId == null) return finite;

    var id = ZoneId.of(zoneId);
    var zone = TimeZone.getTimeZone(TimeZone.getTimeZone(id).getID());
    if (!zone.getClass().getName().equals("sun.util.calendar.ZoneInfo")) return null;
    var rules = id.getRules();
    var annualRules = rules.getTransitionRules();
    var explicit = rules.getTransitions();
    if (annualRules.isEmpty() || explicit.isEmpty() || !hasStableCalendarOffsets(zone)) return null;

    var boundaries = new TreeSet<Long>();
    boundaries.add(JDK_HISTORY_START);
    for (var transition : explicit) {
      long millis = transition.getInstant().toEpochMilli();
      if (millis >= JDK_HISTORY_START) boundaries.add(millis);
    }
    if (boundaries.last() >= CYCLE_START) return null;
    boundaries.addAll(scanTransitions(zone, JDK_HISTORY_START, CYCLE_END - 1));

    // Legacy TimeZone can use different transition instants from ZoneRules. Take the repeating
    // offsets from the same API as Flink, and verify that a second Gregorian cycle repeats them.
    var next = scanTransitions(zone, CYCLE_END, CYCLE_END + CYCLE_LENGTH - 1);
    if (zone.getOffset(CYCLE_START) != zone.getOffset(CYCLE_END)
        || !boundaries.tailSet(CYCLE_START, false).equals(next.stream()
            .map(at -> at - CYCLE_LENGTH)
            .collect(java.util.stream.Collectors.toCollection(TreeSet::new)))) return null;
    for (long at : next) {
      if (zone.getOffset(at) != zone.getOffset(at - CYCLE_LENGTH)) return null;
    }

    // The legacy JDK computes the final partial year with signed Java longs. Its offset can
    // differ near Long.MAX_VALUE even though ordinary future dates repeat the cycle.
    String history = encodeHistory(zone, boundaries, Long.MIN_VALUE);
    // A probe near signed-long overflow can leave SimpleTimeZone's cache outside its usual
    // calendar range. Use a fresh legacy zone for the extreme tail.
    var tailZone = (TimeZone) zone.clone();
    var tail = scanTransitions(tailZone, TAIL_START, Long.MAX_VALUE);
    return history + "~" + CYCLE_START + ":" + CYCLE_LENGTH
        + "~" + TAIL_START + ":" + encodeHistory(tailZone, tail, TAIL_START);
  }

  private static boolean hasStableCalendarOffsets(TimeZone zone) {
    var extremeFirst = (TimeZone) zone.clone();
    extremeFirst.getOffset(Long.MAX_VALUE);
    // Some legacy rules leave a stale DST cache after an extreme timestamp. A timestamp's
    // offset then depends on earlier rows, so it cannot use a stateless offset table.
    for (long at = CYCLE_START; at < CYCLE_START + 366 * DAY_MILLIS; at += DAY_MILLIS) {
      if (zone.getOffset(at) != extremeFirst.getOffset(at)) return false;
    }
    return true;
  }

  private static TreeSet<Long> scanTransitions(TimeZone zone, long start, long end) {
    var transitions = new TreeSet<Long>();
    int offset = zone.getOffset(start);
    long previous = start;
    while (previous < end) {
      long current = previous + Math.min(DAY_MILLIS, end - previous);
      int next = zone.getOffset(current);
      if (next != offset) {
        long low = previous;
        long high = current;
        while (high - low > 1) {
          long middle = low + (high - low) / 2;
          if (zone.getOffset(middle) == offset) low = middle;
          else high = middle;
        }
        transitions.add(high);
        offset = next;
      }
      previous = current;
    }
    return transitions;
  }

  private static long yearStart(int year) {
    return LocalDate.of(year, 1, 1).atStartOfDay().toInstant(ZoneOffset.UTC).toEpochMilli();
  }

  private static String encodeHistory(TimeZone zone, TreeSet<Long> boundaries, long start) {
    int offset = zone.getOffset(start);
    var encoded = new StringBuilder().append(offset);
    for (long millis : boundaries) {
      int nextOffset = zone.getOffset(millis);
      if (nextOffset != offset) {
        encoded.append(',').append(millis).append(':').append(nextOffset);
        offset = nextOffset;
      }
    }
    return encoded.toString();
  }
}
