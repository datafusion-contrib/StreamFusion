package tech.streamfusion.planner;

import java.util.Arrays;
import java.util.Formatter;
import java.util.IllegalFormatException;
import java.util.Locale;
import java.util.regex.Pattern;

/** Literal formats whose conversions depend only on verified primitive formatting. */
final class IntegerPrintfFormat {
  private static final Pattern CONVERSION =
      Pattern.compile("%(?:([0-9]+)\\$)?([-0+ <#(,]*)([0-9]+)?(?:\\.([0-9]+))?([sSdxXobBhH%]|[tT][sQ])");

  private static final Pattern TEXT_PREFIX =
      Pattern.compile("%(?:1\\$)?(-?)([1-9][0-9]{0,2})?\\.([0-9]{1,3})s");

  private static final Pattern CHARACTER =
      Pattern.compile("%(?:1\\$)?(-?)([1-9][0-9]{0,2})?c");

  static final class TextPrefix {
    final int width;
    final int precision;
    final boolean leftAligned;

    TextPrefix(int width, int precision, boolean leftAligned) {
      this.width = width;
      this.precision = precision;
      this.leftAligned = leftAligned;
    }
  }

  private IntegerPrintfFormat() {}

  static TextPrefix textPrefix(String pattern) {
    var matcher = TEXT_PREFIX.matcher(pattern);
    if (!matcher.matches()) return null;
    boolean left = !matcher.group(1).isEmpty();
    int width = matcher.group(2) == null ? 0 : Integer.parseInt(matcher.group(2));
    int precision = Integer.parseInt(matcher.group(3));
    if (width > 256 || precision > 256 || left && width == 0) return null;
    return new TextPrefix(width, precision, left);
  }

  static Integer characterLayout(String pattern) {
    var matcher = CHARACTER.matcher(pattern);
    if (!matcher.matches()) return null;
    boolean left = !matcher.group(1).isEmpty();
    int width = matcher.group(2) == null ? 0 : Integer.parseInt(matcher.group(2));
    return width > 256 || left && width == 0 ? null : width | (left ? 1 << 18 : 0);
  }

  static boolean supports(String format, int arguments) {
    return supports(format, arguments, null, null, null, null, false);
  }

  static boolean supports(String format, boolean[] booleanArguments) {
    return supports(format, booleanArguments.length, booleanArguments, null, null, null, false);
  }

  static boolean supports(String format, boolean[] booleanArguments, boolean[] stringArguments) {
    return supports(format, booleanArguments, stringArguments, null, null, false);
  }

  static boolean supports(String format, boolean[] booleanArguments, boolean[] stringArguments,
      boolean[] longArguments, boolean[] decimalArguments, boolean allowUnicode) {
    return supports(format, booleanArguments.length, booleanArguments, stringArguments, longArguments,
        decimalArguments, allowUnicode);
  }

  private static boolean supports(String format, int arguments, boolean[] booleanArguments,
      boolean[] stringArguments, boolean[] longArguments, boolean[] decimalArguments, boolean allowUnicode) {
    if (format.length() > 512
        || (allowUnicode ? JsonStringIdentity.containsUnpairedSurrogate(format)
            : format.chars().anyMatch(c -> c > 127))) return false;
    int nextArgument = 0;
    int previousArgument = -1;
    var matcher = CONVERSION.matcher(format);
    for (int offset = 0; offset < format.length(); ) {
      int percent = format.indexOf('%', offset);
      if (percent < 0) break;
      if (percent + 1 < format.length() && format.charAt(percent + 1) == '%') {
        offset = percent + 2;
        continue;
      }
      if (percent + 1 < format.length() && format.charAt(percent + 1) == 'n') {
        if (!System.lineSeparator().equals("\n")) return false;
        offset = percent + 2;
        continue;
      }
      if (!matcher.region(percent, format.length()).lookingAt()
          || matcher.group(1) != null && matcher.group(2).contains("<")) return false;
      try {
        String conversion = matcher.group(5);
        if (matcher.group(3) != null && Integer.parseInt(matcher.group(3)) > 256
            || matcher.group(4) != null && Integer.parseInt(matcher.group(4)) > 256) return false;
        if (conversion.equals("%")) {
          if (matcher.group(1) != null && Integer.parseInt(matcher.group(1)) < 1) return false;
          offset = matcher.end();
          continue;
        }
        int argument;
        if (matcher.group(1) != null) {
          int index = Integer.parseInt(matcher.group(1));
          // JDK 11 accepts index zero, unlike later JDKs and the Arrow formatter.
          if (index < 1 || index > arguments) return false;
          argument = index - 1;
        } else if (matcher.group(2).contains("<")) {
          argument = previousArgument;
        } else {
          argument = nextArgument++;
        }
        if (argument < 0 || argument >= arguments) return false;
        previousArgument = argument;
        if (stringArguments != null && stringArguments[argument]
            && (conversion.equals("h") || conversion.equals("H"))) return false;
      } catch (NumberFormatException ignored) {
        return false;
      }
      offset = matcher.end();
    }
    // Validate the running JDK's flags/indexing during planning, never per input row.
    Object[] zeros = new Object[arguments];
    Arrays.fill(zeros, 0);
    if (longArguments != null) {
      for (int i = 0; i < arguments; i++) {
        if (longArguments[i]) zeros[i] = 0L;
      }
    }
    if (booleanArguments != null) {
      for (int i = 0; i < arguments; i++) {
        if (booleanArguments[i]) zeros[i] = Boolean.FALSE;
      }
    }
    if (stringArguments != null) {
      for (int i = 0; i < arguments; i++) {
        if (stringArguments[i]) zeros[i] = "";
      }
    }
    if (decimalArguments != null) {
      for (int i = 0; i < arguments; i++) {
        if (decimalArguments[i]) zeros[i] = org.apache.flink.table.data.DecimalData.zero(1, 0);
      }
    }
    try (var formatter = new Formatter(Locale.US)) {
      formatter.format(format, zeros);
      return true;
    } catch (IllegalFormatException ignored) {
      return false;
    }
  }
}
