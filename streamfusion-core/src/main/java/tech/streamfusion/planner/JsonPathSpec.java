package tech.streamfusion.planner;

import java.util.Locale;
import java.util.regex.Pattern;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.io.JsonStringEncoder;
import tech.streamfusion.compat.FlinkCompat;

/** Admission grammar shared with the native SQL/JSON path reader. */
final class JsonPathSpec {
  private static final Pattern MODE =
      Pattern.compile("^\\s*(strict|lax)\\s+(.+)$", Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
  private static final String ESCAPE = "\\\\(?:u[0-9a-fA-F]{4}|[^u])";
  private static final Pattern IDENTIFIER = Pattern.compile("[\\p{L}_][\\p{L}\\p{N}_]*");
  private static final Pattern FILTER = Pattern.compile(
      "\\[\\?\\(@\\.(" + IDENTIFIER.pattern() + ")(?: *(<=|>=|==|!=|<|>) *(-?[0-9]+) *)?\\)\\]"
          + "((?:\\." + IDENTIFIER.pattern() + ")*)\\z");
  private static final Pattern SLICE =
      Pattern.compile("\\[ *(-?[0-9]+)? *: *(-?[0-9]+)? *\\]");
  private static final Pattern WILDCARD_MEMBERS =
      Pattern.compile("(?:\\.\\*|\\[ *\\* *\\])((?:\\.[\\p{L}_][\\p{L}\\p{N}_]*)+)$");
  private static final String SINGLE_MEMBER = "'(?:[^'\\\\\\x00-\\x1f]|" + ESCAPE + ")*'";
  private static final String DOUBLE_MEMBER = "\"(?:[^\"\\\\\\x00-\\x1f]|" + ESCAPE + ")*\"";
  private static final Pattern MEMBER = Pattern.compile(SINGLE_MEMBER + "|" + DOUBLE_MEMBER);
  // Dot names end at a separator or function call; a leading * is a selector.
  // Jayway skips only spaces before an index, then String.trim() removes trailing ASCII controls.
  private static final Pattern STEP =
      Pattern.compile(
          "(?<wildcard>\\.\\*|\\[ *\\* *\\])"
              + "|(?<union>\\[ *(?:" + SINGLE_MEMBER + "(?: *, *" + SINGLE_MEMBER
              + ")+|" + DOUBLE_MEMBER + "(?: *, *" + DOUBLE_MEMBER + ")+) *\\])"
              + "|\\.(?<dot>[^.\\[(* ][^.\\[( ]*)"
              + "|\\[ *'(?<single>(?:[^'\\\\\\x00-\\x1f]|"
              + ESCAPE
              + ")*)' *\\]"
              + "|\\[ *\"(?<quoted>(?:[^\"\\\\\\x00-\\x1f]|"
              + ESCAPE
              + ")*)\" *\\]"
              + "|\\[ *(?<index>-?[0-9]+(?: *, *-?[0-9]+)*)[\\x00-\\x20]*\\]");

  private JsonPathSpec() {}

  static String unicodeVersion() {
    // Jackson terminates root true/false/null tokens with Character.isJavaIdentifierPart(char).
    switch (Runtime.version().feature()) {
      case 11:
        return "10.0";
      case 17:
        return "13.0";
      case 21:
        return "15.0";
      case 24:
      case 25:
        return "16.0";
      default:
        return null;
    }
  }

  static String normalize(String path) {
    return normalize(path, true);
  }

  static String normalizeDefinite(String path) {
    return normalize(path, false);
  }

  static String normalizeQuery(String path) {
    int end = path.length();
    while (end > 0 && path.charAt(end - 1) == ' ') end--;
    String trimmed = path.substring(0, end);
    var wildcard = WILDCARD_MEMBERS.matcher(trimmed);
    if (wildcard.find()) {
      String prefix = normalizeDefinite(trimmed.substring(0, wildcard.start()));
      if (prefix != null) return prefix + "[*]" + wildcard.group(1);
    }
    for (String function : new String[] {".length()", ".size()"}) {
      if (trimmed.endsWith(function)) {
        String prefix = normalizeDefinite(trimmed.substring(0, end - function.length()));
        return prefix == null ? null : prefix + ".length()";
      }
    }
    int descent = trimmed.lastIndexOf("..");
    if (descent >= 0) {
      String name = trimmed.substring(descent + 2);
      if (name.equals("*") || IDENTIFIER.matcher(name).matches()) {
        String prefix = normalizeDefinite(trimmed.substring(0, descent));
        if (prefix != null) return prefix + ".." + name;
      }
    }
    var filter = FILTER.matcher(trimmed);
    if (filter.find()) {
      String prefix = normalizeDefinite(trimmed.substring(0, filter.start()));
      if (prefix != null) {
        String comparison = "";
        if (filter.group(2) != null) {
          String operator = filter.group(2);
          String text = filter.group(3);
          try {
            String literal = Integer.toString(Integer.parseInt(text));
            if ((operator.equals("==") || operator.equals("!=")) && !text.equals(literal)) {
              return null;
            }
            comparison = operator + literal;
          } catch (NumberFormatException ignored) {
            return null;
          }
        }
        return prefix + "[?(@." + filter.group(1) + comparison + ")]" + filter.group(4);
      }
    }
    int start = path.lastIndexOf('[', end - 1);
    if (start >= 0) {
      var slice = SLICE.matcher(path).region(start, end);
      if (slice.matches() && (slice.group(1) != null || slice.group(2) != null)) {
        String prefix = normalizeDefinite(path.substring(0, start));
        if (prefix != null) {
          try {
            String lower = slice.group(1) == null ? "" : Integer.toString(Integer.parseInt(slice.group(1)));
            String upper = slice.group(2) == null ? "" : Integer.toString(Integer.parseInt(slice.group(2)));
            return prefix + "[" + lower + ":" + upper + "]";
          } catch (NumberFormatException ignored) {
            return null;
          }
        }
      }
    }
    return normalize(path, true, true);
  }

  private static String normalize(String path, boolean branching) {
    return normalize(path, branching, false);
  }

  private static String normalize(String path, boolean branching, boolean terminalBranchOnly) {
    if (unicodeVersion() == null || path.codePoints().anyMatch(c -> c >= 0xd800 && c <= 0xdfff)) {
      return null;
    }
    var mode = MODE.matcher(path);
    String prefix = "strict ";
    if (mode.matches()) {
      prefix = mode.group(1).toLowerCase(Locale.ROOT) + " ";
      path = mode.group(2);
    }
    if (!path.startsWith("$")) {
      return null;
    }
    // Jayway trims ASCII spaces; other trailing whitespace can be part of a dot member.
    int pathEnd = path.length();
    while (pathEnd > 1 && path.charAt(pathEnd - 1) == ' ') {
      pathEnd--;
    }
    path = path.substring(0, pathEnd);
    var step = STEP.matcher(path);
    StringBuilder normalized = new StringBuilder(prefix).append('$');
    int end = 1;
    while (end < path.length()) {
      step.region(end, path.length());
      if (!step.lookingAt()) {
        return null;
      }
      if (step.group("wildcard") != null) {
        if (!branching || terminalBranchOnly && step.end() != path.length()) return null;
        normalized.append("[*]");
      } else if (step.group("union") != null) {
        if (!terminalBranchOnly || step.end() != path.length()) return null;
        var names = MEMBER.matcher(step.group("union"));
        String delimiter = "[";
        while (names.find()) {
          String token = names.group();
          String name = checkedName(token.substring(1, token.length() - 1));
          if (name == null) return null;
          normalized.append(delimiter).append('"')
              .append(JsonStringEncoder.getInstance().quoteAsString(name)).append('"');
          delimiter = ",";
        }
        normalized.append(']');
      } else if (step.group("index") != null) {
        String[] indexes = step.group("index").split(" *, *", -1);
        if (indexes.length != 1
            && (!branching || terminalBranchOnly && step.end() != path.length())) return null;
        for (String index : indexes) {
          try {
            Integer.parseInt(index);
          } catch (NumberFormatException e) {
            return null;
          }
        }
        normalized.append('[').append(String.join(",", indexes)).append(']');
      } else if (step.group("dot") != null) {
        String name = step.group("dot");
        if (IDENTIFIER.matcher(name).matches()) {
          normalized.append('.').append(name);
        } else {
          // Jayway's dot token keeps punctuation, controls and backslashes literal. Quote the
          // name for the native wire grammar without running the bracket-name unescaper.
          normalized
              .append("[\"")
              .append(JsonStringEncoder.getInstance().quoteAsString(name))
              .append("\"]");
        }
      } else {
        boolean single = step.group("single") != null;
        String name = step.group(single ? "single" : "quoted");
        if (name.indexOf('\\') >= 0) {
          name = checkedName(name);
          if (name == null) return null;
          // The native wire grammar uses JSON escaping, independent of the SQL path's quote style.
          normalized
              .append("[\"")
              .append(JsonStringEncoder.getInstance().quoteAsString(name))
              .append("\"]");
        } else {
          char quote = single ? '\'' : '"';
          normalized.append('[').append(quote).append(name).append(quote).append(']');
        }
      }
      end = step.end();
    }
    return normalized.toString();
  }
  private static String checkedName(String token) {
    String name = token.indexOf('\\') >= 0 ? FlinkCompat.unescapeJsonPath(token) : token;
    return name.codePoints().anyMatch(c -> c >= 0xd800 && c <= 0xdfff) ? null : name;
  }

}
